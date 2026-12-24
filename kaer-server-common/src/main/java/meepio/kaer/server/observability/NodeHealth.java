package meepio.kaer.server.observability;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.annotation.PreDestroy;
import javax.sql.DataSource;
import java.sql.Connection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * 节点健康探测逻辑，区分存活检查与就绪检查。
 *
 * <p>存活检查只表示进程仍在运行，不访问外部依赖；就绪检查在存活基础上验证数据库可用性，
 * 以及本节点启用的分发轮询和副本复制是否在有效时间窗内持续成功。数据库短暂不可用或调度线程卡死时，
 * 负载均衡会停止向该节点分配流量，但不会触发无意义的进程重启。</p>
 *
 * <p>数据库探测使用独立单线程执行器并限制等待时间，同一时刻最多存在一个在途探测任务，
 * 避免就绪探针频繁访问时在数据库故障期间堆积连接请求。探测结果不包含异常消息或连接串，
 * 可安全暴露给未携带管理员凭证的内部探针。</p>
 */
@Component
public class NodeHealth implements AutoCloseable {
    /** 记录数据库探测失败等排障信息，只在进程日志输出，不进入健康响应。 */
    private static final Logger LOG = LoggerFactory.getLogger(NodeHealth.class);

    /** 用于执行数据库连通性探测的数据源。 */
    private final DataSource dataSource;
    /** 读取分发轮询和副本复制的最近成功时间。 */
    private final KaerMetrics metrics;
    /** 单线程执行数据库探测，保证故障期间最多只有一个连接请求在途。 */
    private final ExecutorService databaseProbeExecutor;
    /** 当前在途或最近完成的数据库探测结果。 */
    private final AtomicReference<CompletableFuture<Boolean>> databaseProbe = new AtomicReference<>();

    /** 就绪检查等待数据库探测完成的上限毫秒数，超时直接判定数据库不可用。 */
    @Value("${kaer.health.db-timeout-ms:1000}") long dbTimeoutMillis = 1000;
    /** 分发节点允许最近一次成功轮询距今的最大毫秒数，默认 30 秒。 */
    @Value("${kaer.health.distribution-max-stale-ms:30000}") long distributionMaxStaleMillis = 30000;
    /** 副本节点允许最近一次成功复制距今的最大毫秒数，默认 30 秒。 */
    @Value("${kaer.health.replication-max-stale-ms:30000}") long replicationMaxStaleMillis = 30000;

    /** 当前时间源，生产使用系统时钟；测试可替换以验证过期判定。 */
    LongSupplier clock = System::currentTimeMillis;

    /** 注入数据源和指标组件，并创建专用数据库探测线程。 */
    public NodeHealth(DataSource dataSource, KaerMetrics metrics) {
        this.dataSource = dataSource;
        this.metrics = metrics;
        this.databaseProbeExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "kaer-health-database-probe");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** 返回存活状态；进程能够响应 HTTP 请求即表示存活，不访问数据库或其它外部依赖。 */
    public Map<String, Object> liveness() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "UP");
        return body;
    }

    /**
     * 返回就绪状态与分项检查结果。
     *
     * <p>只有数据库可用，并且本节点实际启用的后台任务都在有效时间窗内成功运行时，
     * 总体状态才为 UP。控制面不启用的分发检查、主站或已提升节点不启用的复制检查不会出现在结果中。</p>
     */
    public Map<String, Object> readiness() {
        Map<String, Object> checks = new LinkedHashMap<>();
        checks.put("database", statusCheck(databaseReady()));
        if (metrics.isDistributionActive()) {
            checks.put("distribution", freshnessCheck(metrics.distributionStartedAtSeconds(),
                    metrics.lastPollTimestampSeconds(), distributionMaxStaleMillis));
        }
        if (metrics.isReplicationActive()) {
            checks.put("replication", freshnessCheck(metrics.replicationStartedAtSeconds(),
                    metrics.replicationLastSyncTimestampSeconds(), replicationMaxStaleMillis));
        }
        boolean up = true;
        for (Object check : checks.values()) {
            Map<?, ?> detail = (Map<?, ?>) check;
            if (!"UP".equals(detail.get("status"))) {
                up = false;
                break;
            }
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", up ? "UP" : "DOWN");
        body.put("checks", checks);
        return body;
    }

    /** 生成只包含状态字段的分项检查结果。 */
    private static Map<String, Object> statusCheck(boolean up) {
        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("status", up ? "UP" : "DOWN");
        return detail;
    }

    /**
     * 根据后台任务最近一次成功时间计算分项状态。
     *
     * <p>任务刚启动、尚未产生首次成功记录时，以启动时间作为宽限起点，避免启动阶段立即被判为失败；
     * 超过宽限或最近成功时间距当前超过阈值时判定 DOWN。</p>
     */
    private Map<String, Object> freshnessCheck(long startedAtSeconds, long lastSuccessSeconds,
                                              long maxStaleMillis) {
        long now = clock.getAsLong();
        long lastSuccessAgeMillis = lastSuccessSeconds <= 0 ? -1
                : Math.max(0L, now - lastSuccessSeconds * 1000L);
        long sinceStartMillis = startedAtSeconds <= 0 ? -1
                : Math.max(0L, now - startedAtSeconds * 1000L);
        boolean up = sinceStartMillis >= 0
                && (lastSuccessSeconds > 0
                ? lastSuccessAgeMillis <= maxStaleMillis
                : sinceStartMillis <= maxStaleMillis);
        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("status", up ? "UP" : "DOWN");
        detail.put("lastSuccessAgeMs", lastSuccessAgeMillis);
        detail.put("maxStaleMs", maxStaleMillis);
        return detail;
    }

    /**
     * 执行一次带边界等待时间的数据库就绪检查。
     *
     * <p>只有当前探测完成后才提交下一次探测；上一次探测仍在数据库连接超时等待中时，
     * 后续探针复用同一个在途任务并继续受 dbTimeoutMillis 限制，避免请求堆积。</p>
     */
    private boolean databaseReady() {
        CompletableFuture<Boolean> current = databaseProbe.get();
        if (current == null || current.isDone()) {
            CompletableFuture<Boolean> next = new CompletableFuture<>();
            if (databaseProbe.compareAndSet(current, next)) {
                try {
                    databaseProbeExecutor.execute(() -> next.complete(pingDatabase()));
                } catch (RejectedExecutionException e) {
                    next.complete(false);
                }
            }
            current = databaseProbe.get();
        }
        try {
            return current.get(Math.max(1L, dbTimeoutMillis), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            return false;
        }
    }

    /** 从数据源获取连接并执行 JDBC 有效性校验；异常只记录调试日志并返回不可用。 */
    private boolean pingDatabase() {
        try (Connection connection = dataSource.getConnection()) {
            int timeoutSeconds = (int) Math.max(1L, (Math.max(1L, dbTimeoutMillis) + 999L) / 1000L);
            return connection.isValid(timeoutSeconds);
        } catch (Exception e) {
            LOG.debug("database health probe failed", e);
            return false;
        }
    }

    /** 关闭数据库探测线程，避免应用退出后仍保留后台线程。 */
    @PreDestroy
    @Override
    public void close() {
        databaseProbeExecutor.shutdownNow();
    }
}
