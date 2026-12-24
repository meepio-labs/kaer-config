package meepio.kaer.server.observability;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** 验证节点存活、数据库、分发与复制就绪判定的正常、故障和超时场景。 */
public class NodeHealthTest {
    /** 可控制有效性、延迟和阻塞行为的测试数据源。 */
    private static final class FakeDataSource implements DataSource {
        /** 数据库探测返回的有效性结果。 */
        private final boolean valid;
        /** 获取连接前的阻塞毫秒数，用于验证探测超时不会无限等待。 */
        private final long delayMillis;
        /** 是否在获取连接时直接抛出数据库异常。 */
        private final boolean failToConnect;

        /** 创建指定行为的测试数据源。 */
        private FakeDataSource(boolean valid, long delayMillis, boolean failToConnect) {
            this.valid = valid;
            this.delayMillis = delayMillis;
            this.failToConnect = failToConnect;
        }

        /** 返回可校验有效性的连接代理，或按配置模拟连接失败和阻塞。 */
        @Override public Connection getConnection() throws SQLException {
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SQLException("interrupted", e);
                }
            }
            if (failToConnect) throw new SQLException("database unavailable");
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                        if ("isValid".equals(method.getName())) return valid;
                        if ("close".equals(method.getName())) return null;
                        if ("isClosed".equals(method.getName())) return false;
                        throw new UnsupportedOperationException(method.getName());
                    });
        }

        /** 测试只使用无参获取连接，其它重载不支持。 */
        @Override public Connection getConnection(String username, String password) throws SQLException {
            return getConnection();
        }
        @Override public java.io.PrintWriter getLogWriter() { return null; }
        @Override public void setLogWriter(java.io.PrintWriter out) { }
        @Override public void setLoginTimeout(int seconds) { }
        @Override public int getLoginTimeout() { return 0; }
        @Override public java.util.logging.Logger getParentLogger() { return null; }
        @Override public <T> T unwrap(Class<T> iface) throws SQLException { throw new SQLException("unsupported"); }
        @Override public boolean isWrapperFor(Class<?> iface) { return false; }
    }

    /** 读取指定分项检查的状态字符串。 */
    private static String checkStatus(Map<String, Object> body, String name) {
        Map<?, ?> checks = (Map<?, ?>) body.get("checks");
        Map<?, ?> detail = (Map<?, ?>) checks.get(name);
        return detail == null ? null : String.valueOf(detail.get("status"));
    }

    /** 创建可替换时钟和较短超时阈值的健康探测实例。 */
    private static NodeHealth create(FakeDataSource dataSource, KaerMetrics metrics, AtomicLong clock) {
        NodeHealth health = new NodeHealth(dataSource, metrics);
        health.clock = clock::get;
        health.dbTimeoutMillis = 200;
        health.distributionMaxStaleMillis = 5000;
        health.replicationMaxStaleMillis = 5000;
        return health;
    }

    /** 存活检查不访问数据库，即使数据库连接直接失败也返回 UP。 */
    @Test public void livenessDoesNotTouchDatabase() {
        FakeDataSource dataSource = new FakeDataSource(false, 0, true);
        KaerMetrics metrics = new KaerMetrics(new SimpleMeterRegistry());
        try (NodeHealth health = create(dataSource, metrics, new AtomicLong(System.currentTimeMillis()))) {
            assertEquals("UP", health.liveness().get("status"));
        }
    }

    /** 数据库正常且未启用后台任务时，就绪检查只包含数据库并返回 UP。 */
    @Test public void readinessChecksDatabaseOnlyWhenNoBackgroundTaskActive() {
        FakeDataSource dataSource = new FakeDataSource(true, 0, false);
        KaerMetrics metrics = new KaerMetrics(new SimpleMeterRegistry());
        try (NodeHealth health = create(dataSource, metrics, new AtomicLong(System.currentTimeMillis()))) {
            Map<String, Object> body = health.readiness();
            assertEquals("UP", body.get("status"));
            assertEquals("UP", checkStatus(body, "database"));
            assertFalse(((Map<?, ?>) body.get("checks")).containsKey("distribution"));
            assertFalse(((Map<?, ?>) body.get("checks")).containsKey("replication"));
        }
    }

    /** 分发轮询在宽限期内为 UP，超过阈值未成功则为 DOWN，恢复成功后重新为 UP。 */
    @Test public void distributionFreshnessTransitions() {
        FakeDataSource dataSource = new FakeDataSource(true, 0, false);
        KaerMetrics metrics = new KaerMetrics(new SimpleMeterRegistry());
        AtomicLong clock = new AtomicLong(System.currentTimeMillis());
        try (NodeHealth health = create(dataSource, metrics, clock)) {
            metrics.distributionStarted();
            // 调度刚启动尚未完成首轮时，以启动时间作为宽限起点。
            assertEquals("UP", checkStatus(health.readiness(), "distribution"));

            metrics.pollFinished(0L, true);
            assertEquals("UP", checkStatus(health.readiness(), "distribution"));

            // 模拟超过 5 秒阈值仍未再次成功轮询。
            clock.addAndGet(6000L);
            Map<String, Object> stale = health.readiness();
            assertEquals("DOWN", stale.get("status"));
            assertEquals("DOWN", checkStatus(stale, "distribution"));

            // 新一轮轮询成功后，需要把时钟对齐到当前轮询时间再验证恢复。
            clock.set(System.currentTimeMillis());
            metrics.pollFinished(0L, true);
            assertEquals("UP", checkStatus(health.readiness(), "distribution"));

            // 停止分发后不再把该进程视为分发节点，检查项随之移除。
            metrics.distributionStopped();
            assertFalse(((Map<?, ?>) health.readiness().get("checks")).containsKey("distribution"));
        }
    }

    /** 副本复制在同步成功后为 UP，长时间未成功为 DOWN，封写或提升后检查项移除。 */
    @Test public void replicationFreshnessTransitions() {
        FakeDataSource dataSource = new FakeDataSource(true, 0, false);
        KaerMetrics metrics = new KaerMetrics(new SimpleMeterRegistry());
        AtomicLong clock = new AtomicLong(System.currentTimeMillis());
        try (NodeHealth health = create(dataSource, metrics, clock)) {
            metrics.replicationStarted();
            assertEquals("UP", checkStatus(health.readiness(), "replication"));

            metrics.replicationSyncSucceeded(0L, 0L, 0L);
            assertEquals("UP", checkStatus(health.readiness(), "replication"));

            clock.addAndGet(6000L);
            assertEquals("DOWN", checkStatus(health.readiness(), "replication"));

            // 副本停止复制后不再要求复制鲜度，避免主站或已提升节点被误判为 DOWN。
            metrics.replicationStopped();
            assertFalse(((Map<?, ?>) health.readiness().get("checks")).containsKey("replication"));
        }
    }

    /** 数据库连接失效或返回无效连接时，就绪检查返回 DOWN。 */
    @Test public void databaseFailureMakesReadinessDown() {
        KaerMetrics metrics = new KaerMetrics(new SimpleMeterRegistry());
        try (NodeHealth health = create(new FakeDataSource(false, 0, false), metrics,
                new AtomicLong(System.currentTimeMillis()))) {
            Map<String, Object> body = health.readiness();
            assertEquals("DOWN", body.get("status"));
            assertEquals("DOWN", checkStatus(body, "database"));
        }
        try (NodeHealth health = create(new FakeDataSource(false, 0, true), metrics,
                new AtomicLong(System.currentTimeMillis()))) {
            Map<String, Object> body = health.readiness();
            assertEquals("DOWN", body.get("status"));
            assertEquals("DOWN", checkStatus(body, "database"));
        }
    }

    /** 数据库连接被长时间阻塞时，就绪探针按配置超时返回 DOWN 而不无限等待。 */
    @Test public void databaseProbeTimeoutReturnsDown() {
        KaerMetrics metrics = new KaerMetrics(new SimpleMeterRegistry());
        NodeHealth health = create(new FakeDataSource(true, 5000, false), metrics,
                new AtomicLong(System.currentTimeMillis()));
        health.dbTimeoutMillis = 50;
        try {
            long started = System.nanoTime();
            Map<String, Object> body = health.readiness();
            long elapsedMillis = (System.nanoTime() - started) / 1_000_000L;
            assertEquals("DOWN", body.get("status"));
            assertEquals("DOWN", checkStatus(body, "database"));
            assertTrue("probe should respect timeout, elapsed=" + elapsedMillis, elapsedMillis < 1500L);
        } finally {
            health.close();
        }
    }
}
