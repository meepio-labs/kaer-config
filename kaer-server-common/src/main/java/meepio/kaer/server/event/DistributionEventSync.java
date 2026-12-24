package meepio.kaer.server.event;

import meepio.kaer.server.observability.KaerMetrics;

import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestTemplate;

/**
 * 可选的跨分发节点事件同步。
 *
 * <p>默认关闭。开启后，发布事务提交后先向本机 {@link DistributionChangeBus} 发布事件，再通过有界线程池
 * 异步把事件 POST 给其它分发节点的 {@value #EVENT_PATH} 内部端点。事件只用于提前唤醒订阅，
 * 投递失败不重试、不阻塞发布事务，也不会影响最终一致性，数据库增量轮询和滚动全量核对仍是正确性兜底。</p>
 */
@Component
public class DistributionEventSync {
    /** 接收跨节点分发事件的内部 HTTP 路径。 */
    public static final String EVENT_PATH = "/internal/distribution/events";
    /** 跨节点事件鉴权请求头。 */
    public static final String TOKEN_HEADER = "X-Kaer-Event-Token";
    /** 同一类失败日志的最小间隔，避免对端故障时刷屏。 */
    private static final long FAILURE_LOG_INTERVAL_MILLIS = 10000L;
    /** 事件同步日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(DistributionEventSync.class);

    /** 是否启用跨节点事件同步，默认关闭。 */
    @Value("${kaer.distribution.event-sync.enabled:false}") boolean enabled = false;
    /** 静态对端基础地址列表，逗号分隔；启用自定义目录 Bean 时该列表作为降级地址。 */
    @Value("${kaer.distribution.event-sync.peers:}") String peersConfig = "";
    /** 事件接收端点共享令牌；启用事件同步时必填。 */
    @Value("${kaer.distribution.event-sync.token:}") String tokenConfig = "";
    /** 当前节点标识，缺省使用主机名。 */
    @Value("${kaer.distribution.event-sync.node-id:}") String nodeIdConfig = "";
    /** 单次对端请求连接超时毫秒数。 */
    @Value("${kaer.distribution.event-sync.connect-timeout-ms:500}") int connectTimeoutMillis = 500;
    /** 单次对端请求读取超时毫秒数。 */
    @Value("${kaer.distribution.event-sync.request-timeout-ms:1000}") int requestTimeoutMillis = 1000;
    /** 异步投递线程数。 */
    @Value("${kaer.distribution.event-sync.threads:2}") int threads = 2;
    /** 异步投递队列容量；队列满时丢弃事件并计数，由数据库轮询兜底。 */
    @Value("${kaer.distribution.event-sync.queue-capacity:1024}") int queueCapacity = 1024;

    /** 本机事件总线，用于同进程即时唤醒。 */
    private final DistributionChangeBus bus;
    /** 记录事件发布、投递、接收和唤醒指标。 */
    private final KaerMetrics metrics;
    /** 可选的动态对端目录提供者，后续可接注册中心。 */
    private final ObjectProvider<DistributionPeerDirectory> directories;
    /** 幂等关闭标记。 */
    private final AtomicBoolean stopped = new AtomicBoolean();
    /** 投递失败日志节流状态。 */
    private final AtomicLong lastDeliveryFailureLogAt = new AtomicLong();
    private final AtomicLong suppressedDeliveryFailures = new AtomicLong();
    /** 动态目录失败日志节流状态。 */
    private final AtomicLong lastDirectoryFailureLogAt = new AtomicLong();
    private final AtomicLong suppressedDirectoryFailures = new AtomicLong();
    /** 队列满丢弃日志节流状态。 */
    private final AtomicLong lastDropLogAt = new AtomicLong();
    private final AtomicLong suppressedDrops = new AtomicLong();

    /** 启动时解析得到的静态对端列表。 */
    private volatile List<String> staticPeers = Collections.emptyList();
    /** 启动时解析得到的动态目录；不存在时为空。 */
    private volatile DistributionPeerDirectory directory;
    /** 规范化后的节点标识。 */
    private volatile String nodeId = "unknown";
    /** 规范化后的共享令牌。 */
    private volatile String eventToken = "";
    /** 仅负责收发对端 HTTP 请求的轻量客户端。 */
    private volatile RestTemplate http;
    /** 有界异步投递线程池。 */
    private volatile ThreadPoolExecutor executor;

    /** 注入事件总线、指标和可选目录扩展。 */
    public DistributionEventSync(DistributionChangeBus bus, KaerMetrics metrics,
                                 ObjectProvider<DistributionPeerDirectory> directories) {
        this.bus = bus;
        this.metrics = metrics;
        this.directories = directories;
    }

    /** 校验配置并创建有界投递线程池；静态配置非法或启用时缺少令牌会直接阻止启动。 */
    @PostConstruct
    public void start() {
        staticPeers = normalizeStaticPeers(peersConfig);
        nodeId = resolveNodeId();
        eventToken = tokenConfig == null ? "" : tokenConfig.trim();
        try {
            directory = directories.getIfAvailable();
        } catch (RuntimeException e) {
            // 动态目录装配失败时保留静态地址，不因可选扩展阻断主链路启动。
            LOG.warn("distribution peer directory unavailable, using static peers: {}", e.getClass().getSimpleName());
        }
        if (!enabled) return;
        if (eventToken.isEmpty()) {
            throw new IllegalStateException("kaer.distribution.event-sync.enabled=true requires kaer.distribution.event-sync.token");
        }
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Math.max(50, connectTimeoutMillis));
        factory.setReadTimeout(Math.max(50, requestTimeoutMillis));
        http = new RestTemplate(factory);
        int workers = Math.max(1, threads);
        int capacity = Math.max(1, queueCapacity);
        final AtomicInteger number = new AtomicInteger();
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-event-sync-" + number.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        executor = new ThreadPoolExecutor(workers, workers, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<Runnable>(capacity), threadFactory, new ThreadPoolExecutor.AbortPolicy());
    }

    /**
     * 在数据库事务提交后发布变更事件。
     *
     * <p>处于事务同步中时注册 {@code afterCommit} 回调，保证对端不会在数据提交前被唤醒；
     * 没有活动事务时立即发布。未启用或已关闭时直接返回，不影响业务发布流程。</p>
     */
    public void publishAfterCommit(String scope, String dataSetId, long revision) {
        if (!enabled || stopped.get()) return;
        if (scope == null || scope.isEmpty() || dataSetId == null || dataSetId.isEmpty()) return;
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() {
                    dispatch(scope, dataSetId, revision);
                }
            });
        } else {
            dispatch(scope, dataSetId, revision);
        }
    }

    /** 事务提交后先通知本机总线，再异步转发到其它分发节点。 */
    private void dispatch(String scope, String dataSetId, long revision) {
        if (stopped.get()) return;
        DistributionChangeEvent event = new DistributionChangeEvent(scope, dataSetId, revision, nodeId,
                System.currentTimeMillis());
        metrics.eventSyncPublished();
        // 本机总线与发布事务同线程执行，只做内存标记，不访问数据库或网络。
        bus.publish(event);
        ThreadPoolExecutor pool = executor;
        if (pool == null) return;
        try {
            pool.execute(() -> deliver(event));
        } catch (RejectedExecutionException e) {
            metrics.eventSyncDropped();
            logThrottled(lastDropLogAt, suppressedDrops, "event sync queue rejected event, fallback to database polling");
        }
    }

    /** 异步把事件投递到当前对端列表，单节点失败不会中断其它节点，也不做即时重试。 */
    private void deliver(DistributionChangeEvent event) {
        RestTemplate client = http;
        if (client == null) return;
        for (String peer : resolvePeers()) {
            if (stopped.get()) return;
            try {
                HttpHeaders headers = new HttpHeaders();
                headers.setContentType(MediaType.APPLICATION_JSON);
                headers.set(TOKEN_HEADER, eventToken);
                client.exchange(peer + EVENT_PATH, HttpMethod.POST, new HttpEntity<>(event, headers), Void.class);
                metrics.eventSyncDelivered();
            } catch (RuntimeException e) {
                metrics.eventSyncFailed();
                logThrottled(lastDeliveryFailureLogAt, suppressedDeliveryFailures,
                        "event sync delivery failed peer={} reason={}", peer, failureReason(e));
            }
        }
    }

    /** 优先使用动态目录，返回 null 或抛出异常时回退静态地址并节流记录故障。 */
    private List<String> resolvePeers() {
        DistributionPeerDirectory current = directory;
        if (current == null) return staticPeers;
        try {
            List<String> raw = current.peers();
            if (raw == null) {
                logThrottled(lastDirectoryFailureLogAt, suppressedDirectoryFailures,
                        "distribution peer directory returned null, fallback to static peers");
                return staticPeers;
            }
            Set<String> normalized = new LinkedHashSet<>();
            int invalid = 0;
            for (String value : raw) {
                if (value == null || value.trim().isEmpty()) continue;
                try {
                    normalized.add(normalizePeer(value));
                } catch (IllegalArgumentException e) {
                    invalid++;
                }
            }
            if (normalized.isEmpty() && invalid > 0) {
                logThrottled(lastDirectoryFailureLogAt, suppressedDirectoryFailures,
                        "distribution peer directory returned only invalid peers, fallback to static peers");
                return staticPeers;
            }
            return new ArrayList<>(normalized);
        } catch (RuntimeException e) {
            logThrottled(lastDirectoryFailureLogAt, suppressedDirectoryFailures,
                    "distribution peer directory failed reason={}, fallback to static peers", e.getClass().getSimpleName());
            return staticPeers;
        }
    }

    /** 解析启动时静态配置的对端地址，任何非法条目都会阻止启动。 */
    private static List<String> normalizeStaticPeers(String raw) {
        if (raw == null || raw.trim().isEmpty()) return Collections.emptyList();
        Set<String> peers = new LinkedHashSet<>();
        for (String entry : raw.split(",")) {
            if (entry.trim().isEmpty()) continue;
            try {
                peers.add(normalizePeer(entry));
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("invalid kaer.distribution.event-sync.peers entry: " + entry.trim(), e);
            }
        }
        return Collections.unmodifiableList(new ArrayList<>(peers));
    }

    /** 去掉尾部斜杠并校验协议和主机，返回可直接拼接路径的基础地址。 */
    private static String normalizePeer(String peer) {
        String value = peer.trim();
        while (value.endsWith("/")) value = value.substring(0, value.length() - 1);
        if (value.isEmpty()) throw new IllegalArgumentException("empty peer");
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("malformed peer url", e);
        }
        String scheme = uri.getScheme();
        if (scheme == null || !("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))
                || uri.getHost() == null) {
            throw new IllegalArgumentException("peer must be an http(s) url with host");
        }
        return value;
    }

    /** 节点标识缺省使用主机名，主机名解析失败时退化为 unknown。 */
    private String resolveNodeId() {
        String configured = nodeIdConfig == null ? "" : nodeIdConfig.trim();
        if (!configured.isEmpty()) return configured;
        try {
            String host = InetAddress.getLocalHost().getHostName();
            return host == null || host.trim().isEmpty() ? "unknown" : host.trim();
        } catch (Exception e) {
            return "unknown";
        }
    }

    /** 提取失败原因，避免把完整异常消息和令牌等细节写入高频日志。 */
    private static String failureReason(RuntimeException e) {
        if (e instanceof HttpStatusCodeException) return "HTTP " + ((HttpStatusCodeException) e).getRawStatusCode();
        return e.getClass().getSimpleName();
    }

    /** 同一类日志在固定时间窗内只输出一次，并附带被抑制的次数。 */
    private static void logThrottled(AtomicLong last, AtomicLong suppressed, String message, Object... args) {
        long now = System.currentTimeMillis();
        long previous = last.get();
        if (now - previous < FAILURE_LOG_INTERVAL_MILLIS || !last.compareAndSet(previous, now)) {
            suppressed.incrementAndGet();
            return;
        }
        long skipped = suppressed.getAndSet(0);
        Object[] all = Arrays.copyOf(args, args.length + 1);
        all[args.length] = skipped;
        LOG.warn(message + " suppressed={}", all);
    }

    /** 幂等关闭投递线程池；已排队但未执行的事件直接丢弃，数据库轮询会兜底。 */
    @PreDestroy
    public void close() {
        if (!stopped.compareAndSet(false, true)) return;
        ThreadPoolExecutor pool = executor;
        if (pool != null) pool.shutdownNow();
    }

    /** 当前节点是否启用跨节点事件同步且尚未关闭。 */
    public boolean enabled() {
        return enabled && !stopped.get();
    }

    /** 使用常量时间比较校验事件令牌；未配置令牌时始终拒绝。 */
    public boolean tokenMatches(String supplied) {
        if (!enabled || supplied == null) return false;
        byte[] expected = eventToken.getBytes(StandardCharsets.UTF_8);
        if (expected.length == 0) return false;
        return MessageDigest.isEqual(expected, supplied.getBytes(StandardCharsets.UTF_8));
    }
}
