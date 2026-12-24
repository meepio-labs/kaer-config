package meepio.kaer.server.event;

import meepio.kaer.server.observability.KaerMetrics;

import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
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
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestTemplate;

/**
 * 可选的跨分发节点事件同步。
 *
 * <p>默认关闭。开启后，发布事务提交后先向本机 {@link DistributionChangeBus} 发布事件，再按对端分别排队并串行投递
 * 到 {@value #EVENT_PATH} 内部端点。每个事件带唯一 {@code eventId}，接收端按 {@code source + eventId} 做有界 TTL
 * 去重，并返回显式确认；发送端按指数退避重试，超过次数、过期或队列满时由下一次事件携带 {@code resync} 标记，
 * 要求对端全量失效计划缓存并唤醒订阅。事件同步只用于提前唤醒，数据库 {@code target_change} 增量轮询和滚动全量
 * 核对始终是正确性兜底。</p>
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
    /** 对端投递工作线程数；同一对端的事件始终串行。 */
    @Value("${kaer.distribution.event-sync.threads:2}") int threads = 2;
    /** 每个对端的待投递事件队列容量；队列满时丢弃新事件并标记重同步。 */
    @Value("${kaer.distribution.event-sync.queue-capacity:1024}") int queueCapacity = 1024;
    /** 单次投递最多尝试次数，包含首次投递。 */
    @Value("${kaer.distribution.event-sync.retry-max-attempts:4}") int retryMaxAttempts = 4;
    /** 失败重试的基础退避毫秒数。 */
    @Value("${kaer.distribution.event-sync.retry-base-ms:200}") long retryBaseMillis = 200L;
    /** 失败重试的最大退避毫秒数。 */
    @Value("${kaer.distribution.event-sync.retry-max-ms:5000}") long retryMaxMillis = 5000L;
    /** 事件排队后的最长可投递年龄，超过后丢弃并由重同步补齐。 */
    @Value("${kaer.distribution.event-sync.event-ttl-ms:30000}") long eventTtlMillis = 30000L;
    /** 动态对端目录刷新间隔；目录来自注册中心时避免每个事件都外部查询。 */
    @Value("${kaer.distribution.event-sync.directory-refresh-ms:5000}") long directoryRefreshMillis = 5000L;
    /** 接收端事件去重记录保留时间；应不小于发送端事件 TTL。 */
    @Value("${kaer.distribution.event-sync.dedup-ttl-ms:300000}") long dedupTtlMillis = 300000L;
    /** 接收端去重记录最大条数，超出后淘汰最早记录。 */
    @Value("${kaer.distribution.event-sync.dedup-capacity:10000}") int dedupCapacity = 10000;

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
    /** 单线程有界扇出线程池，负责刷新目录并写入各对端队列。 */
    private volatile ThreadPoolExecutor fanoutExecutor;
    /** 按对端串行调度重试和下一事件的定时线程池。 */
    private volatile ScheduledThreadPoolExecutor deliveryScheduler;
    /** 对端到独立投递通道的映射。 */
    private final Map<String, PeerChannel> channels = new LinkedHashMap<>();
    /** 保护对端通道映射。 */
    private final Object channelsLock = new Object();
    /** 保护动态目录缓存，避免每次事件都访问注册中心。 */
    private final Object directoryLock = new Object();
    /** 最近一次目录刷新时间。 */
    private long lastDirectoryResolveAt;
    /** 最近一次解析得到的对端列表。 */
    private List<String> cachedPeers = Collections.emptyList();
    /** 接收端去重表，按事件接收顺序保存过期时间。 */
    private volatile Map<String, Long> dedupRecords;
    /** 保护去重表及定期清理时间。 */
    private final Object dedupLock = new Object();
    /** 最近一次去重表清理时间。 */
    private long lastDedupCleanupAt;

    /** 注入事件总线、指标和可选目录扩展。 */
    public DistributionEventSync(DistributionChangeBus bus, KaerMetrics metrics,
                                 ObjectProvider<DistributionPeerDirectory> directories) {
        this.bus = bus;
        this.metrics = metrics;
        this.directories = directories;
    }

    /** 校验配置并创建扇出与投递线程池；静态配置非法或启用时缺少令牌会直接阻止启动。 */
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
        int capacity = Math.max(1, queueCapacity);
        final AtomicInteger fanoutNumber = new AtomicInteger();
        ThreadFactory fanoutThreadFactory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-event-fanout-" + fanoutNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        fanoutExecutor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<Runnable>(capacity), fanoutThreadFactory, new ThreadPoolExecutor.AbortPolicy());
        final AtomicInteger deliveryNumber = new AtomicInteger();
        ThreadFactory deliveryThreadFactory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-event-sync-" + deliveryNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        deliveryScheduler = new ScheduledThreadPoolExecutor(Math.max(1, threads), deliveryThreadFactory);
        deliveryScheduler.setRemoveOnCancelPolicy(true);
        dedupRecords = new LinkedHashMap<>();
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

    /** 事务提交后先通知本机总线，再把事件投入有界扇出队列。 */
    private void dispatch(String scope, String dataSetId, long revision) {
        if (stopped.get()) return;
        DistributionChangeEvent event = new DistributionChangeEvent(scope, dataSetId, revision, nodeId,
                System.currentTimeMillis(), UUID.randomUUID().toString(), false);
        metrics.eventSyncPublished();
        // 本机总线与发布事务同线程执行，只做内存标记，不访问数据库或网络。
        bus.publish(event);
        ThreadPoolExecutor pool = fanoutExecutor;
        if (pool == null) return;
        try {
            pool.execute(() -> fanout(event));
        } catch (RejectedExecutionException e) {
            metrics.eventSyncDropped();
            logThrottled(lastDropLogAt, suppressedDrops, "event sync fanout queue rejected event, fallback to database polling");
        }
    }

    /** 刷新对端通道并把事件放入每个对端独立的串行队列。 */
    private void fanout(DistributionChangeEvent event) {
        if (stopped.get()) return;
        List<PeerChannel> targets = refreshPeersAndChannels();
        for (PeerChannel channel : targets) {
            if (stopped.get()) return;
            offer(channel, event);
        }
    }

    /** 把事件放入对端队列；队列满时标记需要重同步，仍不阻塞发布方。 */
    private void offer(PeerChannel channel, DistributionChangeEvent event) {
        PendingEvent pending = new PendingEvent(event, System.currentTimeMillis());
        boolean start = false;
        boolean full = false;
        synchronized (channel.lock) {
            if (channel.stopped) return;
            if (channel.queue.offer(pending)) {
                if (!channel.active) {
                    channel.active = true;
                    start = true;
                }
            } else {
                full = true;
                channel.resyncNeeded = true;
                if (!channel.active) {
                    channel.active = true;
                    start = true;
                }
            }
        }
        if (full) {
            metrics.eventSyncDropped();
            logThrottled(lastDropLogAt, suppressedDrops, "event sync peer queue full, resync will recover peer={}",
                    channel.peer);
        }
        if (start) schedule(channel, 0L);
    }

    /** 刷新动态目录并对新增、移除的对端建立或关闭通道。 */
    private List<PeerChannel> refreshPeersAndChannels() {
        List<String> peers = resolvePeers();
        synchronized (channelsLock) {
            Set<String> desired = new LinkedHashSet<>(peers);
            Iterator<Map.Entry<String, PeerChannel>> iterator = channels.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<String, PeerChannel> entry = iterator.next();
                if (!desired.contains(entry.getKey())) {
                    entry.getValue().stop();
                    iterator.remove();
                }
            }
            for (String peer : peers) {
                if (!channels.containsKey(peer)) channels.put(peer, new PeerChannel(peer));
            }
            return new ArrayList<>(channels.values());
        }
    }

    /** 单个对端的串行投递链：成功取下一事件，失败按退避重试，耗尽后转为重同步。 */
    private void runChannel(PeerChannel channel) {
        if (stopped.get() || channel.stopped) {
            deactivate(channel);
            return;
        }
        PendingEvent pending;
        boolean createdResync = false;
        boolean attachedResync = false;
        synchronized (channel.lock) {
            if (channel.stopped) {
                channel.active = false;
                return;
            }
            pending = channel.current;
            if (pending == null) {
                pending = channel.queue.poll();
                if (pending == null) {
                    if (!channel.resyncNeeded) {
                        channel.active = false;
                        return;
                    }
                    pending = new PendingEvent(newResyncEvent(), System.currentTimeMillis());
                    pending.resync = true;
                    channel.current = pending;
                    channel.resyncNeeded = false;
                    createdResync = true;
                } else {
                    channel.current = pending;
                }
            }
            if (channel.resyncNeeded) {
                if (!pending.resync) {
                    pending.resync = true;
                    attachedResync = true;
                }
                channel.resyncNeeded = false;
            }
        }
        if (createdResync) metrics.eventSyncResync();
        if (attachedResync) metrics.eventSyncResync();
        if (isExpired(pending)) {
            metrics.eventSyncExpired();
            abandonAndScheduleResync(channel, pending);
            return;
        }
        DistributionChangeEvent outbound = pending.resync ? pending.event.copyWithResync(true) : pending.event;
        try {
            deliverOnce(channel.peer, outbound);
            metrics.eventSyncDelivered();
            synchronized (channel.lock) {
                if (channel.current == pending) channel.current = null;
            }
            schedule(channel, 0L);
        } catch (RuntimeException e) {
            metrics.eventSyncFailed();
            pending.attempts++;
            logThrottled(lastDeliveryFailureLogAt, suppressedDeliveryFailures,
                    "event sync delivery failed peer={} attempt={} reason={}",
                    channel.peer, pending.attempts, failureReason(e));
            if (isRetryable(e) && pending.attempts < Math.max(1, retryMaxAttempts) && !isExpired(pending)) {
                schedule(channel, backoffDelay(pending.attempts));
                return;
            }
            boolean failedResync = pending.resync;
            int discarded;
            synchronized (channel.lock) {
                if (channel.current == pending) channel.current = null;
                channel.resyncNeeded = true;
                discarded = channel.queue.size();
                channel.queue.clear();
                if (failedResync) {
                    // 在同一锁内失活，避免并发 offer 在失活前入队却无人调度。
                    channel.active = false;
                }
            }
            if (discarded > 0) metrics.eventSyncDropped(discarded);
            if (!failedResync) {
                schedule(channel, Math.max(1L, retryMaxMillis));
            }
            // 重同步探针也失败时保持通道失活，下一次正常事件继续携带 resync，数据库轮询同时兜底。
        }
    }

    /** 发送一次事件并要求显式 ACK；状态码 2xx 但缺少匹配确认同样按失败重试。 */
    private void deliverOnce(String peer, DistributionChangeEvent event) {
        RestTemplate client = http;
        if (client == null) throw new IllegalStateException("event sync client unavailable");
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(TOKEN_HEADER, eventToken);
        ResponseEntity<DistributionEventAck> response = client.exchange(peer + EVENT_PATH, HttpMethod.POST,
                new HttpEntity<>(event, headers), DistributionEventAck.class);
        DistributionEventAck ack = response.getBody();
        if (ack == null || !ack.accepted) throw new IllegalStateException("event ack missing");
        if (event.eventId != null && (ack.eventId == null || !event.eventId.equals(ack.eventId))) {
            throw new IllegalStateException("event ack mismatch");
        }
    }

    /** 事件超过可投递年龄后丢弃当前事件，并尽快向对端发送一次重同步。 */
    private void abandonAndScheduleResync(PeerChannel channel, PendingEvent pending) {
        boolean scheduleResync = false;
        synchronized (channel.lock) {
            if (channel.current == pending) channel.current = null;
            channel.resyncNeeded = true;
            if (!channel.stopped) {
                channel.active = true;
                scheduleResync = true;
            } else {
                channel.active = false;
            }
        }
        if (scheduleResync) schedule(channel, 0L);
    }

    /** 调度对端通道的下一轮投递或重试；每个对端同一时刻最多只有一个待执行任务。 */
    private void schedule(PeerChannel channel, long delayMillis) {
        ScheduledThreadPoolExecutor scheduler = deliveryScheduler;
        if (stopped.get() || channel.stopped || scheduler == null) {
            deactivate(channel);
            return;
        }
        try {
            scheduler.schedule(() -> runChannel(channel), Math.max(0L, delayMillis), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            deactivate(channel);
        }
    }

    /** 标记对端通道当前没有待执行任务。 */
    private static void deactivate(PeerChannel channel) {
        synchronized (channel.lock) {
            channel.active = false;
        }
    }

    /** 判断失败是否值得重试；鉴权或请求非法通常需要配置修复，其余错误按退避重试。 */
    private static boolean isRetryable(RuntimeException e) {
        if (!(e instanceof HttpStatusCodeException)) return true;
        int status = ((HttpStatusCodeException) e).getRawStatusCode();
        if (status == 400 || status == 401 || status == 403 || status == 405) return false;
        return status == 404 || status == 408 || status == 429 || status >= 500;
    }

    /** 指数退避并加入随机抖动，避免多个节点在对端恢复时同时重试。 */
    private long backoffDelay(int attempt) {
        long base = Math.max(1L, retryBaseMillis);
        long max = Math.max(base, retryMaxMillis);
        long delay = base;
        for (int i = 1; i < attempt && delay < max; i++) {
            delay = delay > max / 2 ? max : delay * 2;
        }
        long lower = Math.max(1L, delay / 2);
        return ThreadLocalRandom.current().nextLong(lower, delay + 1);
    }

    /** 判断事件是否已超出可投递时间。 */
    private boolean isExpired(PendingEvent pending) {
        long ttl = Math.max(1L, eventTtlMillis);
        return System.currentTimeMillis() - pending.queuedAt >= ttl;
    }

    /** 创建要求接收方全量失效计划缓存并唤醒订阅的重同步事件。 */
    private DistributionChangeEvent newResyncEvent() {
        return new DistributionChangeEvent("*", "*", 0L, nodeId, System.currentTimeMillis(),
                UUID.randomUUID().toString(), true);
    }

    /** 优先使用动态目录，按 TTL 缓存结果；异常或非法列表回退静态地址并节流记录故障。 */
    private List<String> resolvePeers() {
        DistributionPeerDirectory current = directory;
        if (current == null) return staticPeers;
        long now = System.currentTimeMillis();
        long refresh = Math.max(1L, directoryRefreshMillis);
        synchronized (directoryLock) {
            if (lastDirectoryResolveAt != 0L && now - lastDirectoryResolveAt < refresh) {
                return cachedPeers;
            }
            cachedPeers = resolveFromDirectory(current);
            lastDirectoryResolveAt = now;
            return cachedPeers;
        }
    }

    /** 读取一次动态目录并规范化地址；空列表表示当前没有对端。 */
    private List<String> resolveFromDirectory(DistributionPeerDirectory current) {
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
            return Collections.unmodifiableList(new ArrayList<>(normalized));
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

    /**
     * 接收端按 {@code source + eventId} 做有界 TTL 去重。
     *
     * <p>旧版事件没有 {@code eventId} 时不去重，保持兼容；重复事件返回 true，调用方只返回确认，
     * 不应再次发布本机总线。</p>
     */
    public boolean isDuplicate(DistributionChangeEvent event) {
        if (event == null || event.eventId == null || event.eventId.trim().isEmpty()) return false;
        Map<String, Long> records = dedupRecords;
        if (records == null) return false;
        String key = (event.source == null ? "" : event.source) + '\0' + event.eventId;
        long now = System.currentTimeMillis();
        long ttl = Math.max(1L, dedupTtlMillis);
        int capacity = Math.max(1, dedupCapacity);
        synchronized (dedupLock) {
            if (!records.isEmpty() && now - lastDedupCleanupAt >= Math.min(ttl, 1000L)) {
                Iterator<Map.Entry<String, Long>> iterator = records.entrySet().iterator();
                while (iterator.hasNext()) {
                    if (iterator.next().getValue() <= now) iterator.remove();
                    else break;
                }
                lastDedupCleanupAt = now;
            }
            Long expiresAt = records.get(key);
            if (expiresAt != null) {
                if (expiresAt > now) return true;
                records.remove(key);
            }
            records.put(key, now + ttl);
            while (records.size() > capacity) {
                Iterator<Map.Entry<String, Long>> iterator = records.entrySet().iterator();
                if (!iterator.hasNext()) break;
                iterator.next();
                iterator.remove();
            }
            return false;
        }
    }

    /** 提取失败原因，避免把完整异常消息和令牌等细节写入高频日志。 */
    private static String failureReason(RuntimeException e) {
        if (e instanceof HttpStatusCodeException) return "HTTP " + ((HttpStatusCodeException) e).getRawStatusCode();
        if (e instanceof IllegalStateException) return e.getMessage() == null ? "invalid ack" : e.getMessage();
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

    /** 幂等关闭线程池、对端队列和去重表；数据库轮询会接管未完成通知。 */
    @PreDestroy
    public void close() {
        if (!stopped.compareAndSet(false, true)) return;
        ThreadPoolExecutor fanout = fanoutExecutor;
        if (fanout != null) fanout.shutdownNow();
        ScheduledThreadPoolExecutor scheduler = deliveryScheduler;
        if (scheduler != null) scheduler.shutdownNow();
        synchronized (channelsLock) {
            for (PeerChannel channel : channels.values()) channel.stop();
            channels.clear();
        }
        Map<String, Long> records = dedupRecords;
        if (records != null) {
            synchronized (dedupLock) {
                records.clear();
            }
        }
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

    /** 单个对端的待投递事件。 */
    private static final class PendingEvent {
        /** 原始事件。 */
        final DistributionChangeEvent event;
        /** 进入队列的时间。 */
        final long queuedAt;
        /** 已尝试投递次数。 */
        int attempts;
        /** 是否随本次投递要求对端全量重同步。 */
        boolean resync;

        PendingEvent(DistributionChangeEvent event, long queuedAt) {
            this.event = event;
            this.queuedAt = queuedAt;
        }
    }

    /** 一个对端的独立串行通道，保证同一对端事件按顺序投递。 */
    private final class PeerChannel {
        /** 对端基础地址。 */
        final String peer;
        /** 待投递事件队列。 */
        final ArrayBlockingQueue<PendingEvent> queue;
        /** 保护当前事件、队列状态和活动标记。 */
        final Object lock = new Object();
        /** 是否已停止。 */
        volatile boolean stopped;
        /** 当前正在投递或等待重试的事件。 */
        PendingEvent current;
        /** 是否已有投递任务在执行或等待调度。 */
        boolean active;
        /** 是否需要在下一次投递时携带重同步标记。 */
        boolean resyncNeeded;

        PeerChannel(String peer) {
            this.peer = peer;
            this.queue = new ArrayBlockingQueue<>(Math.max(1, queueCapacity));
        }

        /** 停止通道并清空尚未投递的事件。 */
        void stop() {
            stopped = true;
            synchronized (lock) {
                queue.clear();
                current = null;
                active = false;
            }
        }
    }
}
