package meepio.kaer.server.distribution;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.event.DistributionChangeBus;
import meepio.kaer.server.event.DistributionChangeEvent;
import meepio.kaer.server.instance.NodeIdentity;
import meepio.kaer.server.instance.PresenceService;
import meepio.kaer.server.instance.ReportRetention;
import meepio.kaer.server.instance.WatchSessionService;
import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.server.release.SnapshotService;
import meepio.kaer.server.release.TargetPlan;
import meepio.kaer.server.release.TargetPlanCache;
import meepio.kaer.server.support.RequestValidation;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.*;
import meepio.kaer.protocol.*;
import meepio.kaer.storage.mapper.NotifyRetryMapper;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.NotifyRetryRow;
import meepio.kaer.storage.model.WatchSessionTouch;
import java.io.File;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 配置分发服务。
 *
 * <p>Watch 双向流负责向在线实例发送目标版本，GetSnapshot 单独提供实例获准读取的全量快照内容。
 * 分发链路按以下职责拆分，避免数据库查询和慢连接阻塞订阅管理：</p>
 * <ol>
 *   <li>轮询线程只读取本节点订阅工作空间内的 target_change 增量，失效本地计划缓存并标记待刷新连接；</li>
 *   <li>目标计划按工作空间和配置集缓存，同一配置集下的所有连接共享一次数据库查询结果；</li>
 *   <li>变更驱动的连接唤醒在进入分发线程池前增加随机抖动，打散同一配置集下大量连接同时发送目标造成的尖峰；</li>
 *   <li>有界分发线程池异步执行目标计算和下行通知，单个连接每轮只处理有限数量的配置集；</li>
 *   <li>下行写入使用独立发送锁，订阅状态使用连接对象锁，避免 gRPC 写入阻塞状态更新；</li>
 *   <li>实例报告异步合并持久化，gRPC 上行回调线程不等待数据库事务；</li>
 *   <li>分发线程池满时进入有界消费的背压重试队列，全量核对按配置集订阅键滚动分批执行。</li>
 * </ol>
 */
@Component
public class Distribution implements ServerInterceptor {
    /** 分发日志，记录增量扫描失败、目标加载失败和订阅清理异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(Distribution.class);
    /** target_change 单批读取上限，与 ReleaseMapper.xml 中的 LIMIT 保持一致。 */
    private static final int CHANGE_BATCH_SIZE = 500;
    /** 单轮轮询最多连续消费的变更批次数，避免积压时长期占用调度线程。 */
    private static final int MAX_CHANGE_BATCHES_PER_POLL = 20;
    /** 稳态心跳批量刷新周期与实例活跃窗口之间至少保留的余量毫秒，防止一次刷新延迟导致在线状态误判离线。 */
    private static final long HEARTBEAT_ACTIVE_MARGIN_MILLIS = 10000L;
    /** 自动推导稳态心跳刷新周期时的默认上限毫秒。 */
    private static final long DEFAULT_HEARTBEAT_FLUSH_MILLIS = 10000L;
    /** 从客户端凭证解析的隔离范围，随 gRPC Context 传递给各处理方法。 */
    private static final Context.Key<String> SCOPE = Context.key("scope");
    /** 通过格式检查的实例标识，用于分桶以及校验上报实例一致性。 */
    private static final Context.Key<String> INSTANCE = Context.key("instance");
    /** 建流时从 gRPC 传输层读取的对端 IP，供实例回报展示。 */
    private static final Context.Key<String> CLIENT_IP = Context.key("client-ip");
    /**
     * 当前连接使用的客户端凭证摘要。
     *
     * <p>只保存 SHA-256 摘要而不保存令牌明文，用于在凭证轮换时按摘要匹配并断开已吊销的在线会话。
     */
    private static final Context.Key<String> CREDENTIAL_DIGEST = Context.key("credential-digest");
    /** 实例名对应的 gRPC 请求头。 */
    private static final Metadata.Key<String> INSTANCE_HEADER = Metadata.Key.of("kaer-instance", Metadata.ASCII_STRING_MARSHALLER);
    /** 客户端声明可接受消息编码的 gRPC 请求头，用于判断客户端是否支持 Gzip。 */
    private static final Metadata.Key<String> ACCEPT_ENCODING_HEADER = Metadata.Key.of("grpc-accept-encoding", Metadata.ASCII_STRING_MARSHALLER);
    /** 当前调用是否声明支持 Gzip 解码，避免向旧客户端强制下发其无法解析的压缩消息。 */
    private static final Context.Key<Boolean> ACCEPTS_GZIP = Context.key("accepts-gzip");
    /** gRPC 内置的 Gzip 压缩器名称。 */
    private static final String GZIP = "gzip";
    /** 变更通知抖动桶数量；固定分桶后每条连接只入桶一次，不再为每条连接创建独立延迟任务。 */
    private static final int NOTIFY_JITTER_BUCKETS = 16;

    /** 本机仍在服务的订阅流，用于定向刷新订阅索引和全量核对。 */
    private final Set<Watch> watches = ConcurrentHashMap.newKeySet();
    /** 按 scope + "/" + dataSetId 建立的在线订阅索引，收到变更时只唤醒相关连接。 */
    private final Map<String, Set<Watch>> subscribers = new ConcurrentHashMap<>();
    /** 分发线程池满时暂存待刷新连接的重试队列，由轮询线程每轮限量消费形成背压。 */
    private final ConcurrentLinkedQueue<Watch> retryQueue = new ConcurrentLinkedQueue<>();
    /** 重试队列当前长度，由入队和出队路径维护，避免轮询线程对 ConcurrentLinkedQueue 做 O(n) 遍历计数。 */
    private final AtomicInteger retryQueueSize = new AtomicInteger();
    /** 重试队列去重集合，确保同一条连接最多排队一次，避免重复占用队列容量。 */
    private final Set<Watch> retryQueued = ConcurrentHashMap.newKeySet();
    /** 滚动全量核对待处理的配置集订阅键队列，每轮只消费有限数量，同一配置集的所有连接共享一次核对。 */
    private final ConcurrentLinkedQueue<String> reconcileQueue = new ConcurrentLinkedQueue<>();
    /** 全量核对队列当前长度，避免每秒对 ConcurrentLinkedQueue 做 O(n) 遍历计数。 */
    private final AtomicInteger reconcileQueueSize = new AtomicInteger();
    /** 本节点各工作空间当前活跃的配置集订阅键数量；增量扫描只查询这些工作空间，归零后释放计划缓存。 */
    private final ConcurrentHashMap<String, Integer> activeScopes = new ConcurrentHashMap<>();
    /** 保护订阅索引与工作空间计数的联合更新，保证索引增删、订阅键计数和工作空间计数保持一致。 */
    private final Object subscriptionLock = new Object();
    /** 单线程调度器负责增量轮询 target_change 和低频全量核对，避免多线程同时维护游标。 */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kaer-distribution-poll");
        thread.setDaemon(true);
        return thread;
    });
    /** 负责按已校验目标读取快照正文，不直接参与目标计算。 */
    private final SnapshotService snapshots;
    /** 按工作空间和配置集缓存稳定版、灰度版和站点代次，供 Watch 下发与 GetSnapshot 目标校验共享。 */
    private final TargetPlanCache plans;
    /**
     * 变更通知抖动分桶。
     *
     * <p>启用抖动时，连接按随机桶下标进入对应队列；调度线程按固定节拍轮转排空一个桶并提交分发线程池。
     * 这样海量连接收到同一次变更时只产生固定数量的调度节拍，不再为每条连接创建独立的延迟任务。</p>
     */
    private final ScheduledExecutorService notifyJitterScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kaer-distribution-notify-jitter");
        thread.setDaemon(true);
        return thread;
    });
    /** 通知抖动桶，桶内连接在对应节拍被批量提交到分发线程池。 */
    private final List<ConcurrentLinkedQueue<Watch>> notifyBuckets = createNotifyBuckets();
    /** 轮转排空通知桶的游标，只由通知抖动调度线程推进。 */
    private final AtomicInteger notifyBucketCursor = new AtomicInteger();
    /** 每个通知桶的节拍跨度毫秒，启动时按 notify-jitter-ms 均分计算。 */
    private volatile long notifyBucketTickMillis = 1L;
    /** 通知抖动分桶调度是否已启动；未启动或关闭抖动时立即提交，避免连接滞留在无人消费的桶中。 */
    private volatile boolean notifyJitterEnabled;
    /**
     * 实例报告落库失败后的退避调度器。
     *
     * <p>只负责按延迟把重试任务提交到有界报告线程池，不在调度线程执行数据库操作。每个连接同一时刻最多保留
     * 一个重试任务，避免数据库故障期间形成忙循环或重复调度。</p>
     */
    private final ScheduledExecutorService reportRetryScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kaer-distribution-report-retry");
        thread.setDaemon(true);
        return thread;
    });
    /**
     * Watch 空闲连接清理调度器。
     *
     * <p>独立于轮询线程，避免慢数据库查询拖延空闲连接清理；只做轻量的空闲判断和关闭动作，
     * 不在调度线程执行数据库操作。</p>
     */
    private final ScheduledExecutorService watchIdleScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kaer-distribution-watch-idle");
        thread.setDaemon(true);
        return thread;
    });
    /**
     * 稳态心跳批量刷新调度器。
     *
     * <p>独立于轮询和报告线程，定期扫描节点内存中的最新心跳并拆分成有界批次提交到报告线程池；
     * 调度线程只做内存选择和任务投递，不执行数据库操作。</p>
     */
    private final ScheduledExecutorService heartbeatFlushScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kaer-distribution-heartbeat-flush");
        thread.setDaemon(true);
        return thread;
    });
    /** 扫描心跳时的轮转游标，避免连接数超过单批上限时固定从同一批连接开始造成饥饿。 */
    private final AtomicInteger heartbeatScanCursor = new AtomicInteger();
    /** 保存订阅方最近报告的拉取、生效及错误状态。 */
    private final PresenceService instances;
    /** 把客户端 Bearer 凭证映射为其授权范围。 */
    private final Access access;
    /** 读取 target_change 游标及变更记录，通知本节点上的在线订阅。 */
    private final ReleaseMapper releases;
    /** 读取统一的实例活跃窗口，用于推导并校验稳态心跳刷新周期。 */
    private final ReportRetention retention;
    /** 当前分发节点的稳定标识，供 Watch 会话目录记录连接归属。 */
    private final NodeIdentity nodeIdentity;
    /** Watch 连接级会话目录持久化入口。 */
    private final WatchSessionService watchSessions;
    /** 管理后台手动通知重推请求的数据访问入口。 */
    private final NotifyRetryMapper notifyRetries;
    /** 记录连接、订阅、目标下发、轮询、快照拉取和实例上报指标。 */
    private final KaerMetrics metrics;
    /** 进程内分发变更事件总线，用于在数据库事务提交后提前唤醒本机订阅。 */
    private final DistributionChangeBus changeBus;
    /** 凭证吊销监听器，启动时注册到 Access，停机时注销，避免热加载线程持有已关闭组件的引用。 */
    private final Access.RevocationListener revocationListener = this::revokeWatches;
    /** 变更事件监听器，启动时注册到总线，停机时注销。 */
    private final Consumer<DistributionChangeEvent> changeListener = this::onChangeEvent;
    /** 异步执行目标计算与 gRPC 下行通知的有界线程池，启动阶段创建，关闭阶段销毁。 */
    private volatile ThreadPoolExecutor dispatch;
    /** 异步持久化实例报告的有界线程池，把数据库事务从 gRPC 上行回调线程隔离。 */
    private volatile ThreadPoolExecutor reportExecutor;
    /** 异步执行 Watch 关闭后在线状态下线的有界线程池，与常规报告持久化隔离。 */
    private volatile ThreadPoolExecutor disconnectExecutor;
    /** 是否已经完成启动，防止重复注册 gRPC 服务。 */
    private final AtomicBoolean started = new AtomicBoolean();
    /** 服务是否已经进入关闭流程；关闭后拒绝新的调度和发送。 */
    private final AtomicBoolean stopped = new AtomicBoolean();
    /** 最近一次已消费的 target_change 自增 ID，只由调度线程推进。 */
    private volatile long changeCursor;
    /** 是否已经从数据库取得初始游标；延后到第一次轮询时执行，避免早于 H2/MySQL 建表脚本运行。 */
    private volatile boolean cursorReady;
    /** 增量扫描间隔毫秒。发布命令提交后，本机订阅最多在该时间窗内收到新目标。 */
    @Value("${kaer.distribution.poll-ms:1000}") long pollMillis = 1000;
    /**
     * 变更驱动通知的最大随机延迟毫秒，默认 200。
     *
     * <p>启用后每次从 [1, 配置值] 中随机取延迟，避免同一配置集在线的海量连接在收到变更后同一时刻写入目标；
     * 配置为 0 或负数时关闭抖动，所有变更立即提交。初始订阅、背压重试和批次尾部重排不受该配置影响。</p>
     */
    @Value("${kaer.distribution.notify-jitter-ms:200}") long notifyJitterMillis = 200;
    /** 全量核对间隔毫秒，兜底下行流短暂不可写或索引异常造成的遗漏通知。 */
    @Value("${kaer.distribution.reconcile-ms:30000}") long reconcileMillis = 30000;
    /** 手动重推请求有效期毫秒；超过该时间仍未被在线连接消费的请求自动过期。 */
    @Value("${kaer.distribution.notify-retry-ttl-ms:30000}") long notifyRetryTtlMillis = 30000;
    /** 单轮轮询每个工作空间最多读取的重推请求数。 */
    @Value("${kaer.distribution.notify-retry-batch-size:50}") int notifyRetryBatchSize = 50;
    /** 重推请求扫描最小间隔毫秒，避免每次轮询都重复查询数据库。 */
    @Value("${kaer.distribution.notify-retry-scan-ms:1000}") long notifyRetryScanMillis = 1000;
    /** 客户端状态报告触发的目标重发最小间隔毫秒；0 表示不限制，仅建议测试使用。 */
    @Value("${kaer.distribution.reconcile-on-report-ms:10000}") long reconcileOnReportMillis = 10000;
    /** 客户端上报通知失败后自动下发重推令牌的最小间隔毫秒。 */
    @Value("${kaer.distribution.notify-retry-cooldown-ms:30000}") long notifyRetryCooldownMillis = 30000;
    /** 上一次扫描重推请求的时间，只由调度线程读写。 */
    private long lastNotifyRetryScanAt;
    /** 目标通知分发线程数，默认两个线程隔离不同连接的下行写入。 */
    @Value("${kaer.distribution.dispatch-threads:2}") int dispatchThreads = 2;
    /** 分发队列容量；队列满时保留 pending 标记，由下一轮轮询继续重试。 */
    @Value("${kaer.distribution.dispatch-queue:4096}") int dispatchQueueCapacity = 4096;
    /** 单条连接每次调度最多处理的配置集数量，避免订阅很多配置集的连接长期占用分发线程。 */
    @Value("${kaer.distribution.flush-batch-size:32}") int flushBatchSize = 32;
    /** 单轮轮询最多从背压重试队列取出的连接数。 */
    @Value("${kaer.distribution.retry-batch-size:128}") int retryBatchSize = 128;
    /** 单轮轮询最多从滚动全量核对队列处理的配置集订阅键数量。 */
    @Value("${kaer.distribution.reconcile-batch-size:128}") int reconcileBatchSize = 128;
    /** 异步持久化实例报告的线程数，避免数据库慢事务阻塞连接上行处理。 */
    @Value("${kaer.distribution.report-threads:2}") int reportThreads = 2;
    /** 异步持久化实例报告的队列容量；队列满时保留最新报告，等待下一次心跳覆盖重试。 */
    @Value("${kaer.distribution.report-queue:2048}") int reportQueueCapacity = 2048;
    /** 实例报告落库失败后的首次重试延迟毫秒，后续按指数退避增长。 */
    @Value("${kaer.distribution.report-retry-base-ms:1000}") long reportRetryBaseMillis = 1000;
    /** 实例报告落库失败后的最大重试延迟毫秒，避免长期故障时无限拉长恢复时间或形成忙循环。 */
    @Value("${kaer.distribution.report-retry-max-ms:30000}") long reportRetryMaxMillis = 30000;
    /** Watch 关闭后快速下线的异步线程数，避免关闭回调或空闲扫描线程直接写数据库。 */
    @Value("${kaer.distribution.disconnect-threads:2}") int disconnectThreads = 2;
    /** Watch 关闭快速下线的队列容量；队列满时放弃快速下线并由活跃窗口超时扫描兜底。 */
    @Value("${kaer.distribution.disconnect-queue:4096}") int disconnectQueueCapacity = 4096;
    /** Watch 应用层空闲超时毫秒；客户端每 10 秒发送一次完整报告，<=0 时关闭空闲清理。 */
    @Value("${kaer.distribution.watch-idle-ms:90000}") long watchIdleMillis = 90000;
    /** Watch 空闲巡检间隔毫秒；实际间隔不会超过空闲超时的三分之一，避免清理延迟过大。 */
    @Value("${kaer.distribution.watch-idle-sweep-ms:5000}") long watchIdleSweepMillis = 5000;
    /** 稳态心跳批量刷新周期毫秒；0 表示按实例活跃窗口自动推导并限制在安全上限内。 */
    @Value("${kaer.distribution.heartbeat-flush-ms:0}") long heartbeatFlushMillis = 0;
    /** 单次批量刷新最多合并的实例报告数，避免单个事务持锁过多。 */
    @Value("${kaer.distribution.heartbeat-batch-size:200}") int heartbeatBatchSize = 200;
    /** 单次批量刷新最多展开的订阅数，避免单事务锁范围随订阅数膨胀。 */
    @Value("${kaer.distribution.heartbeat-batch-subscriptions:2000}") int heartbeatBatchSubscriptions = 2000;
    /** 启动时计算并校验后的稳态心跳刷新周期，供调度器和测试读取。 */
    private long heartbeatFlushPeriodMillis;
    /** 上一次全量核对时间，只由调度线程读写。 */
    private long lastReconcileAt;
    /** gRPC 服务监听地址。 */
    @Value("${kaer.grpc.host}") String host;
    /** 监听端口；测试可传 0 由系统分配。 */
    @Value("${kaer.grpc.port}") int port;
    /** 证书路径，配置后启用 TLS。 */
    @Value("${kaer.grpc.cert:}") String cert;
    /** 与服务端证书配对的私钥路径。 */
    @Value("${kaer.grpc.key:}") String key;
    /** 强制要求 gRPC 启用 TLS。生产环境应开启，避免未配证书时静默退化为明文。 */
    @Value("${kaer.grpc.require-tls:false}") boolean requireTls;
    /** 是否对较大的 GetSnapshot 响应启用 Gzip 压缩。 */
    @Value("${kaer.distribution.compression.enabled:true}") boolean compressionEnabled = true;
    /** 触发压缩的正文最小字节数，避免对极小快照做无效压缩。 */
    @Value("${kaer.distribution.compression.min-bytes:1024}") int compressionMinBytes = 1024;
    /** 用于获取实际绑定端口和关闭监听的服务实例。 */
    private Server server;

    /** 组装分发所需的计划缓存、目标查询、报告存储、身份校验、变更游标和指标组件。 */
    public Distribution(SnapshotService snapshots, TargetPlanCache plans, PresenceService instances,
                        Access access, ReleaseMapper releases, ReportRetention retention, KaerMetrics metrics,
                        DistributionChangeBus changeBus, NodeIdentity nodeIdentity,
                        WatchSessionService watchSessions, NotifyRetryMapper notifyRetries) {
        this.snapshots = snapshots;
        this.plans = plans;
        this.instances = instances;
        this.access = access;
        this.releases = releases;
        this.retention = retention;
        this.metrics = metrics;
        this.changeBus = changeBus;
        this.nodeIdentity = nodeIdentity;
        this.watchSessions = watchSessions;
        this.notifyRetries = notifyRetries;
    }

    /** 创建固定数量的通知抖动桶；每个桶只存放待提交连接引用，不持有额外定时任务。 */
    private static List<ConcurrentLinkedQueue<Watch>> createNotifyBuckets() {
        List<ConcurrentLinkedQueue<Watch>> buckets = new ArrayList<>(NOTIFY_JITTER_BUCKETS);
        for (int i = 0; i < NOTIFY_JITTER_BUCKETS; i++) buckets.add(new ConcurrentLinkedQueue<>());
        return Collections.unmodifiableList(buckets);
    }

    /** 注册 Watch、GetSnapshot 及拦截器，启动 Netty，并周期检查活跃流的目标。 */
    @PostConstruct
    public void start() throws Exception {
        if (!started.compareAndSet(false, true)) return;
        // 强制 TLS 时证书和私钥必须同时存在，缺少配置直接拒绝启动，避免带着明文端口上线。
        if (requireTls && (cert.trim().isEmpty() || key.trim().isEmpty())) {
            throw new IllegalStateException("kaer.grpc.require-tls=true requires both kaer.grpc.cert and kaer.grpc.key");
        }
        // 只配一半证书同样无法建立 TLS，启动阶段直接给出明确原因。
        if (cert.trim().isEmpty() != key.trim().isEmpty()) {
            throw new IllegalStateException("kaer.grpc.cert and kaer.grpc.key must be configured together");
        }
        // 在启动监听前校验心跳刷新周期，配置过慢会在活跃窗口内来不及续期而被误判离线。
        heartbeatFlushPeriodMillis = resolveHeartbeatFlushPeriod();
        // 先创建分发线程池再启动 gRPC 服务，确保首个 Watch 建立后即可安全提交刷新任务。
        int threads = Math.max(1, dispatchThreads);
        int queueSize = Math.max(1, dispatchQueueCapacity);
        final AtomicInteger threadNumber = new AtomicInteger();
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-distribution-dispatch-" + threadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        dispatch = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<Runnable>(queueSize), threadFactory, new ThreadPoolExecutor.AbortPolicy());
        // 报告持久化使用独立线程池，与目标分发隔离，避免数据库慢事务反向阻塞连接上行回调。
        int reportWorkers = Math.max(1, reportThreads);
        int reportQueueSize = Math.max(1, reportQueueCapacity);
        final AtomicInteger reportThreadNumber = new AtomicInteger();
        ThreadFactory reportThreadFactory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-distribution-report-" + reportThreadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        reportExecutor = new ThreadPoolExecutor(reportWorkers, reportWorkers, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<Runnable>(reportQueueSize), reportThreadFactory, new ThreadPoolExecutor.AbortPolicy());
        // 连接关闭后的快速下线使用独立有界线程池，避免大批连接断开时与常规报告持久化互相阻塞。
        int disconnectWorkers = Math.max(1, disconnectThreads);
        int disconnectQueueSize = Math.max(1, disconnectQueueCapacity);
        final AtomicInteger disconnectThreadNumber = new AtomicInteger();
        ThreadFactory disconnectThreadFactory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-distribution-disconnect-" + disconnectThreadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        disconnectExecutor = new ThreadPoolExecutor(disconnectWorkers, disconnectWorkers, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<Runnable>(disconnectQueueSize), disconnectThreadFactory, new ThreadPoolExecutor.AbortPolicy());
        ServerServiceDefinition service = ServerServiceDefinition.builder(Rpc.SERVICE)
                .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(this::watch))
                .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall(this::fetch))
                .build();
        NettyServerBuilder builder = NettyServerBuilder.forAddress(new InetSocketAddress(host, port));
        if (!cert.isEmpty()) builder.useTransportSecurity(new File(cert), new File(key));
        server = builder.addService(ServerInterceptors.intercept(service, this)).build().start();
        // 服务启动后注册吊销监听，确保收到快照切换通知时可以安全关闭已经建立的在线流。
        access.addRevocationListener(revocationListener);
        // 事务提交后的本地或跨节点变更事件只做内存失效与唤醒，数据库增量轮询仍是正确性兜底。
        changeBus.subscribe(changeListener);
        lastReconcileAt = System.currentTimeMillis();
        // 允许测试缩短轮询间隔，但限制最小 10 毫秒，避免配置错误形成忙循环。
        long poll = Math.max(10L, pollMillis);
        timer.scheduleWithFixedDelay(this::poll, poll, poll, TimeUnit.MILLISECONDS);
        // 应用层空闲清理兜底半开连接和停止上报的客户端，释放其占用的订阅索引与待处理状态。
        if (watchIdleMillis > 0) {
            long idle = Math.max(10L, watchIdleMillis);
            long sweep = Math.max(10L, Math.min(watchIdleSweepMillis <= 0 ? idle / 3 : watchIdleSweepMillis, idle / 3));
            watchIdleScheduler.scheduleWithFixedDelay(this::closeIdleWatches, sweep, sweep, TimeUnit.MILLISECONDS);
        }
        // 稳态心跳先在节点内存合并，再按周期批量刷新 seen/seq，降低大规模连接下的数据库写压力。
        long heartbeatFlush = heartbeatFlushPeriodMillis;
        heartbeatFlushScheduler.scheduleWithFixedDelay(this::runHeartbeatFlushSchedule,
                heartbeatFlush, heartbeatFlush, TimeUnit.MILLISECONDS);
        // 变更通知抖动改为固定分桶批量提交：按抖动窗口均分节拍，每个节拍只排空一个桶。
        if (notifyJitterMillis > 0) {
            notifyBucketTickMillis = Math.max(1L,
                    (notifyJitterMillis + NOTIFY_JITTER_BUCKETS - 1) / NOTIFY_JITTER_BUCKETS);
            notifyJitterEnabled = true;
            notifyJitterScheduler.scheduleWithFixedDelay(this::drainNotifyBucket,
                    notifyBucketTickMillis, notifyBucketTickMillis, TimeUnit.MILLISECONDS);
        }
        // 分发轮询调度已启动，健康检查据此启用分发鲜度判定并开始计算启动宽限窗口。
        metrics.distributionStarted();
    }

    /** 返回系统实际分配的监听端口。 */
    public int listeningPort() {
        return server == null ? -1 : server.getPort();
    }

    /** 幂等关闭后台扫描、分发线程池和 gRPC 服务，并清理在线订阅索引。 */
    @PreDestroy
    public void stop() {
        if (!stopped.compareAndSet(false, true)) return;
        // 先注销吊销监听，再逐步关闭调度器和在线流，避免停机期间再次收到凭证变更回调。
        access.removeRevocationListener(revocationListener);
        changeBus.unsubscribe(changeListener);
        timer.shutdownNow();
        notifyJitterEnabled = false;
        notifyJitterScheduler.shutdownNow();
        reportRetryScheduler.shutdownNow();
        watchIdleScheduler.shutdownNow();
        heartbeatFlushScheduler.shutdownNow();
        ThreadPoolExecutor pool = dispatch;
        if (pool != null) pool.shutdownNow();
        // 先把仍在线的 Watch 按停机原因移出索引并提交会话关闭，再停止 gRPC 监听，
        // 避免服务关闭触发的取消回调抢先把它记录成普通客户端取消。
        for (Watch watch : new ArrayList<>(watches)) removeWatch(watch, "SHUTDOWN");
        Server currentServer = server;
        if (currentServer != null) currentServer.shutdownNow();
        retryQueue.clear();
        retryQueueSize.set(0);
        retryQueued.clear();
        for (ConcurrentLinkedQueue<Watch> bucket : notifyBuckets) bucket.clear();
        reconcileQueue.clear();
        reconcileQueueSize.set(0);
        activeScopes.clear();
        // 已提交的报告任务允许在短时间窗口内完成落库，关闭后不再调度新的报告任务。
        ThreadPoolExecutor reports = reportExecutor;
        if (reports != null) {
            reports.shutdown();
            try {
                if (!reports.awaitTermination(1, TimeUnit.SECONDS)) reports.shutdownNow();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                reports.shutdownNow();
            }
        }
        ThreadPoolExecutor disconnects = disconnectExecutor;
        if (disconnects != null) {
            disconnects.shutdown();
            try {
                if (!disconnects.awaitTermination(1, TimeUnit.SECONDS)) disconnects.shutdownNow();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                disconnects.shutdownNow();
            }
        }
        metrics.setDispatchQueue(0);
        metrics.setRetryQueue(0);
        metrics.setReconcileQueue(0);
        metrics.setChangeCursor(changeCursor);
        // 轮询调度已停止，健康检查不再把该进程视为分发节点。
        metrics.distributionStopped();
    }

    /** 计算稳态心跳批量刷新周期：必须明显小于实例活跃窗口，给上报延迟和故障重试留出余量。 */
    private long resolveHeartbeatFlushPeriod() {
        long activeMillis = TimeUnit.SECONDS.toMillis(Math.max(1, retention.activeSeconds()));
        long maxSafe = Math.max(10L, (activeMillis - HEARTBEAT_ACTIVE_MARGIN_MILLIS) / 2);
        if (heartbeatFlushMillis > 0) {
            if (heartbeatFlushMillis > maxSafe) {
                throw new IllegalStateException("kaer.distribution.heartbeat-flush-ms must not exceed "
                        + maxSafe + "ms for kaer.instance-active-seconds=" + retention.activeSeconds());
            }
            return Math.max(10L, heartbeatFlushMillis);
        }
        return Math.max(10L, Math.min(DEFAULT_HEARTBEAT_FLUSH_MILLIS, maxSafe));
    }

    /** 捕获周期调度异常，避免单次意外失败让 ScheduledExecutorService 永久停止后续刷新。 */
    private void runHeartbeatFlushSchedule() {
        try {
            scheduleHeartbeatFlush();
        } catch (RuntimeException e) {
            LOG.warn("heartbeat flush schedule failed", e);
        }
    }

    /**
     * 扫描节点内存中的稳态心跳并分批提交批量刷新。
     *
     * <p>调度线程只读取并标记 Watch 的待刷新心跳，不执行数据库操作。每批同时受报告数和展开后的订阅数限制，
     * 避免单个事务锁范围过大；报告线程池队列满或停机时释放本轮选择，下一周期继续重试。</p>
     */
    private void scheduleHeartbeatFlush() {
        if (stopped.get()) return;
        ThreadPoolExecutor pool = reportExecutor;
        if (pool == null) return;
        List<Watch> snapshot = new ArrayList<>(watches);
        if (snapshot.isEmpty()) return;
        int start = Math.floorMod(heartbeatScanCursor.getAndIncrement(), snapshot.size());
        int maxReports = Math.max(1, heartbeatBatchSize);
        int maxSubscriptions = Math.max(1, heartbeatBatchSubscriptions);
        List<List<HeartbeatFlush>> chunks = new ArrayList<>();
        List<HeartbeatFlush> current = new ArrayList<>();
        int currentSubscriptions = 0;
        for (int i = 0; i < snapshot.size() && !stopped.get(); i++) {
            Watch watch = snapshot.get((start + i) % snapshot.size());
            Wire.ClientReport report = watch.trySelectHeartbeatFlush();
            if (report == null) continue;
            int subscriptions = report.getSubscriptionsCount();
            if (!current.isEmpty()
                    && (current.size() >= maxReports || currentSubscriptions + subscriptions > maxSubscriptions)) {
                chunks.add(current);
                current = new ArrayList<>();
                currentSubscriptions = 0;
            }
            current.add(new HeartbeatFlush(watch, report));
            currentSubscriptions += subscriptions;
        }
        if (!current.isEmpty()) chunks.add(current);
        if (chunks.isEmpty()) return;
        for (int i = 0; i < chunks.size(); i++) {
            if (stopped.get()) {
                releaseHeartbeatChunks(chunks, i);
                return;
            }
            List<HeartbeatFlush> chunk = chunks.get(i);
            try {
                pool.execute(() -> flushHeartbeatChunk(chunk));
            } catch (RejectedExecutionException e) {
                metrics.heartbeatFlushRejected();
                releaseHeartbeatChunks(chunks, i);
                return;
            }
        }
    }

    /** 在一个事务内批量刷新一批稳态心跳；失败时保留内存心跳，下一周期继续重试。 */
    private void flushHeartbeatChunk(List<HeartbeatFlush> chunk) {
        if (stopped.get()) {
            releaseHeartbeatChunk(chunk);
            return;
        }
        List<PresenceService.IncomingReport> incoming = new ArrayList<>(chunk.size());
        for (HeartbeatFlush flush : chunk) {
            incoming.add(new PresenceService.IncomingReport(flush.watch.scope, flush.watch.clientIp, flush.report));
        }
        try {
            instances.reportBatch(incoming);
            touchWatchSessions(chunk);
            metrics.heartbeatFlushed(chunk.size());
            for (HeartbeatFlush flush : chunk) flush.watch.heartbeatFlushSucceeded(flush.report);
        } catch (RuntimeException e) {
            metrics.heartbeatFlushFailed();
            LOG.warn("failed to flush {} aggregated instance heartbeats", chunk.size(), e);
            releaseHeartbeatChunk(chunk);
        }
    }

    /** 批量刷新本批心跳对应的 Watch 会话活跃时间；失败只记录指标，不影响已落库的实例心跳。 */
    private void touchWatchSessions(List<HeartbeatFlush> chunk) {
        List<WatchSessionTouch> touches = new ArrayList<>(chunk.size());
        for (HeartbeatFlush flush : chunk) {
            touches.add(new WatchSessionTouch(flush.watch.sessionId, flush.report.getBoot()));
        }
        try {
            watchSessions.reportBatch(touches);
        } catch (RuntimeException e) {
            metrics.watchSessionReportFailed();
            LOG.warn("failed to refresh {} watch session heartbeat(s)", touches.size(), e);
        }
    }

    /** 释放指定批次及后续批次的在途选择标记，使下一轮可以重新选择这些心跳。 */
    private void releaseHeartbeatChunks(List<List<HeartbeatFlush>> chunks, int from) {
        for (int i = from; i < chunks.size(); i++) releaseHeartbeatChunk(chunks.get(i));
    }

    /** 释放单批心跳的在途选择标记，不丢弃 Watch 中保存的最新待刷新报告。 */
    private void releaseHeartbeatChunk(List<HeartbeatFlush> chunk) {
        for (HeartbeatFlush flush : chunk) flush.watch.heartbeatFlushFailed(flush.report);
    }

    /** 认证 token 并校验实例头，将授权 scope 和实例标识放入调用上下文。 */
    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                                                        ServerCallHandler<Q, R> next) {
        String scope = access.scope(headers.get(Rpc.TOKEN), false);
        String credentialDigest = Access.bearerDigest(headers.get(Rpc.TOKEN));
        String instance = headers.get(INSTANCE_HEADER);
        if (scope == null || credentialDigest == null || instance == null
                || !instance.matches("[a-zA-Z0-9_.-]{1,128}")) {
            call.close(Status.UNAUTHENTICATED, new Metadata());
            return new ServerCall.Listener<Q>() { };
        }
        SocketAddress remote = call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
        InetSocketAddress peer = remote instanceof InetSocketAddress ? (InetSocketAddress) remote : null;
        String ip = peer != null && peer.getAddress() != null
                ? peer.getAddress().getHostAddress().split("%", 2)[0] : "";
        // 读取客户端声明的可接受编码，后续 GetSnapshot 只在客户端支持 gzip 时显式请求压缩。
        boolean acceptsGzip = acceptsGzip(headers);
        // gRPC 的 withValues 最多接收四组键值，这里逐项写入，避免新增凭证摘要后超过重载上限。
        Context context = Context.current()
                .withValue(SCOPE, scope)
                .withValue(INSTANCE, instance)
                .withValue(CLIENT_IP, ip)
                .withValue(CREDENTIAL_DIGEST, credentialDigest)
                .withValue(ACCEPTS_GZIP, acceptsGzip);
        return Contexts.interceptCall(context, call, headers, next);
    }

    /** 判断客户端是否在 grpc-accept-encoding 中声明支持 gzip。 */
    private static boolean acceptsGzip(Metadata headers) {
        Iterable<String> values = headers.getAll(ACCEPT_ENCODING_HEADER);
        if (values == null) return false;
        for (String value : values) {
            if (value == null) continue;
            for (String token : value.split(",")) {
                if (GZIP.equalsIgnoreCase(token.trim())) return true;
            }
        }
        return false;
    }

    /**
     * 校验实例当前目标并读取对应全量快照。
     *
     * <p>Watch 下发和 GetSnapshot 共享同一份目标计划缓存：Watch 先通过缓存计算目标并通知客户端，
     * 客户端携带该目标请求正文时，这里再次用缓存计算当前目标并逐字段比对。这样既避免每次拉取正文都直查数据库，
     * 也保证客户端只能读取当前缓存认可的版本，不会按过期或伪造目标拿到不应可见的内容。发布或灰度变化后，
     * 缓存由 target_change 增量失效和全量核对兜底刷新，最多滞后一个轮询窗口。</p>
     */
    private void fetch(Wire.Target request, StreamObserver<Wire.Snapshot> out) {
        metrics.snapshotFetchStarted();
        long started = System.nanoTime();
        boolean failureRecorded = false;
        try {
            String scope = SCOPE.get();
            TargetPlan plan = plans.get(scope, request.getDataSetId());
            Wire.Target current = plan == null ? null : plan.target(INSTANCE.get(), CLIENT_IP.get());
            // 手动重推令牌只影响客户端是否重放回调，不属于快照内容身份；校验目标时忽略该字段。
            if (current == null || !Targets.sameIdentity(current, request)) {
                metrics.snapshotTargetMismatch();
                metrics.snapshotFetchFailed(System.nanoTime() - started);
                failureRecorded = true;
                out.onError(Status.FAILED_PRECONDITION.asRuntimeException());
                return;
            }
            // 撤销目标只下发空快照语义，不存在可拉取的正文；即使目标完全匹配也拒绝拉取。
            if (Targets.isRevoked(current)) {
                // 撤销是正常业务状态，单独计数，避免污染目标不一致告警。
                metrics.snapshotRevoked();
                metrics.snapshotFetchFailed(System.nanoTime() - started);
                failureRecorded = true;
                out.onError(Status.FAILED_PRECONDITION.withDescription("configuration set revoked")
                        .asRuntimeException());
                return;
            }
            byte[] content = snapshots.content(scope, current.getDataSetId(), current.getVersion());
            // 仅对超过阈值且客户端支持 gzip 的响应请求压缩，旧客户端或小正文保持 identity 编码。
            boolean compress = compressionEnabled && content.length >= compressionMinBytes
                    && Boolean.TRUE.equals(ACCEPTS_GZIP.get()) && out instanceof ServerCallStreamObserver;
            if (compress) {
                @SuppressWarnings("unchecked")
                ServerCallStreamObserver<Wire.Snapshot> observer = (ServerCallStreamObserver<Wire.Snapshot>) out;
                observer.setCompression(GZIP);
                metrics.snapshotCompressed();
            } else {
                metrics.snapshotCompressionBypassed();
            }
            out.onNext(Wire.Snapshot.newBuilder().setTarget(current)
                    .setContent(ByteString.copyFrom(content)).build());
            out.onCompleted();
            metrics.snapshotFetchSucceeded(content.length, System.nanoTime() - started);
        } catch (RuntimeException e) {
            // 查询异常或读取内容失败时记录失败耗时，保持原 gRPC 异常语义向上抛出。
            if (!failureRecorded) metrics.snapshotFetchFailed(System.nanoTime() - started);
            throw e;
        }
    }

    /** 为每条流独立记录订阅及通知进度，取消时移出扫描集合。 */
    private StreamObserver<Wire.ClientReport> watch(StreamObserver<Wire.Target> out) {
        Watch watch = new Watch(SCOPE.get(), INSTANCE.get(), CLIENT_IP.get(), CREDENTIAL_DIGEST.get(),
                nodeIdentity.nodeId(), out);
        watches.add(watch);
        metrics.watchOpened();
        try {
            ((ServerCallStreamObserver<?>) out).setOnCancelHandler(() -> removeWatch(watch, "CANCEL"));
        } catch (RuntimeException e) {
            removeWatch(watch, "CANCEL");
            throw e;
        }
        scheduleWatchSessionOpen(watch);
        return watch;
    }

    /**
     * 处理一批被吊销的客户端凭证：关闭匹配摘要的在线 Watch，并返回连接关闭原因。
     *
     * <p>该方法由凭证重载线程或手动 reload 调用，必须先复制在线连接快照再逐个关闭，避免边遍历
     * ConcurrentHashMap 边由关闭回调触发移除。removeWatch 负责幂等去重，只有真正完成在线到关闭
     * 切换的连接才累计吊销指标并写入 UNAUTHENTICATED，防止并发 reload 重复计数。</p>
     *
     * @param credentialDigests 被移除或授权范围发生变化的客户端令牌摘要集合
     */
    private void revokeWatches(Set<String> credentialDigests) {
        if (credentialDigests == null || credentialDigests.isEmpty() || stopped.get()) return;
        int revoked = 0;
        for (Watch watch : new ArrayList<>(watches)) {
            if (watch.credentialDigest == null || !credentialDigests.contains(watch.credentialDigest)) continue;
            if (!removeWatch(watch, "REVOKED")) continue;
            metrics.watchRevoked();
            // removeWatch 已经释放连接锁，这里只通过 closeWithError 获取发送锁，避免锁嵌套。
            watch.closeWithError(Status.UNAUTHENTICATED);
            revoked++;
        }
        if (revoked > 0) LOG.info("closed {} active watch(es) after client credential revocation", revoked);
    }

    /**
     * 主动关闭超过空闲阈值的 Watch 连接。
     *
     * <p>客户端稳态下每 10 秒发送一次完整状态报告，服务端据此刷新连接活跃时间。超过阈值没有任何有效
     * 上行报告的连接按半开或失联处理，先移除订阅索引再以 DEADLINE_EXCEEDED 关闭下层流，客户端会按
     * 既有重连策略重新建立连接并恢复订阅。</p>
     */
    private void closeIdleWatches() {
        if (stopped.get()) return;
        long idleNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(10L, watchIdleMillis));
        long now = System.nanoTime();
        int closed = 0;
        for (Watch watch : watches) {
            if (watch.closed || now - watch.lastActivityNanos < idleNanos) continue;
            if (!removeWatch(watch, "IDLE")) continue;
            metrics.watchIdleClosed();
            watch.closeWithError(Status.DEADLINE_EXCEEDED.withDescription("watch idle timeout"));
            closed++;
        }
        if (closed > 0) LOG.info("closed {} idle watch(es)", closed);
    }

    /**
     * 单轮调度：消费增量变更、滚动执行全量核对并限量消费背压重试队列。
     *
     * <p>轮询线程只做轻量标记和调度，不执行目标计算和 gRPC 写入，因此不会被慢连接或慢 SQL 长时间占住。
     * 全量核对和重试队列都按批次消费，在线连接很多时不会在单轮内一次性唤醒所有连接。</p>
     */
    private void poll() {
        if (stopped.get()) return;
        long started = System.nanoTime();
        boolean success = true;
        try {
            try {
                boolean firstCursor = ensureCursor();
                if (firstCursor) {
                    // 首次拿到游标前建立的订阅可能错过窗口期内的变更，清空计划缓存并启动一轮滚动核对。
                    plans.invalidateAll();
                    beginReconcileRound();
                }
                drainChanges();
            } catch (RuntimeException e) {
                success = false;
                metrics.changeScanFailed();
                LOG.warn("incremental target change scan failed", e);
            }
            long now = System.currentTimeMillis();
            // 无在线订阅时无需做全量核对；上一轮尚未结束时也不开启新一轮，避免队列被反复清空导致尾部订阅键长期轮不到。
            if (!subscribers.isEmpty()
                    && now - lastReconcileAt >= Math.max(pollMillis, reconcileMillis)
                    && reconcileQueue.isEmpty()) {
                lastReconcileAt = now;
                // 全量核对同时失效计划缓存，兜底漏消费变更或外部直接改库导致的缓存漂移。
                plans.invalidateAll();
                metrics.reconcile();
                beginReconcileRound();
            }
            drainReconcileBatch();
            drainRetryBatch();
            try {
                drainNotifyRetries();
            } catch (RuntimeException e) {
                LOG.warn("notify retry scan failed", e);
            }
            updateSchedulerMetrics();
        } catch (RuntimeException e) {
            success = false;
            LOG.warn("distribution poll failed", e);
        } finally {
            metrics.pollFinished(System.nanoTime() - started, success);
        }
    }

    /**
     * 按自增游标读取本节点订阅工作空间内的 target_change，并把变更映射为对应订阅的待刷新标记。
     *
     * <p>无在线订阅时不查询变更明细，只把游标推进到当前最大 ID；有订阅时只查询活跃工作空间，
     * 避免每个分发节点每秒扫描与自己无关的变更行。单批内先按工作空间和配置集去重，避免同一配置集
     * 的一串变更触发重复缓存失效和多次唤醒；每批最多消费 500 条，单轮最多消费 20 批，
     * 防止积压时长期占用调度线程。</p>
     */
    private void drainChanges() {
        for (int batch = 0; batch < MAX_CHANGE_BATCHES_PER_POLL; batch++) {
            if (subscribers.isEmpty()) {
                advanceCursorToLatest();
                return;
            }
            List<String> scopes = new ArrayList<>(activeScopes.keySet());
            if (scopes.isEmpty()) {
                advanceCursorToLatest();
                return;
            }
            // 先固定本轮上界，本批只处理该上界之前的数据，扫描完成后安全推进到上界，期间新增变更留给下一轮。
            long upTo = releases.latestChangeId();
            if (upTo <= changeCursor) return;
            List<Map<String, Object>> rows = releases.changesBetween(changeCursor, upTo, scopes);
            if (rows == null || rows.isEmpty()) {
                changeCursor = upTo;
                return;
            }
            long max = changeCursor;
            Set<String> wildcardScopes = new LinkedHashSet<>();
            Map<String, Set<String>> changedByScope = new LinkedHashMap<>();
            for (Map<String, Object> row : rows) {
                Object idValue = row.get("ID");
                if (idValue == null) continue;
                long id = number(idValue);
                if (id > max) max = id;
                String scope = text(row.get("SCOPE"));
                String name = text(row.get("NAME"));
                if (scope == null || name == null) continue;
                // name 为 "*" 表示站点角色或代次发生变化，需要刷新该工作空间下的全部在线订阅。
                if ("*".equals(name)) {
                    wildcardScopes.add(scope);
                } else {
                    changedByScope.computeIfAbsent(scope, key -> new LinkedHashSet<>()).add(name);
                }
            }
            // 必须先失效计划缓存，再标记 pending，确保被唤醒的分发线程读到的是最新数据库计划。
            for (String scope : wildcardScopes) {
                plans.invalidateScope(scope);
                markScopePending(scope);
                changedByScope.remove(scope);
            }
            for (Map.Entry<String, Set<String>> entry : changedByScope.entrySet()) {
                String scope = entry.getKey();
                for (String dataSetId : entry.getValue()) {
                    plans.invalidate(scope, dataSetId);
                    markDataSetPending(scope, dataSetId);
                }
            }
            changeCursor = max;
            metrics.changesConsumed(rows.size());
            // 未取满一批说明 (changeCursor, upTo] 内本节点相关的变更已全部消费，可把游标推进到上界。
            if (rows.size() < CHANGE_BATCH_SIZE) {
                changeCursor = upTo;
                return;
            }
        }
    }

    /** 本节点没有在线订阅时跳过明细扫描，只把游标推进到当前最大变更 ID。 */
    private void advanceCursorToLatest() {
        long latest = releases.latestChangeId();
        if (latest > changeCursor) changeCursor = latest;
    }

    /**
     * 首次从数据库读取最大自增 ID 作为起点；历史变更无需重放。
     *
     * @return 本次调用是否刚刚完成初始化
     */
    private synchronized boolean ensureCursor() {
        if (cursorReady) return false;
        changeCursor = releases.latestChangeId();
        cursorReady = true;
        return true;
    }

    /** 把某个配置集的变更标记到订阅了它的在线流上。 */
    private void markDataSetPending(String scope, String dataSetId) {
        Set<Watch> targets = subscribers.get(subscriptionKey(scope, dataSetId));
        if (targets == null || targets.isEmpty()) return;
        for (Watch watch : targets) watch.markPending(dataSetId);
    }

    /**
     * 处理本机或跨节点发布的分发变更事件。
     *
     * <p>事件只做计划缓存失效和连接唤醒，不访问数据库、不写 gRPC，也不依赖 {@code revision} 去重；
     * 重复、乱序或丢失都不会破坏正确性。事件先失效缓存再标记待刷新，保证被唤醒的连接读到最新计划。</p>
     */
    void onChangeEvent(DistributionChangeEvent event) {
        if (event == null || stopped.get()) return;
        String scope = event.scope;
        String dataSetId = event.dataSetId;
        if (scope == null || scope.isEmpty() || dataSetId == null || dataSetId.isEmpty()) return;
        if (event.resync) {
            resyncAll();
            metrics.eventSyncApplied();
            return;
        }
        if (!activeScopes.containsKey(scope)) return;
        try {
            if ("*".equals(dataSetId)) {
                plans.invalidateScope(scope);
                markScopePending(scope);
                metrics.eventSyncApplied();
                return;
            }
            if (!subscribers.containsKey(subscriptionKey(scope, dataSetId))) return;
            plans.invalidate(scope, dataSetId);
            markDataSetPending(scope, dataSetId);
            metrics.eventSyncApplied();
        } catch (RuntimeException e) {
            LOG.warn("distribution change event apply failed scope={} set={}", scope, dataSetId, e);
        }
    }

    /** 对端明确要求重同步时，全量失效计划缓存并唤醒本节点全部在线订阅。 */
    private void resyncAll() {
        plans.invalidateAll();
        beginReconcileRound();
        for (Watch watch : watches) watch.markAllPending();
    }

    /** 把工作空间级变更标记到该 scope 下的全部在线流上。 */
    private void markScopePending(String scope) {
        for (Watch watch : watches) {
            if (scope.equals(watch.scope)) watch.markAllPending();
        }
    }

    /** 清空上一轮残余并按当前配置集订阅键开始一轮滚动全量核对。 */
    private void beginReconcileRound() {
        reconcileQueue.clear();
        int queued = 0;
        for (String key : subscribers.keySet()) {
            reconcileQueue.offer(key);
            queued++;
        }
        reconcileQueueSize.set(queued);
    }

    /** 从滚动核对队列取出有限数量配置集订阅键，共享核对并标记该配置集下的全部连接。 */
    private void drainReconcileBatch() {
        int limit = Math.max(1, reconcileBatchSize);
        for (int i = 0; i < limit && !stopped.get(); i++) {
            String key = reconcileQueue.poll();
            if (key == null) {
                reconcileQueueSize.set(0);
                return;
            }
            reconcileQueueSize.updateAndGet(value -> Math.max(0, value - 1));
            // 配置集标识不允许包含斜杠，因此按最后一个分隔符可还原工作空间与配置集。
            int separator = key.lastIndexOf('/');
            if (separator <= 0 || separator >= key.length() - 1) continue;
            // 排队后订阅可能已经全部关闭，跳过无订阅配置集避免无意义查询。
            if (!subscribers.containsKey(key)) continue;
            String scope = key.substring(0, separator);
            String dataSetId = key.substring(separator + 1);
            // 先失效缓存再标记，保证核对批次读取数据库最新计划；同一配置集下的所有连接共享这次查询。
            plans.invalidate(scope, dataSetId);
            markDataSetPending(scope, dataSetId);
        }
    }

    /**
     * 按固定节拍轮转排空一个通知抖动桶。
     *
     * <p>桶内连接在入桶前已经占用 Watch.scheduled 槽位，这里逐条提交到分发线程池；被线程池拒绝的连接
     * 进入背压重试队列，由轮询线程按可用容量继续消费，不会留在桶内成为忙循环。</p>
     */
    private void drainNotifyBucket() {
        if (stopped.get()) return;
        int index = Math.floorMod(notifyBucketCursor.getAndIncrement(), notifyBuckets.size());
        ConcurrentLinkedQueue<Watch> bucket = notifyBuckets.get(index);
        Watch watch;
        while (!stopped.get() && (watch = bucket.poll()) != null) {
            watch.submitJitteredDispatch();
        }
    }

    /**
     * 从背压重试队列取出连接重新提交分发，仍未成功提交的连接会再次回到队尾。
     *
     * <p>基础批量由 retry-batch-size 控制；当分发队列仍有较多余量时按剩余容量放大本轮处理量，
     * 让线程池从瞬时满载恢复后快速追平积压，而不是固定按 retry-batch-size 缓慢消化。</p>
     */
    private void drainRetryBatch() {
        if (stopped.get()) return;
        int baseLimit = Math.max(1, retryBatchSize);
        int limit = baseLimit;
        ThreadPoolExecutor pool = dispatch;
        if (pool != null) {
            int capacity = Math.max(1, dispatchQueueCapacity);
            int remaining = Math.max(0, capacity - pool.getQueue().size());
            limit = Math.min(capacity, Math.max(baseLimit, remaining));
        }
        for (int i = 0; i < limit && !stopped.get(); i++) {
            Watch watch = retryQueue.poll();
            if (watch == null) return;
            retryQueued.remove(watch);
            metrics.setRetryQueue(retryQueueSize.decrementAndGet());
            // 连接已关闭或 pending 已被其他路径处理时无需再次提交。
            if (!watches.contains(watch) || !watch.hasPending()) continue;
            DispatchResult result = watch.requestDispatch(false);
            if (result == DispatchResult.REJECTED) {
                // 线程池仍然满载时立即结束本轮，避免继续出队后再次被拒绝形成空扫描。
                enqueueRetry(watch);
                return;
            }
        }
    }

    /** 把因线程池满被拒绝的连接加入重试队列，同一连接最多保留一个排队引用。 */
    private void enqueueRetry(Watch watch) {
        if (stopped.get() || !retryQueued.add(watch)) return;
        retryQueueSize.incrementAndGet();
        retryQueue.offer(watch);
        metrics.setRetryQueue(retryQueueSize.get());
    }

    /**
     * 扫描本节点活跃工作空间的手动重推请求，匹配本机 Watch 后认领并下发重推令牌。
     *
     * <p>控制面只写请求表，不直接访问客户端连接；每个分发节点只处理本机活跃工作空间，
     * 匹配不到连接的请求保持待消费状态，由持有连接的节点或后续轮询继续处理，超时后自动过期。</p>
     */
    private void drainNotifyRetries() {
        if (stopped.get() || activeScopes.isEmpty()) return;
        long now = System.currentTimeMillis();
        long interval = Math.max(10L, Math.max(pollMillis, notifyRetryScanMillis));
        if (now - lastNotifyRetryScanAt < interval) return;
        lastNotifyRetryScanAt = now;
        long since = now - Math.max(1L, notifyRetryTtlMillis);
        int limit = Math.max(1, notifyRetryBatchSize);
        for (String scope : new ArrayList<>(activeScopes.keySet())) {
            if (stopped.get()) return;
            for (NotifyRetryRow row : notifyRetries.pending(scope, since, limit)) {
                deliverNotifyRetry(row, now);
            }
        }
    }

    /** 把一条重推请求匹配到本机持有的 Watch；CAS 认领成功后才下发，避免多节点重复消费。 */
    private void deliverNotifyRetry(NotifyRetryRow row, long now) {
        if (row == null || row.id == null || row.scope == null || row.dataSetId == null
                || row.instance == null || row.boot == null || row.token == null || row.token.isEmpty()) return;
        List<Watch> matches = new ArrayList<>();
        for (Watch watch : watches) {
            if (watch.matchesNotifyRetry(row)) matches.add(watch);
        }
        if (matches.isEmpty()) return;
        if (notifyRetries.claim(row.id, nodeIdentity.nodeId(), now) != 1) return;
        metrics.notifyRetryClaimed();
        LOG.info("notify retry claimed id={} scope={} set={} instance={}", row.id, row.scope, row.dataSetId, row.instance);
        for (Watch watch : matches) watch.markNotifyRetry(row.dataSetId, row.token);
    }

    /** 以常数时间刷新调度队列、重试队列、全量核对队列和变更游标仪表，不再每秒全量遍历在线连接。 */
    private void updateSchedulerMetrics() {
        ThreadPoolExecutor pool = dispatch;
        metrics.setDispatchQueue(pool == null ? 0 : pool.getQueue().size());
        metrics.setRetryQueue(retryQueueSize.get());
        metrics.setReconcileQueue(reconcileQueueSize.get());
        metrics.setChangeCursor(changeCursor);
    }

    /**
     * 把一个配置集订阅加入索引，使其后续能收到定向刷新。
     *
     * <p>订阅键首次出现时同时增加工作空间计数并主动失效对应计划缓存，避免本节点此前没有订阅、
     * 已跳过该配置集变更时首次刷新仍读到旧缓存。</p>
     */
    private void register(Watch watch, String dataSetId) {
        String key = subscriptionKey(watch.scope, dataSetId);
        synchronized (subscriptionLock) {
            Set<Watch> targets = subscribers.get(key);
            if (targets == null) {
                targets = ConcurrentHashMap.newKeySet();
                targets.add(watch);
                subscribers.put(key, targets);
                activeScopes.merge(watch.scope, 1, Integer::sum);
                plans.invalidate(watch.scope, dataSetId);
            } else {
                targets.add(watch);
            }
        }
    }

    /**
     * 从订阅索引移除一个配置集，索引为空时删除节点并减少工作空间订阅键计数。
     *
     * <p>工作空间计数归零时同步释放该工作空间的计划缓存，避免无在线订阅的工作空间长期占用内存。</p>
     */
    private void unregister(Watch watch, String dataSetId) {
        String key = subscriptionKey(watch.scope, dataSetId);
        synchronized (subscriptionLock) {
            Set<Watch> targets = subscribers.get(key);
            if (targets == null) return;
            targets.remove(watch);
            if (!targets.isEmpty()) return;
            subscribers.remove(key, targets);
            Integer remaining = activeScopes.computeIfPresent(watch.scope,
                    (scope, count) -> count <= 1 ? null : count - 1);
            if (remaining == null) plans.invalidateScope(watch.scope);
        }
    }

    /** 根据工作空间和配置集生成索引键；配置集标识不允许包含斜杠，因此不会与 scope 分隔符冲突。 */
    private static String subscriptionKey(String scope, String dataSetId) {
        return scope + "/" + dataSetId;
    }

    /** 从数据库 Map 中提取数字，兼容不同驱动返回 Integer、Long 或字符串的情况。 */
    private static long number(Object value) {
        return value instanceof Number ? ((Number) value).longValue() : Long.parseLong(String.valueOf(value));
    }

    /** 从数据库 Map 中提取字符串，空值返回 null。 */
    private static String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /**
     * 移除一条流及其全部订阅索引，重复调用保持幂等。
     *
     * @return 本次调用是否真正完成了从在线到关闭的状态切换
     */
    private boolean removeWatch(Watch watch, String reason) {
        List<String> subscriptions;
        Wire.ClientReport lastReport;
        String sessionBoot;
        synchronized (watch) {
            if (watch.closed) return false;
            watch.closed = true;
            subscriptions = new ArrayList<>(watch.subscribed);
            lastReport = watch.last;
            sessionBoot = watch.sessionBoot;
            int beforePending = watch.pending.size();
            watch.subscribed.clear();
            watch.pending.clear();
            // 关闭连接时同步扣减待刷新配置集指标，保证增量仪表与服务实际状态一致。
            watch.pendingChanged(beforePending);
            watch.sent.clear();
            watch.last = null;
            watch.wakeAgain.set(false);
        }
        // 上行流结束后不再保留报告或退避任务，避免客户端重连后旧连接继续写数据库。
        watch.clearReportState();
        watches.remove(watch);
        for (String dataSetId : subscriptions) unregister(watch, dataSetId);
        metrics.subscriptionsRemoved(subscriptions.size());
        scheduleWatchSessionClose(watch.sessionId, watch.scope, watch.instance, watch.clientIp,
                watch.nodeId, sessionBoot, reason);
        if (!stopped.get()) scheduleDisconnect(watch.scope, watch.instance, watch.clientIp, lastReport);
        metrics.watchClosed();
        return true;
    }

    /** 异步写入 Watch 会话建立记录；队列满或停机时记录拒绝指标，由目录状态兜底发现。 */
    private void scheduleWatchSessionOpen(Watch watch) {
        ThreadPoolExecutor pool = disconnectExecutor;
        if (pool == null) {
            metrics.watchSessionOpenRejected();
            return;
        }
        try {
            pool.execute(() -> {
                try {
                    watchSessions.open(watch.sessionId, watch.scope, watch.instance, watch.clientIp, watch.nodeId);
                } catch (RuntimeException e) {
                    metrics.watchSessionOpenFailed();
                    LOG.warn("failed to persist watch session open {}", watch.sessionId, e);
                }
            });
        } catch (RejectedExecutionException e) {
            metrics.watchSessionOpenRejected();
        }
    }

    /** 异步写入 Watch 会话关闭记录；即使分发服务正在停机也必须尝试落库。 */
    private void scheduleWatchSessionClose(String sessionId, String scope, String instance, String clientIp,
                                           String nodeId, String boot, String reason) {
        ThreadPoolExecutor pool = disconnectExecutor;
        if (pool == null) {
            metrics.watchSessionCloseRejected();
            return;
        }
        try {
            pool.execute(() -> {
                try {
                    watchSessions.close(sessionId, scope, instance, clientIp, nodeId, boot, reason);
                } catch (RuntimeException e) {
                    metrics.watchSessionCloseFailed();
                    LOG.warn("failed to persist watch session close {} for {}/{}",
                            sessionId, scope, instance, e);
                }
            });
        } catch (RejectedExecutionException e) {
            metrics.watchSessionCloseRejected();
        }
    }

    /**
     * 把 Watch 关闭后的快速下线提交到独立线程池。
     *
     * <p>关闭回调只做内存清理和任务投递，不在 gRPC 回调或扫描线程内等待数据库；队列满时放弃本次快速下线，
     * 由活跃窗口超时扫描兜底，避免连接风暴期间阻塞其它连接的生命周期处理。</p>
     */
    private void scheduleDisconnect(String scope, String instance, String clientIp, Wire.ClientReport report) {
        if (stopped.get() || report == null || report.getSubscriptionsCount() == 0) return;
        List<String> dataSetIds = new ArrayList<>(report.getSubscriptionsCount());
        for (Wire.Subscription sub : report.getSubscriptionsList()) dataSetIds.add(sub.getDataSetId());
        ThreadPoolExecutor pool = disconnectExecutor;
        if (pool == null) {
            metrics.presenceDisconnectRejected();
            return;
        }
        final String boot = report.getBoot();
        final long sequence = report.getSequence();
        try {
            pool.execute(() -> {
                if (stopped.get()) return;
                try {
                    instances.disconnect(scope, clientIp, instance, boot, sequence, dataSetIds);
                } catch (RuntimeException e) {
                    metrics.presenceDisconnectFailed();
                    LOG.warn("failed to mark instance disconnected for {}/{}", scope, instance, e);
                }
            });
        } catch (RejectedExecutionException e) {
            metrics.presenceDisconnectRejected();
        }
    }

    /** 忽略序号后的报告业务状态签名，订阅按配置集排序后比较，消除上报顺序差异。 */
    private static final class ReportSignature {
        /** 客户端启动标识发生变化时必须立即落库，不属于稳态心跳。 */
        private final String boot;
        /** 排序后的订阅状态，覆盖生效版本、通知进度、加载状态和错误等全部业务字段。 */
        private final List<Wire.Subscription> subscriptions;

        private ReportSignature(String boot, List<Wire.Subscription> subscriptions) {
            this.boot = boot;
            this.subscriptions = subscriptions;
        }

        static ReportSignature of(Wire.ClientReport report) {
            List<Wire.Subscription> sorted = new ArrayList<>(report.getSubscriptionsList());
            sorted.sort(Comparator.comparing(Wire.Subscription::getDataSetId));
            return new ReportSignature(report.getBoot(), sorted);
        }

        @Override public boolean equals(Object other) {
            if (this == other) return true;
            if (!(other instanceof ReportSignature)) return false;
            ReportSignature that = (ReportSignature) other;
            return boot.equals(that.boot) && subscriptions.equals(that.subscriptions);
        }

        @Override public int hashCode() {
            return 31 * boot.hashCode() + subscriptions.hashCode();
        }
    }

    /** 一份已从 Watch 选出的稳态心跳及其在途批量刷新任务。 */
    private static final class HeartbeatFlush {
        final Watch watch;
        final Wire.ClientReport report;

        HeartbeatFlush(Watch watch, Wire.ClientReport report) {
            this.watch = watch;
            this.report = report;
        }
    }

    /** 单个目标发送结果，用于决定继续处理当前批、等待下一轮还是结束连接。 */
    private enum SendOutcome {
        /** 成功发送目标通知。 */
        CONTINUE,
        /** 无需发送（订阅已移除、目标为空或目标未变化）。 */
        SKIP,
        /** 下行流暂不可写，当前及剩余配置集需要放回 pending 等待下一轮。 */
        DEFER,
        /** 连接已关闭或写入失败，停止处理剩余配置集。 */
        STOP
    }

    /** 单次分发提交结果，用于区分已提交、已有任务、需要背压重试和服务已关闭。 */
    private enum DispatchResult {
        /** 已成功提交到分发线程池。 */
        SUBMITTED,
        /** 当前连接已有排队或执行中的分发任务，无需重复提交。 */
        ALREADY_SCHEDULED,
        /** 分发线程池已满或尚未初始化，需要进入重试队列等待下一轮。 */
        REJECTED,
        /** 服务正在关闭，拒绝新的分发任务。 */
        STOPPED
    }

    /** 一条双向流的状态，实例报告与异步分发线程通过连接级状态锁协调订阅和目标进度。 */
    private class Watch implements StreamObserver<Wire.ClientReport> {

        /** 流创建时固定的授权范围和实例名。 */
        final String scope, instance, clientIp;
        /** 当前 Watch 流独立会话号，用于连接会话目录持久化。 */
        final String sessionId = UUID.randomUUID().toString();
        /** 建立该流的分发节点稳定标识。 */
        final String nodeId;
        /** 建流时使用的客户端凭证摘要，用于凭证轮换时精确匹配并断开对应连接。 */
        final String credentialDigest;
        /** 向客户端推送目标的输出端。 */
        final StreamObserver<Wire.Target> out;
        /** 串行化所有下行 gRPC 写入，避免分发线程与取消/关闭回调并发写同一个流。 */
        private final Object sendLock = new Object();
        /** 当前报告声明的订阅集，仅在 synchronized(this) 中更新，用于过滤失效的变更通知。 */
        private final Set<String> subscribed = new LinkedHashSet<>();
        /** 每个集在本连接上最后成功发出的目标，仅用于去重；生效进度由客户端另行上报。 */
        private final Map<String, Wire.Target> sent = new HashMap<>();
        /** 等待下发的强制重推令牌，按配置集保存；普通计划变更不携带该令牌。 */
        private final Map<String, String> notifyRetryTokens = new HashMap<>();
        /** 上报状态对账时记录的目标重发/自动重推时间，按配置集限流避免重复触发。 */
        private final Map<String, Long> lastTargetReconcileNanos = new HashMap<>();
        private final Map<String, Long> lastNotifyRetryNanos = new HashMap<>();
        /** 已收到变更但尚未成功发送目标的配置集，使用插入顺序保证每批轮转公平。 */
        private final LinkedHashSet<String> pending = new LinkedHashSet<>();
        /** 是否已有分发任务排队或正在执行，保证同一连接同一时刻只有一个刷新任务。 */
        private final AtomicBoolean scheduled = new AtomicBoolean();
        /** 任务执行期间是否又收到新的失效/变更标记，确保发送完当前批后继续刷新最新计划。 */
        private final AtomicBoolean wakeAgain = new AtomicBoolean();
        /** 保护待落库报告、重试调度状态和连续失败次数，避免上行回调与持久化线程交错。 */
        private final Object reportLock = new Object();
        /** 最近一份尚未异步落库的实例报告；连续心跳只保留最新一份，降低数据库写入压力。 */
        private Wire.ClientReport pendingReport;
        /** 最近一份仅状态完全未变化、等待节点周期批量刷新的稳态心跳。 */
        private Wire.ClientReport aggregatedReport;
        /** 最近一次成功落库的报告，用于判断后续报告是否仍属稳态心跳。 */
        private Wire.ClientReport persistedReport;
        /** 最近一次收到的报告状态签名（忽略序号），用于区分稳态心跳与业务状态变化。 */
        private ReportSignature latestState;
        /** 最近一次收到的报告序号，用于忽略重复或乱序返回的旧报告。 */
        private long latestSequence = -1L;
        /** 最近一次收到的启动标识；序号只在同一 boot 内单调递增。 */
        private String latestBoot;
        /** 当前正在批量刷新中的最高稳态心跳序号，避免同一心跳被重复提交。 */
        private long aggregatedFlushSequence;
        /** 是否已有落库任务、排队任务或重试定时器，保证同一连接最多保留一个调度。 */
        private boolean reportScheduled;
        /** 连续落库或调度失败次数，仅用于计算有界指数退避，成功落库后归零。 */
        private int reportFailures;
        /** 流是否已结束，结束后拒绝新的订阅注册和目标发送。 */
        private volatile boolean closed;
        /** 最近一次通过校验的上行报告时间，用于应用层空闲连接清理；建流时开始计时。 */
        private volatile long lastActivityNanos = System.nanoTime();
        /** 最近通过检查的订阅报告，用于确定需扫描哪些集。 */
        Wire.ClientReport last;
        /** 最近一次合法报告携带的客户端启动标识，供会话关闭时补齐关联信息。 */
        volatile String sessionBoot = "";

        /** 保存本次建流身份，新连接从空的发送记录开始。 */
        Watch(String scope, String instance, String clientIp, String credentialDigest, String nodeId,
              StreamObserver<Wire.Target> out) {
            this.clientIp = clientIp;
            this.scope = scope;
            this.instance = instance;
            this.credentialDigest = credentialDigest;
            this.nodeId = nodeId;
            this.out = out;
        }

        /** 校验并持久化实例报告，只对新增或移除的订阅更新索引，再异步刷新待发送目标。 */
        @Override
        public void onNext(Wire.ClientReport report) {
            try {
                validateReport(report);
            } catch (RuntimeException e) {
                metrics.reportRejected();
                if (removeWatch(this, "INVALID_REPORT")) closeWithError(Status.INVALID_ARGUMENT);
                return;
            }
            lastActivityNanos = System.nanoTime();
            List<String> added = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            synchronized (this) {
                if (closed) return;
                // 先记录最近报告再提交持久化，确保并发关闭时捕获的下线序号不会落后于已经落库的报告。
                last = report;
                sessionBoot = report.getBoot();
                Set<String> next = new LinkedHashSet<>();
                for (Wire.Subscription sub : report.getSubscriptionsList()) next.add(sub.getDataSetId());
                for (String old : subscribed) if (!next.contains(old)) removed.add(old);
                for (String now : next) if (!subscribed.contains(now)) added.add(now);
                int beforePending = pending.size();
                subscribed.clear();
                subscribed.addAll(next);
                pending.retainAll(next);
                sent.keySet().retainAll(next);
                notifyRetryTokens.keySet().retainAll(next);
                lastTargetReconcileNanos.keySet().retainAll(next);
                lastNotifyRetryNanos.keySet().retainAll(next);
                // 订阅索引与 subscribed 集合在同一临界区内更新，避免关闭回调与新增订阅交错导致残留索引。
                for (String dataSetId : removed) unregister(this, dataSetId);
                for (String dataSetId : added) register(this, dataSetId);
                pending.addAll(added);
                // 订阅集合变化可能同时移除和新增 pending 项，这里统一按前后净差量维护全局指标。
                pendingChanged(beforePending);
                if (!added.isEmpty()) wakeAgain.set(true);
            }
            // 格式校验通过后进入异步持久化槽，gRPC 上行回调线程不再等待数据库事务提交。
            offerReport(report);
            if (!added.isEmpty()) metrics.subscriptionsAdded(added.size());
            if (!removed.isEmpty()) metrics.subscriptionsRemoved(removed.size());
            reconcileReport(report);
            if (!added.isEmpty() || hasPending()) requestOrQueue();
        }

        /** 校验实例报告的实例标识、启动号、订阅数量和错误字段长度，非法报告直接拒绝并关闭连接。 */
        private void validateReport(Wire.ClientReport report) {
            if (report == null || !instance.equals(report.getInstance()) || report.getSubscriptionsCount() > 256) {
                throw new IllegalArgumentException();
            }
            RequestValidation.name(report.getBoot());
            for (Wire.Subscription sub : report.getSubscriptionsList()) {
                RequestValidation.name(sub.getDataSetId());
                RequestValidation.check(sub.getNotifyError().length() <= 256 && sub.getLoadState().length() <= 24,
                        "notification report field too long");
                RequestValidation.check(sub.getError().length() <= 256, "error too long");
            }
        }

        /**
         * 把报告放入每连接唯一的待持久化槽，并确保同一时刻最多只有一个异步落库任务。
         *
         * <p>上一次报告尚未落库时，新报告直接覆盖旧报告并累加合并计数，避免慢数据库导致任务无限堆积；
         * 实例状态始终以最新序号和最新生效版本为准，被合并的旧报告无需再写库。</p>
         */
        private void offerReport(Wire.ClientReport report) {
            ReportSignature state = ReportSignature.of(report);
            boolean submit = false;
            synchronized (reportLock) {
                if (closed || stopped.get()) return;
                boolean sameBoot = latestBoot == null || latestBoot.equals(report.getBoot());
                // 同一连接内序号只增不减；重复或乱序的旧报告直接忽略，避免覆盖最新状态或重复安排刷新。
                if (sameBoot && report.getSequence() <= latestSequence) {
                    metrics.reportDuplicate();
                    return;
                }
                boolean steady = sameBoot && latestState != null && latestState.equals(state);
                latestBoot = report.getBoot();
                latestState = state;
                latestSequence = report.getSequence();
                if (steady) {
                    // 业务状态与上一份报告完全一致时只保存在内存，由节点周期批量刷新 seen 与 seq。
                    aggregatedReport = report;
                    metrics.heartbeatAggregated();
                    return;
                }
                if (pendingReport != null) metrics.reportCoalesced();
                pendingReport = report;
                // 状态变化优先级高于尚未刷新的稳态心跳，旧心跳不再需要单独写库。
                aggregatedReport = null;
                if (!reportScheduled) {
                    reportScheduled = true;
                    submit = true;
                }
            }
            if (submit) submitReportTask();
        }

        /** 把报告持久化任务提交到有界线程池；队列满时保留最新报告并走同一套退避重试。 */
        private void submitReportTask() {
            ThreadPoolExecutor pool = reportExecutor;
            synchronized (reportLock) {
                if (stopped.get() || closed || pendingReport == null || pool == null) {
                    pendingReport = null;
                    reportScheduled = false;
                    return;
                }
            }
            try {
                pool.execute(this::drainReports);
            } catch (RejectedExecutionException e) {
                metrics.reportQueueRejected();
                scheduleReportRetry();
            }
        }

        /** 在退避定时器触发后重新尝试提交落库任务，单个连接仍只保留一个调度。 */
        private void submitRetriedReport() {
            if (stopped.get() || closed) {
                clearReportState();
                return;
            }
            submitReportTask();
        }

        /** 计算有界指数退避并在半程到满程之间随机抖动，避免大量连接在数据库恢复瞬间同时重试。 */
        private long nextReportRetryDelayLocked() {
            long base = Math.max(10L, reportRetryBaseMillis);
            long cap = Math.max(base, reportRetryMaxMillis);
            long delay = base;
            int doublings = Math.min(Math.max(0, reportFailures - 1), 16);
            for (int i = 0; i < doublings && delay < cap; i++) {
                delay = delay > cap / 2 ? cap : delay * 2;
            }
            long half = Math.max(1L, delay / 2);
            return half + ThreadLocalRandom.current().nextLong(delay - half + 1);
        }

        /** 保持 reportScheduled 为 true 并安排一次延迟重试，确保关闭或停机后不再发起数据库写入。 */
        private void scheduleReportRetry() {
            long delay;
            synchronized (reportLock) {
                if (stopped.get() || closed || pendingReport == null) {
                    pendingReport = null;
                    reportScheduled = false;
                    return;
                }
                reportFailures++;
                delay = nextReportRetryDelayLocked();
            }
            try {
                reportRetryScheduler.schedule(this::submitRetriedReport, delay, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                metrics.reportQueueRejected();
                clearReportState();
            }
        }

        /**
         * 异步持久化最新一份实例报告。
         *
         * <p>写入失败不关闭长连接，也不回滚已经更新的本地订阅索引。尚未有更新报告时把本次失败报告放回槽位，
         * 按有界指数退避自动重试；若写入期间已有更新报告到达，则直接用更新报告覆盖，保证最终状态仍是最新语义。</p>
         */
        private void drainReports() {
            Wire.ClientReport report;
            synchronized (reportLock) {
                if (stopped.get() || closed) {
                    pendingReport = null;
                    reportScheduled = false;
                    return;
                }
                report = pendingReport;
                pendingReport = null;
                if (report == null) {
                    reportScheduled = false;
                    return;
                }
            }
            boolean failed = false;
            try {
                instances.report(scope, clientIp, report);
                touchWatchSession(report);
                synchronized (reportLock) {
                    reportFailures = 0;
                    recordPersistedLocked(report);
                }
            } catch (RuntimeException e) {
                failed = true;
                metrics.reportPersistFailed();
                LOG.warn("failed to persist instance report for {}/{}", scope, instance, e);
            }
            if (!failed && !stopped.get() && closed) {
                // 关闭任务可能先于在途报告落库执行，这里在报告提交后再补一次条件下线，
                // 避免旧报告在连接关闭后把会话重新写回在线状态。
                scheduleDisconnect(scope, instance, clientIp, report);
            }
            boolean submitNext = false;
            boolean retry = false;
            synchronized (reportLock) {
                if (stopped.get() || closed) {
                    pendingReport = null;
                    reportScheduled = false;
                    return;
                }
                if (failed) {
                    // 写入期间若有新报告到达，保留新报告；否则恢复本次失败报告，避免必须等到下一次心跳才能补救。
                    if (pendingReport == null) pendingReport = report;
                    retry = true;
                } else if (pendingReport != null) {
                    // 写入期间到达的更新报告保留在当前槽位，继续复用唯一调度立即落库。
                    submitNext = true;
                } else {
                    reportScheduled = false;
                }
            }
            if (submitNext) submitReportTask();
            else if (retry) scheduleReportRetry();
        }

        /** 刷新单条 Watch 会话最近上报时间；失败只记录指标，不触发实例报告重试。 */
        private void touchWatchSession(Wire.ClientReport report) {
            try {
                watchSessions.report(sessionId, scope, instance, clientIp, nodeId, report.getBoot());
            } catch (RuntimeException e) {
                metrics.watchSessionReportFailed();
                LOG.warn("failed to refresh watch session {} for {}/{}", sessionId, scope, instance, e);
            }
        }

        /** 连接关闭或停机时丢弃待落库与待重试报告，阻止已经排队的回调继续写数据库。 */
        private void clearReportState() {
            synchronized (reportLock) {
                pendingReport = null;
                aggregatedReport = null;
                persistedReport = null;
                latestState = null;
                latestSequence = -1L;
                latestBoot = null;
                aggregatedFlushSequence = 0L;
                reportScheduled = false;
                reportFailures = 0;
            }
        }

        /** 记录最新成功落库的报告，并用序号清理已被覆盖的旧稳态心跳。 */
        private void recordPersistedLocked(Wire.ClientReport report) {
            if (persistedReport == null || report.getSequence() > persistedReport.getSequence()) {
                persistedReport = report;
            }
            if (aggregatedReport != null && aggregatedReport.getSequence() <= report.getSequence()) {
                aggregatedReport = null;
            }
        }

        /**
         * 选择一份可批量刷新的稳态心跳并标记为在途。
         *
         * <p>只有已经落库过基线、当前心跳序号前进且业务状态相对已落库报告完全一致的报告才可批量刷新；
         * 首次报告、新 boot、订阅变化和任意状态字段变化仍走即时持久化链路。</p>
         */
        Wire.ClientReport trySelectHeartbeatFlush() {
            synchronized (reportLock) {
                if (closed || stopped.get() || persistedReport == null || aggregatedReport == null) return null;
                long sequence = aggregatedReport.getSequence();
                if (sequence <= persistedReport.getSequence() || sequence <= aggregatedFlushSequence) return null;
                if (!ReportSignature.of(aggregatedReport).equals(ReportSignature.of(persistedReport))) return null;
                aggregatedFlushSequence = sequence;
                return aggregatedReport;
            }
        }

        /** 批量心跳落库成功：更新已落库基线；若 Watch 在途期间已关闭则补一次快速下线防止重新写成在线。 */
        void heartbeatFlushSucceeded(Wire.ClientReport report) {
            boolean closedAfterWrite;
            synchronized (reportLock) {
                closedAfterWrite = closed;
                if (!closed) recordPersistedLocked(report);
            }
            if (closedAfterWrite && !stopped.get()) {
                scheduleDisconnect(scope, instance, clientIp, report);
            }
        }

        /** 批量心跳落库失败：释放在途标记，保留最新内存心跳等待下一周期重试。 */
        void heartbeatFlushFailed(Wire.ClientReport report) {
            synchronized (reportLock) {
                if (aggregatedFlushSequence == report.getSequence()) aggregatedFlushSequence = 0L;
            }
        }

        /** 标记单个配置集需要重新计算目标；即使已在 pending 中也设置唤醒标记，防止旧计划发送期间丢失失效。 */
        void markPending(String dataSetId) {
            synchronized (this) {
                if (closed || !subscribed.contains(dataSetId)) return;
                int beforePending = pending.size();
                pending.add(dataSetId);
                pendingChanged(beforePending);
                wakeAgain.set(true);
            }
            // 变更标记来自轮询或核对线程，经过抖动后再进入分发线程池，避免海量连接同时唤醒。
            requestOrQueue(true);
        }

        /** 判断该连接是否匹配重推请求的目标会话；实例与 boot 必须一致，IP 只作辅助校验。 */
        boolean matchesNotifyRetry(NotifyRetryRow row) {
            synchronized (this) {
                if (closed || !scope.equals(row.scope) || !instance.equals(row.instance)
                        || !subscribed.contains(row.dataSetId)) return false;
                if (!row.boot.equals(sessionBoot)) return false;
                return row.clientIp == null || row.clientIp.isEmpty() || clientIp == null || clientIp.isEmpty()
                        || row.clientIp.equals(clientIp);
            }
        }

        /** 标记该配置集需要下发带重推令牌的目标；令牌不改变配置身份，只触发客户端本地重试失败回调。 */
        void markNotifyRetry(String dataSetId, String token) {
            synchronized (this) {
                if (closed || !subscribed.contains(dataSetId)) return;
                notifyRetryTokens.put(dataSetId, token);
                int beforePending = pending.size();
                pending.add(dataSetId);
                pendingChanged(beforePending);
                wakeAgain.set(true);
            }
            requestOrQueue(true);
        }

        /**
         * 利用客户端状态报告做轻量对账：目标落后或拉取/应用失败时强制重发当前目标；
         * 通知失败时按冷却下发新的重推令牌，触发客户端本地重试失败回调。
         *
         * <p>只读取连接内存中的已发送目标与上报状态，不访问数据库；每个配置集分别按
         * reconcile-on-report-ms 和 notify-retry-cooldown-ms 限流，避免重复报告造成推送风暴。</p>
         */
        private void reconcileReport(Wire.ClientReport report) {
            if (report == null || report.getSubscriptionsList().isEmpty()) return;
            List<String> forceResend = new ArrayList<>();
            Map<String, String> retryTokens = new HashMap<>();
            synchronized (this) {
                if (closed || stopped.get()) return;
                long now = System.nanoTime();
                long targetCooldown = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, reconcileOnReportMillis));
                long notifyCooldown = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, notifyRetryCooldownMillis));
                for (Wire.Subscription sub : report.getSubscriptionsList()) {
                    String dataSetId = sub.getDataSetId();
                    if (!subscribed.contains(dataSetId)) continue;
                    Wire.Target previous = sent.get(dataSetId);
                    // 尚未下发过目标时由首次订阅流程负责发送，无需按报告重复触发。
                    boolean behind = false;
                    if (previous != null) {
                        if (sub.getGeneration() != previous.getGeneration()
                                || sub.getRevision() != previous.getRevision()) {
                            behind = true;
                        } else if (previous.getRevoked()) {
                            behind = !"REVOKED".equals(sub.getLoadState());
                        } else {
                            behind = sub.getApplied() != previous.getVersion()
                                    || "FAILED".equals(sub.getLoadState())
                                    || !sub.getError().isEmpty();
                        }
                    }
                    if (behind && !pending.contains(dataSetId)
                            && cooldownElapsed(lastTargetReconcileNanos, dataSetId, now, targetCooldown)) {
                        lastTargetReconcileNanos.put(dataSetId, now);
                        forceResend.add(dataSetId);
                    }
                    boolean notifyFailed = !sub.getNotifyError().isEmpty() || sub.getNotifyFailedVersion() > 0;
                    if (notifyFailed) {
                        // 首次发现失败只记录起点，等待冷却后再由服务端兜底重推，避免与客户端本地快退避重复。
                        Long last = lastNotifyRetryNanos.get(dataSetId);
                        if (last == null) lastNotifyRetryNanos.put(dataSetId, now);
                        if (notifyCooldown == 0L || (last != null && now - last >= notifyCooldown)) {
                            lastNotifyRetryNanos.put(dataSetId, now);
                            retryTokens.put(dataSetId, UUID.randomUUID().toString());
                        }
                    }
                }
            }
            for (String dataSetId : forceResend) reconcileResend(dataSetId);
            for (Map.Entry<String, String> entry : retryTokens.entrySet())
                markNotifyRetry(entry.getKey(), entry.getValue());
        }

        /** 判断某个配置集最近一次对账动作是否已超过冷却时间。 */
        private boolean cooldownElapsed(Map<String, Long> last, String dataSetId, long now, long cooldown) {
            Long previous = last.get(dataSetId);
            return previous == null || now - previous >= cooldown;
        }

        /** 状态报告显示客户端未追上目标时清除发送去重并重新排队，让当前目标再次下发。 */
        void reconcileResend(String dataSetId) {
            synchronized (this) {
                if (closed || !subscribed.contains(dataSetId)) return;
                sent.remove(dataSetId);
                int beforePending = pending.size();
                pending.add(dataSetId);
                pendingChanged(beforePending);
                wakeAgain.set(true);
            }
            requestOrQueue(true);
        }

        /** 标记当前全部订阅需要重新计算目标，用于全量核对和站点级变更。 */
        void markAllPending() {
            synchronized (this) {
                if (closed || last == null || subscribed.isEmpty()) return;
                int beforePending = pending.size();
                pending.addAll(subscribed);
                pendingChanged(beforePending);
                wakeAgain.set(true);
            }
            requestOrQueue(true);
        }

        /** 判断当前连接是否仍有待刷新配置集。 */
        boolean hasPending() {
            synchronized (this) {
                return !closed && !pending.isEmpty();
            }
        }

        /**
         * 在持有连接状态锁时按前后差量更新待刷新指标。
         *
         * <p>pending 从 0 变为非 0 时表示连接首次进入待刷新状态，反向变化表示连接已清空待刷新任务；
         * 同时累加配置集总数变化，避免轮询线程每秒全量遍历所有连接计算仪表。</p>
         */
        private void pendingChanged(int beforePending) {
            int afterPending = pending.size();
            if (beforePending == 0 && afterPending > 0) {
                metrics.pendingWatchStarted();
            } else if (beforePending > 0 && afterPending == 0) {
                metrics.pendingWatchEnded();
            }
            metrics.pendingDataSetDelta(afterPending - beforePending);
        }

        /**
         * 请求异步分发一次。
         *
         * <p>每条连接最多只有一个排队或执行中的任务；返回结果明确区分已提交、已在执行、
         * 线程池拒绝和服务已停止，调用方据此决定是否进入背压重试队列。启用抖动时只需把连接放入
         * 随机抖动桶，由调度线程按固定节拍批量提交，避免海量连接各自创建延迟任务。</p>
         *
         * @param jittered 是否在提交分发线程池前增加随机抖动；仅变更驱动路径使用
         */
        private DispatchResult requestDispatch(boolean jittered) {
            if (stopped.get()) return DispatchResult.STOPPED;
            if (!scheduled.compareAndSet(false, true)) return DispatchResult.ALREADY_SCHEDULED;
            if (jittered && notifyJitterEnabled) {
                int bucketIndex = ThreadLocalRandom.current().nextInt(notifyBuckets.size());
                notifyBuckets.get(bucketIndex).offer(this);
                // 指标记录桶对应节拍的估算等待时间，用于观察抖动窗口是否生效。
                metrics.notificationJittered(Math.max(1L, (bucketIndex + 1L) * notifyBucketTickMillis));
                return DispatchResult.SUBMITTED;
            }
            return submitDispatch();
        }

        /** 桶节拍到期后把已占用 scheduled 槽位的连接提交到真实分发线程池。 */
        private void submitJitteredDispatch() {
            if (stopped.get()) {
                scheduled.set(false);
                return;
            }
            DispatchResult result = submitDispatch();
            if (result == DispatchResult.REJECTED) enqueueRetry(this);
        }

        /** 真正向分发线程池提交一次分发任务；拒绝时释放 scheduled 供重试队列再次提交。 */
        private DispatchResult submitDispatch() {
            ThreadPoolExecutor pool = dispatch;
            if (pool == null) {
                scheduled.set(false);
                return DispatchResult.REJECTED;
            }
            try {
                pool.execute(this::dispatchOnce);
                return DispatchResult.SUBMITTED;
            } catch (RejectedExecutionException e) {
                scheduled.set(false);
                metrics.dispatchRejected();
                return DispatchResult.REJECTED;
            }
        }

        /** 提交异步分发；线程池已满时进入外层重试队列，由轮询线程限量重试形成背压。 */
        private void requestOrQueue() {
            requestOrQueue(false);
        }

        /** 按是否启用通知抖动提交异步分发；被线程池拒绝时进入外层重试队列。 */
        private void requestOrQueue(boolean jittered) {
            DispatchResult result = requestDispatch(jittered);
            if (result == DispatchResult.REJECTED) {
                enqueueRetry(this);
            }
        }

        /**
         * 执行一批目标刷新。
         *
         * <p>每批最多处理 flush-batch-size 个配置集，剩余的继续留在 pending 并在任务结束后重新排队，
         * 避免一个订阅很多配置集的连接长期占用分发线程。</p>
         */
        private void dispatchOnce() {
            boolean deferToPoll = false;
            List<String> batch = null;
            int nextIndex = 0;
            try {
                // 先清空本轮唤醒信号；执行期间的新变更会再次置位，触发下一批刷新。
                wakeAgain.set(false);
                batch = takeBatch();
                if (batch == null) {
                    // 下行流当前不可写：保留 pending，不立即重排，避免形成忙循环，等待下一轮轮询。
                    metrics.targetSendDeferred();
                    deferToPoll = true;
                    return;
                }
                if (batch.isEmpty()) return;
                for (int i = 0; i < batch.size(); i++) {
                    String dataSetId = batch.get(i);
                    Wire.Target target;
                    String retryToken;
                    try {
                        // 计划缓存按配置集共享，同一连接仅做内存目标计算，不再逐连接查询数据库。
                        TargetPlan plan = plans.get(scope, dataSetId);
                        target = plan == null ? null : plan.target(instance, clientIp);
                        synchronized (this) { retryToken = notifyRetryTokens.get(dataSetId); }
                        if (target != null && retryToken != null && !retryToken.isEmpty())
                            target = target.toBuilder().setNotifyToken(retryToken).build();
                    } catch (RuntimeException e) {
                        LOG.warn("target plan query failed for {}/{}", scope, dataSetId, e);
                        deferToPoll = true;
                        return;
                    }
                    SendOutcome outcome = sendTarget(dataSetId, target);
                    if (outcome == SendOutcome.CONTINUE && retryToken != null) {
                        synchronized (this) {
                            if (retryToken.equals(notifyRetryTokens.get(dataSetId))) notifyRetryTokens.remove(dataSetId);
                        }
                    }
                    if (outcome == SendOutcome.DEFER) {
                        // 当前配置集在 takeBatch 中已被移出 pending，需要连同后续项一起放回队尾重试。
                        nextIndex = i;
                        deferToPoll = true;
                        return;
                    }
                    nextIndex = i + 1;
                    if (outcome == SendOutcome.STOP) return;
                }
            } catch (RuntimeException e) {
                LOG.warn("subscription target refresh failed", e);
                deferToPoll = true;
            } finally {
                try {
                    if (deferToPoll && batch != null && nextIndex < batch.size()) {
                        // 数据库异常或下行流变满时，把未处理项放回队尾，等待下一轮重新尝试。
                        requeueBatchTail(batch, nextIndex);
                    }
                } finally {
                    scheduled.set(false);
                    boolean reschedule = false;
                    boolean queueRetry = false;
                    boolean changedDuringDispatch = false;
                    synchronized (this) {
                        if (!closed && !stopped.get()) {
                            queueRetry = deferToPoll;
                            changedDuringDispatch = wakeAgain.get();
                            reschedule = !deferToPoll && (!pending.isEmpty() || changedDuringDispatch);
                        }
                    }
                    if (queueRetry) {
                        // 下行流暂不可写或计划查询异常时统一进入重试队列，避免在分发线程内自旋重试。
                        enqueueRetry(this);
                    } else if (reschedule) {
                        // 执行期间又收到变更时需要再次抖动；仅因批量上限留下尾项时立即续跑下一批。
                        requestOrQueue(changedDuringDispatch);
                    }
                }
            }
        }

        /**
         * 从 pending 中取出一批待刷新配置集。
         *
         * @return 空集合表示当前没有任务；null 表示下行流不可写；非空集合为已从 pending 移出的待处理批
         */
        private List<String> takeBatch() {
            synchronized (this) {
                if (closed || last == null || pending.isEmpty()) return Collections.emptyList();
            }
            // isReady 不放在状态锁内调用，避免底层流状态检查影响订阅报告处理。
            if (!((ServerCallStreamObserver<?>) out).isReady()) return null;
            synchronized (this) {
                if (closed || last == null || pending.isEmpty()) return Collections.emptyList();
                int beforePending = pending.size();
                int limit = Math.max(1, flushBatchSize);
                List<String> batch = new ArrayList<>(Math.min(limit, pending.size()));
                Iterator<String> iterator = pending.iterator();
                while (iterator.hasNext() && batch.size() < limit) {
                    batch.add(iterator.next());
                    iterator.remove();
                }
                pendingChanged(beforePending);
                return batch;
            }
        }

        /**
         * 向客户端发送单个目标。
         *
         * <p>同一连接在同一时刻只有一个分发任务，但取消回调和上游关闭仍可能并发发生，
         * 因此所有下行写入通过 sendLock 串行化；发送前重新检查连接状态、订阅关系、去重信息和流可写状态。
         * 去重只比较真正影响投递的身份字段，忽略仅由暂停、恢复等控制面操作产生的 revision 变化。</p>
         */
        private SendOutcome sendTarget(String dataSetId, Wire.Target target) {
            synchronized (sendLock) {
                if (stopped.get()) return SendOutcome.STOP;
                synchronized (this) {
                    if (closed) return SendOutcome.STOP;
                    if (!subscribed.contains(dataSetId)) return SendOutcome.SKIP;
                    Wire.Target previous = sent.get(dataSetId);
                    if (target == null) return SendOutcome.SKIP;
                    if (Targets.sameDelivery(previous, target)) {
                        String nextToken = target.getNotifyToken();
                        // 普通目标（无令牌）不因历史令牌差异重复下发；新令牌才需要发送以触发客户端补偿。
                        if (nextToken.isEmpty() || nextToken.equals(previous.getNotifyToken())) return SendOutcome.SKIP;
                    }
                }
                ServerCallStreamObserver<?> downstream = (ServerCallStreamObserver<?>) out;
                if (!downstream.isReady()) {
                    metrics.targetSendDeferred();
                    return SendOutcome.DEFER;
                }
                try {
                    out.onNext(target);
                } catch (RuntimeException e) {
                    metrics.targetSendFailed();
                    LOG.warn("failed to send target for {}/{}", scope, dataSetId, e);
                    if (removeWatch(this, "SEND_FAILED")) closeWithError(Status.CANCELLED);
                    return SendOutcome.STOP;
                }
                synchronized (this) {
                    if (!closed && subscribed.contains(dataSetId)) sent.put(dataSetId, target);
                }
                metrics.targetSent();
                return SendOutcome.CONTINUE;
            }
        }

        /** 把本批未处理项放回 pending 队尾，仅保留目前仍在订阅中的配置集。 */
        private void requeueBatchTail(List<String> batch, int fromIndex) {
            synchronized (this) {
                if (closed) return;
                int beforePending = pending.size();
                for (int i = fromIndex; i < batch.size(); i++) {
                    String dataSetId = batch.get(i);
                    if (subscribed.contains(dataSetId)) pending.add(dataSetId);
                }
                pendingChanged(beforePending);
            }
        }

        /** 在下行发送锁内关闭流，避免与正常目标通知并发写入。 */
        private void closeWithError(Status status) {
            synchronized (sendLock) {
                try {
                    out.onError(status.asRuntimeException());
                } catch (RuntimeException ignored) {
                    // 对端已断开时关闭调用可能失败，此处只保证本机状态已经清理。
                }
            }
        }

        /** 在下行发送锁内正常结束流。 */
        private void completeDownstream() {
            synchronized (sendLock) {
                try {
                    out.onCompleted();
                } catch (RuntimeException ignored) {
                    // 对端已断开时结束调用可能失败，本机订阅已提前移除。
                }
            }
        }

        /** 流异常时取消本机跟踪。 */
        @Override
        public void onError(Throwable t) {
            removeWatch(this, "CLIENT_ERROR");
        }

        /** 上行结束时移除订阅并结束下行流。 */
        @Override
        public void onCompleted() {
            if (removeWatch(this, "COMPLETED")) completeDownstream();
        }
    }
}
