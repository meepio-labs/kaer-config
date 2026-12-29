package meepio.kaer.client;

import meepio.kaer.core.listener.ConfigChangeListener;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import io.grpc.*;
import io.grpc.stub.*;
import meepio.kaer.protocol.*;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * 配置中心原生客户端。
 *
 * <p>一个客户端通过一条双向 Watch 流订阅多个配置集。Watch 回调、目标判定和快照安装统一
 * 由单线程事件循环串行处理；网络快照拉取在独立的有界线程池中并发执行，完成后再回到事件
 * 循环校验并切换快照；本地缓存写入由独立执行器异步完成，启动降级的缓存读取也在专用线程
 * 执行，解析与安装仍回到事件循环。因此单个慢拉取或慢磁盘不会阻塞其他配置集，同时同一配置集
 * 和连接代次内的状态变更仍保持顺序。</p>
 */
public final class KaerClient implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(KaerClient.class.getName());
    /** 与分发服务端保持一致的单客户端订阅上限，在本地提前拦截避免连接被反复拒绝。 */
    public static final int MAX_SUBSCRIPTIONS = 256;
    /** 快照拉取并发上限；网络等待期间不占用 Watch 事件线程，固定线程数避免订阅规模扩大时线程膨胀。 */
    private static final int FETCH_WORKERS = Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors()));
    /** 单次快照拉取的最长等待时间，超时只影响当前配置集并进入有界退避重试。 */
    private static final long FETCH_DEADLINE_SECONDS = 3L;
    /** 可重试拉取失败的基础退避时间，连续失败时指数增长并封顶。 */
    private static final long FETCH_RETRY_BASE_MILLIS = 500L;
    private static final long FETCH_RETRY_MAX_MILLIS = 10000L;
    /** 串行处理目标判定、拉取结果校验和快照安装；网络拉取、缓存落盘、业务通知与心跳分别使用独立线程资源。 */
    private final ScheduledExecutorService loop = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r,"kaer-watch"); t.setDaemon(true); return t;
    });
    /** 启动超时的本地缓存读取线程；只执行磁盘读取，解析和快照安装仍回到 Watch 事件循环保持顺序。 */
    private final ExecutorService cacheReads = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "kaer-cache-recovery"); t.setDaemon(true); return t;
    });
    /** 独立快照拉取线程池，只执行 GetSnapshot 网络调用，不直接读写订阅状态。 */
    private final ExecutorService fetches = Executors.newFixedThreadPool(FETCH_WORKERS, new ThreadFactory() {
        private final AtomicInteger threadNumber = new AtomicInteger();
        @Override public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "kaer-fetch-" + threadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    });
    private final ChangeDispatcher notifications = new ChangeDispatcher(this::notifyListeners);
    private final ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "kaer-heartbeat");
        thread.setDaemon(true);
        return thread;
    });
    /** 单次安装完成后的不可变报告。心跳在客户端锁内读取它并为当前连接分配发送序号。 */
    private Wire.ClientReport lastReport;
    private boolean sendQueued;
    private String connectionState = "STARTING";
    private final ConcurrentMap<String, Progress> progress = new ConcurrentHashMap<>();
    /** 每个配置集最近处理过的服务端重推令牌，用于忽略重复下发的同一令牌。 */
    private final Map<String, String> lastNotifyTokens = new HashMap<>();
    /** 通知失败后的本地自动补偿策略；默认开启，指数退避并限制尝试次数。 */
    private volatile boolean notifyRetryEnabled = true;
    private volatile long notifyRetryBaseMillis = 2000L;
    private volatile long notifyRetryMaxMillis = 60000L;
    private volatile int notifyRetryMaxAttempts = 5;
    /** 快退避预算耗尽后的慢速周期重试配置；默认开启并持续到回调成功或客户端关闭。 */
    private volatile boolean notifyRetrySlowEnabled = true;
    private volatile long notifyRetrySlowMillis = 60000L;

    /** 核心锁保护标量状态；batch 的失败调用只在单集串行队列上读写。 */
    private static final class Progress {
        final NotificationBatch batch = new NotificationBatch();
        ConfigHealth.LoadState load = ConfigHealth.LoadState.WAITING;
        long loads, failures, timeouts, notificationFailures, notified, failedVersion;
        /** 是否已安装普通快照或撤销状态；版本 0 无法单独区分未安装与撤销。 */
        boolean installed;
        /** 版本 0 的撤销通知是否已经成功完成。 */
        boolean notifiedRevoked;
        Map<String,String> lastDelivered;
        /** 最近一次交给业务通知的快照版本；重试成功时据此推进 notified，避免超前或写回旧版本。 */
        long lastDeliveredVersion;
        /** 已安排的自动补偿次数与尚未触发的任务。 */
        int notifyRetryAttempts;
        transient ScheduledFuture<?> notifyRetryTask;
        int pendingBaselines;
        String notifyError = "";
    }

    synchronized ConfigHealth health(String id) {
        Progress p = progress.get(id);
        Wire.Target target = active.get(id);
        boolean revoked = target != null && target.getRevoked();
        return new ConfigHealth(p.load, requiredDataSetIds.contains(id), p.installed, revoked, p.notifiedRevoked,
                connectionState, errors.getOrDefault(id, ""), installedVersion(id), p.notified, p.failedVersion,
                p.notifyError, p.loads, p.failures, p.timeouts, p.notificationFailures,
                notificationPending(id, p));
    }

    /** 在客户端锁内同时读取注册基线计数和最近已投递的快照。 */
    private boolean notificationPending(String id, Progress p) {
        return p.pendingBaselines > 0 || !Objects.equals(p.lastDelivered, values.get(id));
    }

    private long installedVersion(String id) {
        return active.getOrDefault(id, Wire.Target.getDefaultInstance()).getVersion();
    }

    /** 返回配置集当前是否处于服务端撤销状态。 */
    synchronized boolean isRevoked(String id) {
        Wire.Target target = active.get(id);
        return target != null && target.getRevoked();
    }

    /** 配置通知失败后的本地自动补偿；关闭后仍可通过 retryNotifications 或服务端重推触发一次重试。 */
    public synchronized KaerClient notifyRetryPolicy(boolean enabled, long baseDelayMillis, long maxDelayMillis, int maxAttempts) {
        if (baseDelayMillis < 1 || maxDelayMillis < baseDelayMillis || maxAttempts < 1)
            throw new IllegalArgumentException("invalid notify retry policy");
        this.notifyRetryEnabled = enabled;
        this.notifyRetryBaseMillis = baseDelayMillis;
        this.notifyRetryMaxMillis = maxDelayMillis;
        this.notifyRetryMaxAttempts = maxAttempts;
        if (!enabled) {
            for (Progress p : progress.values()) {
                cancelNotifyRetryLocked(p);
                p.notifyRetryAttempts = 0;
            }
        }
        return this;
    }

    /** 配置快退避耗尽后的慢速周期重试；关闭后达到最大快试次数即停止自动补偿。 */
    public synchronized KaerClient notifyRetrySlowPolicy(boolean enabled, long intervalMillis) {
        if (intervalMillis < 1) throw new IllegalArgumentException("invalid notify slow retry interval");
        this.notifyRetrySlowEnabled = enabled;
        this.notifyRetrySlowMillis = intervalMillis;
        if (!enabled) {
            for (Progress p : progress.values()) {
                cancelNotifyRetryLocked(p);
                p.notifyRetryAttempts = 0;
            }
        }
        return this;
    }

    /** 手动补偿一次当前配置集最近失败的接收者，并重置自动补偿计数。 */
    synchronized void retryNotifications(String id) {
        ensureOpen();
        requestNotifyRetry(id);
    }

    /** 在单集通知队列中重放失败接收者；重置计数并取消已排队的自动重试，避免重复执行。 */
    private void requestNotifyRetry(String id) {
        requestNotifyRetry(id, true);
    }

    /** 在单集通知队列中重放失败接收者；resetAttempts 为 true 时重置退避计数，服务端重推保留当前进度。 */
    private void requestNotifyRetry(String id, boolean resetAttempts) {
        synchronized (this) {
            if (closed) return;
            Progress p = progress.get(id);
            if (p == null) return;
            cancelNotifyRetryLocked(p);
            if (resetAttempts) p.notifyRetryAttempts = 0;
            notifications.register(id, () -> {
                if (closed) return;
                progress.get(id).batch.retry();
                long version = progress.get(id).lastDeliveredVersion;
                notificationFinished(id, version);
            });
        }
    }

    /** 取消某集尚未触发的自动补偿任务；调用方需持有客户端锁。 */
    private void cancelNotifyRetryLocked(Progress p) {
        if (p.notifyRetryTask != null) {
            p.notifyRetryTask.cancel(false);
            p.notifyRetryTask = null;
        }
    }

    private synchronized void notificationFinished(String id, long version) {
        Progress p = progress.get(id);
        NotificationBatch.Failure failure = p.batch.firstFailure();
        p.notificationFailures = p.batch.failures;
        p.notifyError = failure == null ? "" : failure.error;
        p.failedVersion = failure == null ? 0 : failure.version;
        if (failure == null) {
            p.notified = version;
            // 版本 0 只可能来自撤销状态；普通快照最小版本为 1。
            p.notifiedRevoked = version == 0 && isRevoked(id);
            cancelNotifyRetryLocked(p);
            p.notifyRetryAttempts = 0;
        } else {
            p.notifiedRevoked = false;
            if (notifyRetryEnabled) scheduleNotifyRetryLocked(id, p);
            else cancelNotifyRetryLocked(p);
        }
        report();
    }

    /** 在客户端锁内安排下一次本地补偿；同一配置集同时最多保留一个待触发任务。 */
    private void scheduleNotifyRetryLocked(String id, Progress p) {
        if (closed || p.notifyRetryTask != null) return;
        long wait;
        if (p.notifyRetryAttempts < notifyRetryMaxAttempts) {
            long attempt = ++p.notifyRetryAttempts;
            long delay = notifyRetryBaseMillis;
            int shifts = Math.min((int) (attempt - 1), 10);
            for (int i = 0; i < shifts && delay < notifyRetryMaxMillis; i++)
                delay = Math.min(notifyRetryMaxMillis, delay * 2);
            long jitter = ThreadLocalRandom.current().nextLong(Math.max(1L, delay / 4));
            wait = Math.min(notifyRetryMaxMillis, delay + jitter);
        } else if (notifyRetrySlowEnabled) {
            // 快退避次数耗尽后转入慢速周期重试，直到回调成功、新版本覆盖或客户端关闭。
            long jitter = ThreadLocalRandom.current().nextLong(Math.max(1L, notifyRetrySlowMillis / 10));
            wait = notifyRetrySlowMillis + jitter;
        } else {
            return;
        }
        try {
            p.notifyRetryTask = loop.schedule(() -> scheduleNotificationRetry(id), Math.max(1L, wait), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) { }
    }

    /** 定时任务到点后在通知队列中重试失败接收者；若期间已成功或客户端关闭则跳过。 */
    private void scheduleNotificationRetry(String id) {
        synchronized (this) {
            if (closed) return;
            Progress p = progress.get(id);
            if (p == null) return;
            p.notifyRetryTask = null;
            if (p.notifyError.isEmpty()) return;
            notifications.register(id, () -> {
                if (closed) return;
                progress.get(id).batch.retry();
                long version = progress.get(id).lastDeliveredVersion;
                notificationFinished(id, version);
            });
        }
    }

    /** 重连后立即安排仍有失败回调的配置集做一次本地补偿，避免服务端不再重发相同目标时长期停滞。 */
    private void retryFailedNotificationsAfterConnect() {
        List<String> ids = new ArrayList<>();
        synchronized (this) {
            if (closed || !notifyRetryEnabled) return;
            for (Map.Entry<String, Progress> entry : progress.entrySet()) {
                if (!entry.getValue().notifyError.isEmpty()) ids.add(entry.getKey());
            }
        }
        for (String id : ids) requestNotifyRetry(id);
    }

    private final EndpointRouter router;
    /** 显式登记的普通 Java 对象，与 Spring Bean 的自动发现互相独立。 */
    private final ObjectBindings objectBindings = new ObjectBindings();
    /** instance 标识部署实例，token 用于鉴权，boot 在创建客户端时生成，以区分同名实例的多次启动。 */
    private final String instance,token,boot=UUID.randomUUID().toString();
    /** 决定通道使用 TLS 还是明文传输。 */
    private final boolean tls;
    /** 缓存目录按 token 与 instance 的组合摘要隔离，目录下每个配置集有独立的快照文件。 */
    private final SnapshotCache cache;
    /** 缓存写入与事件循环解耦；按配置集合并最新目标，旧快照不能覆盖新快照或更高的撤销墓碑。 */
    private final SnapshotCacheWriter cacheWriter;
    /** 启动前登记的整集应用回调；首次加载或内容变化时，在替换 SDK 当前快照之前调用。 */
    private final Map<String, SnapshotApplier> bindings = new LinkedHashMap<>();
    /** 按配置集、键和登记顺序保存业务观察者。 */
    private final Map<String, Map<String, List<KeyChangeListener>>> keyListenersByDataSetId = new ConcurrentHashMap<>();
    /** 每集的批量监听器按登记顺序通知。 */
    private final Map<String, List<ConfigChangeListener>> refreshListeners = new ConcurrentHashMap<>();
    private final Set<String> requiredDataSetIds = new LinkedHashSet<>();
    /** 各配置集已装入 SDK 的目标，包含内容版本和计划修订，供重连补报。 */
    private final Map<String,Wire.Target> active = new HashMap<>();
    /** 最近一次处理目标失败的异常类型，下次成功接收并应用该集后清除。 */
    private final Map<String,String> errors = new HashMap<>();
    /** 业务线程可并发读取；以配置集为单位一次替换不可修改的键值映射。 */
    private final ConcurrentMap<String,Map<String,String>> values = new ConcurrentHashMap<>();
    /** 全部必需集首次安装后完成，来源可以是在线快照或获准恢复的缓存。 */
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    /** 最近的连接状态，供启动超时后判断是否允许降级。 */
    private volatile Status.Code lastFailure;
    /** 关闭后阻止重连和晚到的网络回调继续入队。 */
    private volatile boolean closed;
    /** 首次启动时冻结订阅和回调注册，在客户端对象锁内检查。 */
    private boolean started;
    private long bindingTimeoutMillis;
    /** 最近成功取回且目标身份匹配的内容版本，应用失败时可能领先于 active。 */
    private final Map<String,Long> fetched=new HashMap<>();
    /** 在同一 boot 内持续递增的上报序号，重建连接后继续计数。 */
    private long reportSequence;
    /** 当前代次选中的端点，供故障归因。 */
    private InetSocketAddress currentEndpoint;
    /** 连接代次；旧连接的异步回调可能晚到，只有当前代次可以处理。 */
    private long epoch;
    /** 实际拥有网络资源的通道，关闭客户端或断线时释放。 */
    private volatile ManagedChannel transport;
    /** 附加认证与实例头的通道，由 Watch 和 GetSnapshot 共用。 */
    private Channel channel;
    /** 当前 Watch 流的上报端，断开后清空。 */
    private StreamObserver<Wire.ClientReport> stream;
    /** 仅 Watch 事件线程访问：每个配置集当前正在进行的拉取目标。 */
    private final Map<String, Wire.Target> inFlightFetches = new HashMap<>();
    /** 仅 Watch 事件线程访问：拉取期间到达的更新目标，只保留最新一份。 */
    private final Map<String, Wire.Target> pendingFetches = new HashMap<>();
    /** 仅 Watch 事件线程访问：可重试失败后已安排的延迟拉取任务。 */
    private final Map<String, ScheduledFuture<?>> fetchRetries = new HashMap<>();
    /** 仅 Watch 事件线程访问：每个配置集连续拉取失败次数，用于计算退避间隔。 */
    private final Map<String, Integer> fetchRetryAttempts = new HashMap<>();

    /** 校验实例名并确定专属缓存目录。构造阶段尚未建连，调用方可先登记订阅。 */
    public KaerClient(EndpointProvider provider, String token, String instance, boolean tls, Path cacheRoot) {
        this(provider,token,instance,tls,cacheRoot,EndpointLoadBalancers.random());
    }

    /** 自定义建连策略只负责排序；连接生命周期、故障切换与状态补报由 SDK 统一处理。 */
    public KaerClient(EndpointProvider provider,String token,String instance,boolean tls,Path cacheRoot,
                      EndpointLoadBalancer loadBalancer) {
        this(provider, token, instance, tls, cacheRoot, loadBalancer, "");
    }

    /** cacheScope 标识可共享离线快照的部署范围。空字符串沿用已有专属缓存目录。 */
    public KaerClient(EndpointProvider provider, String token, String instance, boolean tls, Path cacheRoot,
                      EndpointLoadBalancer loadBalancer, String cacheScope) {
        Objects.requireNonNull(cacheScope, "cacheScope");
        if (!cacheScope.isEmpty()) {
            if (cacheScope.trim().isEmpty()) throw new IllegalArgumentException("blank cacheScope");
            String scopeId = Rpc.digest(cacheScope.getBytes(StandardCharsets.UTF_8));
            cacheRoot = cacheRoot.resolve("scopes").resolve(scopeId);
        }
        this.router = new EndpointRouter(provider,loadBalancer,instance);
        if (!instance.matches("[a-zA-Z0-9_.-]{1,128}")) throw new IllegalArgumentException("invalid instance");
        this.token=token; this.instance=instance; this.tls=tls;
        this.cache = new SnapshotCache(cacheRoot.resolve(Rpc.digest((token+"/"+instance).getBytes(StandardCharsets.UTF_8))), token, instance);
        this.cacheWriter = new SnapshotCacheWriter(cache);
    }
    /** 只需注解绑定或监听时，SDK 自行接收整集快照。 */
    public KaerClient subscribe(String dataSetId) {
        return subscribe(dataSetId, snapshot -> {});
    }

    /** 登记必需的配置集及整集应用回调。配置集名必须合法且唯一，返回当前客户端以便链式注册。 */
    public synchronized KaerClient subscribe(String dataSetId, SnapshotApplier apply) {
        registerSubscription(dataSetId, apply);
        requiredDataSetIds.add(dataSetId);
        return this;
    }

    /** 可选集在首次在线装入前允许取默认值，其缺失不会阻止必需集完成启动。 */
    public synchronized KaerClient subscribeOptional(String dataSetId) {
        registerSubscription(dataSetId, snapshot -> {});
        return this;
    }

    private void registerSubscription(String dataSetId, SnapshotApplier apply) {
        if (closed || started || dataSetId == null || !dataSetId.matches("[a-zA-Z0-9_.-]{1,128}")
                || bindings.containsKey(dataSetId))
            throw new IllegalArgumentException("invalid or duplicate subscription");
        // 服务端会在单个报告订阅数超过 256 时以 INVALID_ARGUMENT 关闭连接，这里先做本地校验，
        // 让配置错误在注册阶段明确暴露，而不是启动后反复重连。
        if (bindings.size() >= MAX_SUBSCRIPTIONS)
            throw new IllegalArgumentException("subscription limit exceeded: max " + MAX_SUBSCRIPTIONS);
        bindings.put(dataSetId,Objects.requireNonNull(apply));
        progress.put(dataSetId, new Progress());
    }
    /** 在 subscribe 后、start 前登记普通对象，由客户端按成员注解做初次注入和热刷新。 */
    public synchronized KaerClient bind(Object target) {
        if (started) throw new IllegalStateException("Bind objects before start");
        objectBindings.register(target, bindings.keySet());
        return this;
    }
    /** 登记和快照安装在同一把锁下排队。旧通知先排空，再向新监听器投递注册时的基线。 */
    synchronized void listen(String dataSetId, String key, KeyChangeListener listener) {
        ensureOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(listener, "listener");
        long version = installedVersion(dataSetId);
        KeyChangeListener registration = listener::onKeyChanged;
        String baseline = values.getOrDefault(dataSetId, Collections.emptyMap()).get(key);
        if (baseline != null) {
            progress.get(dataSetId).pendingBaselines++;
            report();
        }
        notifications.register(dataSetId, () -> {
            keyListenersByDataSetId.computeIfAbsent(dataSetId, ignored -> new ConcurrentHashMap<>())
                    .computeIfAbsent(key, ignored -> new ArrayList<>()).add(registration);
            if (baseline != null) {
                progress.get(dataSetId).batch.invoke(registration, version,
                        () -> registration.onKeyChanged(new KeyChanges(key, null, baseline)));
                baselineFinished(dataSetId, version);
            }
        });
    }

    synchronized void listen(String dataSetId, ConfigChangeListener listener) {
        ensureOpen();
        Objects.requireNonNull(listener, "listener");
        long version = installedVersion(dataSetId);
        ConfigChangeListener registration = listener::onConfigChanged;
        Map<String,String> baseline = values.get(dataSetId);
        if (baseline != null && !baseline.isEmpty()) {
            progress.get(dataSetId).pendingBaselines++;
            report();
        }
        notifications.register(dataSetId, () -> {
            refreshListeners.computeIfAbsent(dataSetId, ignored -> new ArrayList<>()).add(registration);
            if (baseline != null && !baseline.isEmpty()) {
                progress.get(dataSetId).batch.invoke(registration, version,
                        () -> registration.onConfigChanged(KaerConfigChangedEvent.baseline(dataSetId, baseline)));
                baselineFinished(dataSetId, version);
            }
        });
    }

    private synchronized void baselineFinished(String id, long version) {
        progress.get(id).pendingBaselines--;
        notificationFinished(id, version);
    }

    private void ensureOpen() {
        if (closed) throw new IllegalStateException("Kaer client is closed");
    }

    /** 获取可长期持有的配置视图。先订阅该集，start 成功后即可取值。 */
    public synchronized KaerConfig getConfig(String dataSetId) {
        if (!bindings.containsKey(dataSetId)) {
            throw new IllegalArgumentException("Unknown subscription: " + dataSetId);
        }
        return new KaerConfig(this, dataSetId, !requiredDataSetIds.contains(dataSetId));
    }

    /** 返回指定集当前已装入的只读映射；尚未装入时返回 null。 */
    public Map<String,String> current(String dataSetId) { return values.get(dataSetId); }

    /** 启动 Watch，最多等待 timeoutMillis 毫秒获取在线配置。仅在指定的连接故障下，尝试以不超过 maxCacheAgeMillis 的磁盘快照补齐缺失的集。 */
    public void start(long timeoutMillis,long maxCacheAgeMillis) throws Exception {
        synchronized (this) {
            if (closed || started || bindings.isEmpty() || timeoutMillis<=0) throw new IllegalStateException("invalid startup");
            if (maxCacheAgeMillis < 0) throw new IllegalArgumentException("cache age must be non-negative");
            bindingTimeoutMillis = timeoutMillis;
            started=true;
            if (requiredDataSetIds.isEmpty()) ready.complete(null);
        }
        heartbeat.schedule(this::markLoadTimeouts, timeoutMillis, TimeUnit.MILLISECONDS);
        loop.execute(this::connect);
        heartbeat.scheduleWithFixedDelay(this::sendLastReport,10,10,TimeUnit.SECONDS);
        try {
            ready.get(timeoutMillis,TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            if (maxCacheAgeMillis == 0 || (lastFailure != Status.Code.UNAVAILABLE
                    && lastFailure != Status.Code.DEADLINE_EXCEEDED)) throw timeout;
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            // 磁盘读取放在独立线程，避免损坏或慢盘阻塞 Watch 事件循环；解析、业务回调与状态安装仍回到事件循环串行执行。
            Future<List<Wire.Snapshot>> read = cacheReads.submit(() -> readRequiredCache(maxCacheAgeMillis));
            List<Wire.Snapshot> cached = read.get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
            Future<?> fallback = loop.submit(() -> installCachedRequired(cached));
            fallback.get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
            ready.get();
        }
    }

    /** 在缓存读取线程内读取缺失的必需集快照；不修改快照视图，失败时只记录健康错误。 */
    private List<Wire.Snapshot> readRequiredCache(long maxCacheAgeMillis) {
        if (closed || active.keySet().containsAll(requiredDataSetIds)) return Collections.emptyList();
        if (lastFailure != Status.Code.UNAVAILABLE && lastFailure != Status.Code.DEADLINE_EXCEEDED)
            throw new IllegalStateException("required configuration unavailable");
        List<Wire.Snapshot> cached = new ArrayList<>();
        for (String dataSetId : requiredDataSetIds) {
            if (active.containsKey(dataSetId)) continue;
            try {
                cached.add(cache.read(dataSetId, maxCacheAgeMillis));
            } catch (IOException failure) {
                loadFailed(dataSetId, failure instanceof SnapshotCache.RevokedException
                        ? "CACHE_REVOKED" : "CACHE_REJECTED");
                throw new IllegalStateException("cannot recover " + dataSetId, failure);
            }
        }
        return cached;
    }

    /** 在 Watch 事件循环内安装已读取的缓存快照；读取期间已从网络恢复的集群直接跳过，避免旧缓存覆盖新快照。 */
    private void installCachedRequired(List<Wire.Snapshot> cached) {
        if (active.keySet().containsAll(requiredDataSetIds)) return;
        if (lastFailure != Status.Code.UNAVAILABLE && lastFailure != Status.Code.DEADLINE_EXCEEDED)
            throw new IllegalStateException("required configuration unavailable");
        for (Wire.Snapshot snapshot : cached) {
            String dataSetId = snapshot.getTarget().getDataSetId();
            if (active.containsKey(dataSetId)) continue;
            try {
                apply(snapshot, true);
            } catch (IOException failure) {
                loadFailed(dataSetId, failure instanceof SnapshotCache.RevokedException
                        ? "CACHE_REVOKED" : "CACHE_REJECTED");
                throw new IllegalStateException("cannot recover " + dataSetId, failure);
            }
        }
        ready.complete(null);
    }

    /** 计算降级步骤的剩余等待时间，预算耗尽时按超时处理。 */
    private static long remainingMillis(long deadlineNanos) throws TimeoutException {
        long remaining = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
        if (remaining <= 0) throw new TimeoutException();
        return remaining;
    }
    private synchronized void markLoadTimeouts() {
        for (Progress p : progress.values()) {
            if (p.load == ConfigHealth.LoadState.WAITING) {
                p.load = ConfigHealth.LoadState.TIMED_OUT;
                p.timeouts++;
            }
        }
        report();
    }

    private static long monotonicMillis() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
    }

    /** 选择下一个地址创建 Watch，建流后立即上报所有订阅，以便新服务端重新计算目标。 */
    private void connect() {
        final long generation;
        synchronized (this) {
            if (closed) return;
            generation = ++epoch;
        }
        try {
            currentEndpoint = null;
            InetSocketAddress address = router.next(monotonicMillis());
            if (address == null) {
                synchronized (this) {
                    if (closed) return;
                    lastFailure = Status.Code.UNAVAILABLE;
                    connectionState = "UNAVAILABLE";
                    loop.schedule(this::connect, router.retryDelayMillis(), TimeUnit.MILLISECONDS);
                }
                return;
            }
            currentEndpoint = address;
            ManagedChannelBuilder<?> builder=ManagedChannelBuilder.forAddress(address.getHostString(),address.getPort());
            ManagedChannel opened = (tls ? builder.useTransportSecurity() : builder.usePlaintext()).build();
            boolean closing;
            synchronized (this) {
                closing = closed;
                if (!closing) transport = opened;
            }
            if (closing) {
                opened.shutdownNow();
                return;
            }
            Metadata metadata=new Metadata();
            metadata.put(Rpc.TOKEN,"Bearer "+token);
            metadata.put(Metadata.Key.of("kaer-instance",Metadata.ASCII_STRING_MARSHALLER),instance);
            channel=ClientInterceptors.intercept(opened,MetadataUtils.newAttachHeadersInterceptor(metadata));
            StreamObserver<Wire.ClientReport> connected=ClientCalls.asyncBidiStreamingCall(channel.newCall(Rpc.WATCH,CallOptions.DEFAULT),
                    new StreamObserver<Wire.Target>() {
                        public void onNext(Wire.Target t) { dispatch(()->{ if (generation==epoch) receive(t); }); }
                        public void onError(Throwable t) { dispatch(()->disconnect(generation,Status.fromThrowable(t))); }
                        public void onCompleted() { dispatch(()->disconnect(generation,Status.UNAVAILABLE)); }
                    });
            synchronized (this) {
                if (closed) return;
                stream = connected;
                report();
            }
            retryFailedNotificationsAfterConnect();
        } catch (RuntimeException e) { disconnect(generation,Status.UNAVAILABLE); }
    }
    /** 将 gRPC 回调交给串行线程；关闭过程中执行器可能已拒绝新任务。 */
    private void dispatch(Runnable task) {
        if (!closed) try { loop.execute(task); } catch (RejectedExecutionException ignored) { }
    }
    /**
     * 使当前代次失效并释放通道。
     *
     * <p>鉴权、权限和协议参数错误无法通过重试修复，直接结束启动等待并停止重连；
     * 其余连接故障在短暂随机延迟后轮换端点。断开时清理旧代次的拉取和重试状态，
     * 晚到的旧代次拉取结果会因 epoch 不匹配被忽略。</p>
     */
    private void disconnect(long generation, Status status) {
        ManagedChannel previous;
        synchronized (this) {
            if (epoch != generation || closed) return;
            epoch++;
            lastFailure = status.getCode();
            connectionState = lastFailure.name();
            stream = null;
            previous = transport;
            transport = null;
            if (isTerminalConnectionFailure(lastFailure)) {
                ready.completeExceptionally(status.asRuntimeException());
            } else {
                if (currentEndpoint != null && (lastFailure == Status.Code.UNAVAILABLE || lastFailure == Status.Code.DEADLINE_EXCEEDED))
                    router.failed(currentEndpoint, monotonicMillis());
                loop.schedule(this::connect, 500 + ThreadLocalRandom.current().nextInt(1000), TimeUnit.MILLISECONDS);
            }
        }
        // 旧连接的拉取任务即使稍后返回，也会在 completeFetch 中因代次不一致被丢弃。
        clearFetchState();
        if (previous != null) previous.shutdownNow();
    }

    /** 无法通过重试修复的连接级错误：认证/权限失败以及服务端拒绝报告格式。 */
    private static boolean isTerminalConnectionFailure(Status.Code code) {
        return code == Status.Code.UNAUTHENTICATED || code == Status.Code.PERMISSION_DENIED
                || code == Status.Code.INVALID_ARGUMENT;
    }
    /** 接收 Watch 下发的目标并在事件线程内判定是否需要拉取快照。 */
    private void receive(Wire.Target t) {
        lastFailure=Status.Code.OK;
        synchronized (this) {
            if (closed) return;
            connectionState = "CONNECTED";
        }
        requestSnapshot(t);
    }

    /**
     * 校验目标相对于已安装内容的状态，并在没有在途拉取时提交异步网络读取。
     *
     * <p>方法只在 Watch 事件线程调用，因此 inFlightFetches、pendingFetches 等状态无需额外加锁。
     * 同一配置集已有拉取任务时只记录最新待拉取目标，避免重复请求和结果乱序。</p>
     */
    private void requestSnapshot(Wire.Target t) {
        String dataSetId = t.getDataSetId();
        if (!bindings.containsKey(dataSetId)) return;
        // 比较计划修订而非单看内容版本，因为调整灰度比例也会改变某实例应接收的目标。
        Wire.Target existing = active.get(dataSetId);
        if (isOlderTarget(t, existing)) {
            loadFailed(dataSetId, "STALE_TARGET");
            report();
            return;
        }
        // 撤销目标不携带配置正文，必须直接安装空快照和本地墓碑，不能进入 GetSnapshot 流程。
        if (Targets.isRevoked(t)) {
            if (existing != null && Targets.sameDelivery(existing, t)) {
                // 若连接切换期间先收到滞后目标，健康状态可能已被短暂标为失败；
                // 收到与本地墓碑相同的当前目标时恢复为 REVOKED，避免状态永久停在失败。
                boolean retryTombstone, tokenRetry = false;
                synchronized (this) {
                    if (closed) return;
                    retryTombstone = "TOMBSTONE_FAILED".equals(errors.get(dataSetId));
                    if (!t.getNotifyToken().isEmpty() && !t.getNotifyToken().equals(lastNotifyTokens.get(dataSetId))) {
                        lastNotifyTokens.put(dataSetId, t.getNotifyToken());
                        tokenRetry = true;
                    }
                }
                // 此前墓碑落盘失败时，重复收到当前撤销目标需要重试持久化，不能只清掉错误标记。
                if (retryTombstone) cacheWriter.revoke(dataSetId, t, this::cacheRevokeFinished);
                synchronized (this) {
                    if (closed) return;
                    Progress p = progress.get(dataSetId);
                    boolean changed = false;
                    if (p.load != ConfigHealth.LoadState.REVOKED) {
                        p.load = ConfigHealth.LoadState.REVOKED;
                        p.installed = true;
                        changed = true;
                    }
                    if (!retryTombstone && "STALE_TARGET".equals(errors.get(dataSetId))) {
                        errors.remove(dataSetId);
                        changed = true;
                    }
                    if (changed) report();
                }
                if (tokenRetry) requestNotifyRetry(dataSetId, false);
                return;
            }
            installRevocation(dataSetId, t);
            return;
        }
        // 服务端手动重推不改变配置身份，只携带新的重推令牌；收到新令牌时在本地队列重试
        // 当前失败的接收者，不重新拉取快照、不触发普通变更事件。
        if (existing != null && Targets.sameDelivery(existing, t) && !t.getNotifyToken().isEmpty()) {
            boolean retry;
            synchronized (this) {
                if (closed) return;
                retry = !t.getNotifyToken().equals(lastNotifyTokens.get(dataSetId));
                if (retry) lastNotifyTokens.put(dataSetId, t.getNotifyToken());
            }
            cancelFetchRetry(dataSetId);
            adoptTarget(dataSetId, t);
            if (retry) requestNotifyRetry(dataSetId, false);
            return;
        }
        // 已装入快照与目标摘要相同时，正文内容完全一致。此时只采纳新的目标元数据，
        // 跳过 GetSnapshot 网络拉取，也不重新解析配置或触发业务变更通知。
        if (values.containsKey(dataSetId) && Targets.sameContent(existing, t)) {
            cancelFetchRetry(dataSetId);
            adoptTarget(dataSetId, t);
            return;
        }
        // 新目标已经到达，旧的延迟重试不再有意义，统一由本次目标决定是否拉取。
        cancelFetchRetry(dataSetId);
        Wire.Target inFlight = inFlightFetches.get(dataSetId);
        if (inFlight != null) {
            if (Targets.sameDelivery(inFlight, t) || isOlderTarget(t, inFlight)) return;
            Wire.Target pending = pendingFetches.get(dataSetId);
            if (pending == null || !isOlderTarget(t, pending)) pendingFetches.put(dataSetId, t);
            return;
        }
        startFetch(dataSetId, t);
    }

    /** 比较代次和计划修订，判断候选目标是否比当前基线更旧。 */
    private static boolean isOlderTarget(Wire.Target candidate, Wire.Target baseline) {
        if (candidate == null || baseline == null) return false;
        // 站点代次和计划修订决定新旧；同代同修订时撤销墓碑优先于普通快照。
        return SnapshotCache.compareTarget(candidate, baseline) < 0;
    }

    /** 把单集快照拉取提交到有界线程池，捕获当前连接代次和通道供后台线程只读使用。 */
    private void startFetch(String dataSetId, Wire.Target target) {
        final long generation;
        final Channel fetchChannel;
        synchronized (this) {
            if (closed) return;
            generation = epoch;
            fetchChannel = channel;
        }
        if (fetchChannel == null) {
            loadFailed(dataSetId, "FETCH_FAILED/UNAVAILABLE");
            report();
            return;
        }
        inFlightFetches.put(dataSetId, target);
        try {
            fetches.execute(() -> {
                // 后台线程只做网络读取；快照校验、状态切换和上报回到事件线程，缓存由独立执行器持久化。
                FetchResult result = fetchSnapshot(fetchChannel, target);
                dispatch(() -> completeFetch(generation, dataSetId, target, result));
            });
        } catch (RejectedExecutionException failure) {
            inFlightFetches.remove(dataSetId);
            if (!closed) {
                loadFailed(dataSetId, "FETCH_REJECTED");
                report();
            }
        }
    }

    /** 在拉取线程内执行一次阻塞 GetSnapshot 调用，并把 gRPC 状态封装为结果对象。 */
    private FetchResult fetchSnapshot(Channel targetChannel, Wire.Target target) {
        try {
            Wire.Snapshot snapshot = ClientCalls.blockingUnaryCall(targetChannel, Rpc.FETCH,
                    CallOptions.DEFAULT.withDeadlineAfter(FETCH_DEADLINE_SECONDS, TimeUnit.SECONDS), target);
            return FetchResult.success(snapshot);
        } catch (StatusRuntimeException failure) {
            return FetchResult.failure(failure.getStatus());
        } catch (RuntimeException failure) {
            return FetchResult.failure(Status.fromThrowable(failure));
        }
    }

    /**
     * 在事件线程内处理异步拉取结果。
     *
     * <p>连接级/鉴权级错误才断开整条 Watch；普通业务失败只标记当前配置集并按错误类型决定是否
     * 退避重试，其他配置集和当前连接继续工作。</p>
     */
    private void completeFetch(long generation, String dataSetId, Wire.Target requested, FetchResult result) {
        if (closed || generation != epoch) return;
        Wire.Target currentInFlight = inFlightFetches.get(dataSetId);
        if (!requested.equals(currentInFlight)) return;
        inFlightFetches.remove(dataSetId);
        if (!result.success) {
            Status.Code code = result.status.getCode();
            if (isConnectionFetchFailure(code)) {
                disconnect(generation, result.status);
                return;
            }
            loadFailed(dataSetId, "FETCH_FAILED/" + code.name());
            report();
            Wire.Target pending = pendingFetches.remove(dataSetId);
            if (pending != null) requestSnapshot(pending);
            else if (isRetryableFetchFailure(code)) scheduleFetchRetry(generation, dataSetId, requested);
            return;
        }
        cancelFetchRetry(dataSetId);
        fetchRetryAttempts.remove(dataSetId);
        try {
            Wire.Snapshot snap = result.snapshot;
            if (!Targets.sameIdentity(requested, snap.getTarget())) throw new SnapshotValidationException("TARGET_MISMATCH");
            // 到此仅说明已取回匹配的响应；校验摘要和执行业务应用回调都在 apply 内完成。
            router.healthy(currentEndpoint);
            synchronized (this) { fetched.put(dataSetId, requested.getVersion()); }
            apply(snap, false);
            cacheWriter.save(dataSetId, snap, null);
            synchronized (this) {
                if (active.keySet().containsAll(requiredDataSetIds)) ready.complete(null);
            }
        } catch (Exception e) {
            String reason = e instanceof SnapshotValidationException ? e.getMessage() : e.getClass().getSimpleName();
            loadFailed(dataSetId, reason);
            synchronized (this) {
                if (!active.containsKey(dataSetId) && requiredDataSetIds.contains(dataSetId))
                    ready.completeExceptionally(e);
            }
        }
        report();
        // 拉取期间到达的更新目标在本次安装完成后立即继续，保证同一配置集按目标顺序推进。
        Wire.Target pending = pendingFetches.remove(dataSetId);
        if (pending != null) requestSnapshot(pending);
    }

    /** 连接级或鉴权级拉取错误会断开 Watch；单集内容/状态错误不进入该分支。 */
    private static boolean isConnectionFetchFailure(Status.Code code) {
        return code == Status.Code.UNAUTHENTICATED || code == Status.Code.PERMISSION_DENIED
                || code == Status.Code.UNAVAILABLE || code == Status.Code.CANCELLED
                || code == Status.Code.RESOURCE_EXHAUSTED || code == Status.Code.DATA_LOSS;
    }

    /** 临时性拉取失败允许指数退避重试；目标不匹配等确定性错误等待 Watch 下发新目标。 */
    private static boolean isRetryableFetchFailure(Status.Code code) {
        return code == Status.Code.DEADLINE_EXCEEDED || code == Status.Code.INTERNAL
                || code == Status.Code.UNKNOWN || code == Status.Code.ABORTED;
    }

    /** 为临时失败的配置集安排带抖动的指数退避重试，避免单集失败后永久停在失败状态。 */
    private void scheduleFetchRetry(long generation, String dataSetId, Wire.Target target) {
        if (closed || fetchRetries.containsKey(dataSetId)) return;
        int attempt = fetchRetryAttempts.merge(dataSetId, 1, Integer::sum);
        long delay = FETCH_RETRY_BASE_MILLIS << Math.min(attempt - 1, 5);
        delay = Math.min(FETCH_RETRY_MAX_MILLIS, delay)
                + ThreadLocalRandom.current().nextLong(FETCH_RETRY_BASE_MILLIS);
        try {
            ScheduledFuture<?> future = loop.schedule(() -> retryFetch(generation, dataSetId, target),
                    delay, TimeUnit.MILLISECONDS);
            fetchRetries.put(dataSetId, future);
        } catch (RejectedExecutionException ignored) { }
    }

    /** 延迟重试到期后重新进入统一目标判定，期间若已断开连接则直接放弃。 */
    private void retryFetch(long generation, String dataSetId, Wire.Target target) {
        fetchRetries.remove(dataSetId);
        if (closed || generation != epoch) return;
        Wire.Target pending = pendingFetches.remove(dataSetId);
        requestSnapshot(pending != null ? pending : target);
    }

    /** 取消某个配置集尚未触发的重试任务；新目标、成功安装或连接切换时调用。 */
    private void cancelFetchRetry(String dataSetId) {
        ScheduledFuture<?> retry = fetchRetries.remove(dataSetId);
        if (retry != null) retry.cancel(false);
    }

    /** 连接代次失效时清空旧代次拉取与重试引用，调用方必须位于 Watch 事件线程。 */
    private void clearFetchState() {
        for (ScheduledFuture<?> retry : fetchRetries.values()) retry.cancel(false);
        inFlightFetches.clear();
        pendingFetches.clear();
        fetchRetries.clear();
        fetchRetryAttempts.clear();
    }

    /** 一次 GetSnapshot 调用的不可变结果，成功时携带快照，失败时携带 gRPC 状态。 */
    private static final class FetchResult {
        final Wire.Snapshot snapshot;
        final Status status;
        final boolean success;

        private FetchResult(Wire.Snapshot snapshot, Status status, boolean success) {
            this.snapshot = snapshot;
            this.status = status;
            this.success = success;
        }

        static FetchResult success(Wire.Snapshot snapshot) {
            return new FetchResult(snapshot, Status.OK, true);
        }

        static FetchResult failure(Status status) {
            return new FetchResult(null, status, false);
        }
    }

    /**
     * 在内容摘要未变化时采纳服务端下发的新目标元数据。
     *
     * <p>版本号、站点代次或计划修订可能变化，但只要 SHA-256 与当前已装入内容一致，
     * 就无需重复拉取和解析整集配置。这里仅推进目标与上报状态，不替换业务快照视图。</p>
     */
    private synchronized void adoptTarget(String dataSetId, Wire.Target target) {
        if (closed || target.getRevoked()) return;
        fetchRetryAttempts.remove(dataSetId);
        active.put(dataSetId, target);
        fetched.put(dataSetId, target.getVersion());
        Progress progress = this.progress.get(dataSetId);
        progress.load = ConfigHealth.LoadState.LOADED;
        progress.installed = true;
        errors.remove(dataSetId);
        // 正文未变化时不会产生新的业务回调；若当前没有等待发送的基线或已失败通知，
        // 业务侧已经与这份相同内容保持一致，可同步推进已通知版本以维持运行期健康语义。
        if (!notificationPending(dataSetId, progress) && progress.notifyError.isEmpty()) {
            progress.notified = target.getVersion();
        }
        if (active.keySet().containsAll(requiredDataSetIds)) ready.complete(null);
        report();
    }

    /** 固定诊断码可安全上报，避免携带配置正文或用户异常消息。 */
    private static final class SnapshotValidationException extends IOException {
        SnapshotValidationException(String code) { super(code); }
    }

    private synchronized void loadFailed(String id, String error) {
        Progress p = progress.get(id);
        p.load = ConfigHealth.LoadState.FAILED;
        p.failures++;
        errors.put(id, error);
    }

    /**
     * 安装服务端下发的撤销墓碑。
     *
     * <p>撤销先在内存安装空快照并把墓碑提交给异步缓存写入器，确保本地缓存写入不阻塞 Watch
     * 事件循环；写入失败会通过健康状态显式暴露并允许再次收到同一撤销目标时重试。此前已装入
     * 普通快照时，会把空快照交给整集回调并投递旧键删除通知；从未装入时只记录撤销完成标记，
     * 不产生业务键变更事件。</p>
     */
    private void installRevocation(String dataSetId, Wire.Target target) {
        if (target == null || !target.getRevoked() || target.getGeneration() < 0
                || target.getRevision() <= 0 || target.getVersion() != 0
                || !target.getSha256().isEmpty() || !dataSetId.equals(target.getDataSetId())) {
            loadFailed(dataSetId, "INVALID_TARGET");
            report();
            return;
        }
        // 撤销后旧的拉取和重试都不可能再被采纳，立即从事件循环状态中移除。
        cancelFetchRetry(dataSetId);
        inFlightFetches.remove(dataSetId);
        pendingFetches.remove(dataSetId);
        fetchRetryAttempts.remove(dataSetId);

        Map<String, String> empty = Collections.emptyMap();
        Map<String, String> old;
        boolean hadSnapshot;
        synchronized (this) {
            if (closed) return;
            Wire.Target previous = active.get(dataSetId);
            hadSnapshot = previous != null && !previous.getRevoked() && values.containsKey(dataSetId);
            old = values.getOrDefault(dataSetId, empty);
        }

        String bindingError = "";
        if (hadSnapshot) {
            try {
                bindings.get(dataSetId).applySnapshot(empty);
            } catch (RuntimeException failure) {
                // 整集回调失败不能阻止撤销生效，否则内存会继续保留已被服务端撤销的配置。
                bindingError = "REVOKE_APPLY_FAILED";
                LOG.warning("Snapshot binding failed while revoking " + dataSetId + ": "
                        + failure.getClass().getSimpleName());
            }
        }

        synchronized (this) {
            if (closed) return;
            Progress p = progress.get(dataSetId);
            p.load = ConfigHealth.LoadState.REVOKED;
            p.installed = true;
            p.loads++;
            fetched.remove(dataSetId);
            active.put(dataSetId, target);
            values.put(dataSetId, empty);
            if (!bindingError.isEmpty()) errors.put(dataSetId, bindingError);
            else errors.remove(dataSetId);
            // 墓碑与普通快照共用单线程写入队列。先安装内存撤销目标再提交落盘，
            // 保证快速失败的回调能够看到当前目标并记录健康错误。
            cacheWriter.revoke(dataSetId, target, this::cacheRevokeFinished);
            notifications.submit(dataSetId, old, empty, !hadSnapshot, 0L);
            if (active.keySet().containsAll(requiredDataSetIds)) ready.complete(null);
            report();
        }
    }

    /** 撤销墓碑异步落盘完成；只有当前仍保持同一撤销目标时才更新健康状态，避免旧回调覆盖新状态。 */
    private void cacheRevokeFinished(String dataSetId, Wire.Target target, IOException failure) {
        synchronized (this) {
            if (closed || !target.equals(active.get(dataSetId))) return;
            if (failure == null) {
                if (!"TOMBSTONE_FAILED".equals(errors.get(dataSetId))) return;
                errors.remove(dataSetId);
            } else {
                errors.put(dataSetId, "TOMBSTONE_FAILED");
                LOG.warning("Tombstone write failed for " + dataSetId + ": "
                        + failure.getClass().getSimpleName());
            }
            report();
        }
    }

    /** 校验快照原始字节，解析完整 Properties，在整集应用成功后切换内存视图，再通知批量监听器和单键观察者。 */
    private void apply(Wire.Snapshot snap, boolean cached) throws IOException {
        Wire.Target t=snap.getTarget();
        if (!snap.hasTarget()) throw new SnapshotValidationException("INVALID_TARGET");
        // 撤销目标只能走墓碑安装路径，普通快照安装不得接受它。
        if (t.getRevoked()) throw new SnapshotValidationException("REVOKED_TARGET");
        if (t.getGeneration() < 0 || t.getRevision() <= 0 || t.getVersion() <= 0)
            throw new SnapshotValidationException("INVALID_TARGET");
        if (!Rpc.digest(snap.getContent().toByteArray()).equals(t.getSha256())) throw new SnapshotValidationException("CHECKSUM_FAILED");
        Properties props=new Properties();
        props.load(new StringReader(snap.getContent().toStringUtf8()));
        Map<String,String> parsed=new TreeMap<>();
        for (String k:props.stringPropertyNames()) parsed.put(k,props.getProperty(k));
        Map<String,String> immutable=Collections.unmodifiableMap(parsed);
        String dataSetId=t.getDataSetId();
        Map<String,String> old=values.getOrDefault(dataSetId,Collections.emptyMap());
        // 首次装入也调用整集应用回调；运行期则比较前后两份快照的实际键值。
        boolean initial = !values.containsKey(dataSetId);
        if (initial || !immutable.equals(old)) bindings.get(dataSetId).applySnapshot(immutable);
        try {
            if (initial) objectBindings.apply(dataSetId, immutable, true, bindingTimeoutMillis);
        } catch (IllegalStateException failure) {
            if (requiredDataSetIds.contains(dataSetId)) ready.completeExceptionally(failure);
            throw failure;
        }
        synchronized (this) {
            if (closed) throw new IOException("client closed");
            Progress p = progress.get(dataSetId);
            p.load = cached ? ConfigHealth.LoadState.CACHED : ConfigHealth.LoadState.LOADED;
            p.installed = true;
            errors.remove(dataSetId);
            p.loads++;
            Wire.Target previous = active.put(dataSetId, t);
            if (!Targets.sameIdentity(previous, t)) {
                values.put(dataSetId, immutable);
                notifications.submit(dataSetId, old, immutable, initial, t.getVersion());
                report();
            }
        }
    }

    /** 参数固定为本批的起止快照，异步投递时也能准确给出旧值与新值。 */
    private void notifyListeners(String dataSetId, Map<String,String> old, Map<String,String> current, boolean initial, long version) {
        NotificationBatch batch = progress.get(dataSetId).batch;
        KaerConfigChangedEvent event = initial ? KaerConfigChangedEvent.baseline(dataSetId, current)
                : KaerConfigChangedEvent.between(dataSetId, old, current);
        if (!initial) batch.invoke(objectBindings, version, () -> objectBindings.apply(dataSetId, current, false, bindingTimeoutMillis));
        if (!event.getKeys().isEmpty()) {
            for (ConfigChangeListener listener : refreshListeners.getOrDefault(dataSetId, Collections.emptyList())) {
                batch.invoke(listener, version, () -> listener.onConfigChanged(event));
            }
            if (!initial) batch.invoke(objectBindings.listeners, version, () -> objectBindings.listeners.publish(event));
            Map<String,List<KeyChangeListener>> listeners = keyListenersByDataSetId.getOrDefault(dataSetId, Collections.emptyMap());
            for (String key : event.getKeys()) {
                KeyChanges change = new KeyChanges(key, old.get(key), current.get(key));
                for (KeyChangeListener listener : listeners.getOrDefault(key, Collections.emptyList())) {
                    batch.invoke(listener, version, () -> listener.onKeyChanged(change));
                }
            }
        }
        synchronized (this) {
            progress.get(dataSetId).lastDelivered = current;
            progress.get(dataSetId).lastDeliveredVersion = version;
            notificationFinished(dataSetId, version);
        }
    }
    /** 重发每个订阅的当前状态。初次连接、处理目标后和定时任务都会进入这里，因此重连能补报最近状态。 */
    private synchronized void report() {
        Wire.ClientReport.Builder msg=Wire.ClientReport.newBuilder().setInstance(instance).setBoot(boot);
        for (String dataSetId:bindings.keySet()) {
            Wire.Target t=active.getOrDefault(dataSetId,Wire.Target.getDefaultInstance());
            Progress p = progress.get(dataSetId);
            msg.addSubscriptions(Wire.Subscription.newBuilder().setDataSetId(dataSetId).setRevision(t.getRevision())
                    .setNotifiedVersion(p.notified).setNotifyFailedVersion(p.failedVersion).setNotifyError(p.notifyError)
                    .setNotificationPending(notificationPending(dataSetId, p)).setLoadState(p.load.name()).setGeneration(t.getGeneration()).setApplied(t.getVersion()).setFetched(fetched.getOrDefault(dataSetId,0L)).setError(errors.getOrDefault(dataSetId,"")));
        }
        lastReport = msg.build();
        if (closed || stream == null || sendQueued) return;
        sendQueued = true;
        heartbeat.execute(() -> {
            synchronized (this) { sendQueued = false; }
            sendLastReport();
        });
    }

    /** 只有心跳执行器写入 gRPC。锁内配对流、连接代次和最新完整报告，锁外发送。 */
    private void sendLastReport() {
        final StreamObserver<Wire.ClientReport> destination;
        final Wire.ClientReport message;
        final long generation;
        synchronized (this) {
            if (closed || stream == null || lastReport == null) return;
            destination = stream;
            generation = epoch;
            message = lastReport.toBuilder().setSequence(++reportSequence).build();
        }
        try {
            destination.onNext(message);
        } catch (RuntimeException failure) {
            dispatch(() -> disconnect(generation, Status.fromThrowable(failure)));
        }
    }
    /** 终止调度与底层通道，阻止旧连接继续驱动刷新。 */
    public void close() {
        ManagedChannel previous;
        synchronized (this) {
            if (closed) return;
            closed = true;
            connectionState = "CLOSED";
            ready.completeExceptionally(new IllegalStateException("client closed"));
            stream = null;
            previous = transport;
            transport = null;
            for (Progress p : progress.values()) cancelNotifyRetryLocked(p);
        }
        // 先停止事件循环和网络通道，尽快取消在途 gRPC 拉取；随后在有限时间内刷写已接受的缓存任务，
        // 最后等待监听器回调退出，避免业务回调阻塞期间继续产生新的状态变更。
        heartbeat.shutdownNow();
        loop.shutdownNow();
        if (previous != null) previous.shutdownNow();
        fetches.shutdownNow();
        cacheReads.shutdownNow();
        cacheWriter.close();
        notifications.close();
        objectBindings.close();
        router.close();
    }
}
