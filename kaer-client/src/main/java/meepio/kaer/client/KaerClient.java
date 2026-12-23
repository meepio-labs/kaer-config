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
import java.util.logging.Logger;

/** 一个客户端以一条双向 Watch 流订阅多个配置集。网络回调切回同一线程后才改动订阅状态，业务线程通过 current 读取完整快照。 */
public final class KaerClient implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(KaerClient.class.getName());
    /** 串行处理目标、拉取和安装快照。安装后的通知和周期心跳各自独立调度。 */
    private final ScheduledExecutorService loop = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r,"kaer-watch"); t.setDaemon(true); return t;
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

    /** 核心锁保护标量状态；batch 的失败调用只在单集串行队列上读写。 */
    private static final class Progress {
        final NotificationBatch batch = new NotificationBatch();
        ConfigHealth.LoadState load = ConfigHealth.LoadState.WAITING;
        long loads, failures, timeouts, notificationFailures, notified, failedVersion;
        Map<String,String> lastDelivered;
        int pendingBaselines;
        String notifyError = "";
    }

    synchronized ConfigHealth health(String id) {
        Progress p = progress.get(id);
        return new ConfigHealth(p.load, requiredDataSetIds.contains(id), connectionState,
                errors.getOrDefault(id, ""), installedVersion(id), p.notified, p.failedVersion,
                p.notifyError, p.loads, p.failures, p.timeouts, p.notificationFailures,
                notificationPending(id, p));
    }

    /** 在客户端锁内同时读取注册基线计数和最近已投递的快照。 */
    private boolean notificationPending(String id, Progress p) {
        return p.pendingBaselines > 0 || p.lastDelivered != values.get(id);
    }

    private long installedVersion(String id) {
        return active.getOrDefault(id, Wire.Target.getDefaultInstance()).getVersion();
    }

    synchronized void retryNotifications(String id) {
        ensureOpen();
        long version = installedVersion(id);
        notifications.register(id, () -> {
            progress.get(id).batch.retry();
            notificationFinished(id, version);
        });
    }

    private synchronized void notificationFinished(String id, long version) {
        Progress p = progress.get(id);
        NotificationBatch.Failure failure = p.batch.firstFailure();
        p.notificationFailures = p.batch.failures;
        p.notifyError = failure == null ? "" : failure.error;
        p.failedVersion = failure == null ? 0 : failure.version;
        if (failure == null) p.notified = version;
        report();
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
        if (closed || started || !dataSetId.matches("[a-zA-Z0-9_.-]{1,128}") || bindings.containsKey(dataSetId))
            throw new IllegalArgumentException("invalid or duplicate subscription");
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
            // 把降级读取排在同一应用线程上，排队期间已从网络恢复的集可直接跳过。
            if (maxCacheAgeMillis == 0 || (lastFailure != Status.Code.UNAVAILABLE
                    && lastFailure != Status.Code.DEADLINE_EXCEEDED)) throw timeout;
            Future<?> fallback=loop.submit(()->{
                if (active.keySet().containsAll(requiredDataSetIds)) return;
                if (lastFailure!=Status.Code.UNAVAILABLE && lastFailure!=Status.Code.DEADLINE_EXCEEDED)
                    throw new IllegalStateException("required configuration unavailable");
                for (String dataSetId:requiredDataSetIds) {
                    if (active.containsKey(dataSetId)) continue;
                    try {
                        apply(cache.read(dataSetId, maxCacheAgeMillis), true);
                    } catch (IOException failure) {
                        loadFailed(dataSetId, "CACHE_REJECTED");
                        throw new IllegalStateException("cannot recover " + dataSetId, failure);
                    }
                }
                ready.complete(null);
            });
            fallback.get(timeoutMillis, TimeUnit.MILLISECONDS);
            ready.get();
        }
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
        } catch (RuntimeException e) { disconnect(generation,Status.UNAVAILABLE); }
    }
    /** 将 gRPC 回调交给串行线程；关闭过程中执行器可能已拒绝新任务。 */
    private void dispatch(Runnable task) {
        if (!closed) try { loop.execute(task); } catch (RejectedExecutionException ignored) { }
    }
    /** 使当前代次失效并释放通道。鉴权错误结束启动等待，其他错误随机延迟后轮换端点。 */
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
            if (lastFailure == Status.Code.UNAUTHENTICATED || lastFailure == Status.Code.PERMISSION_DENIED) {
                ready.completeExceptionally(status.asRuntimeException());
            } else {
                if (currentEndpoint != null && (lastFailure == Status.Code.UNAVAILABLE || lastFailure == Status.Code.DEADLINE_EXCEEDED))
                    router.failed(currentEndpoint, monotonicMillis());
                loop.schedule(this::connect, 500 + ThreadLocalRandom.current().nextInt(1000), TimeUnit.MILLISECONDS);
            }
        }
        if (previous != null) previous.shutdownNow();
    }
    /** 按通知中的完整目标拉取快照，依次校验身份、应用、写缓存并上报；RPC 失败进入重连流程。 */
    private void receive(Wire.Target t) {
        lastFailure=Status.Code.OK;
        synchronized (this) {
            if (closed) return;
            connectionState = "CONNECTED";
        }
        String dataSetId=t.getDataSetId();
        if (!bindings.containsKey(dataSetId)) return;
        // 比较计划修订而非单看内容版本，因为调整灰度比例也会改变某实例应接收的目标。
        Wire.Target existing=active.get(dataSetId);
        if (existing != null && (existing.getGeneration() > t.getGeneration()
                || (existing.getGeneration() == t.getGeneration() && existing.getRevision() > t.getRevision()))) {
            loadFailed(dataSetId, "STALE_TARGET");
            report();
            return;
        }
        // 已装入快照与目标摘要相同时，正文内容完全一致。此时只采纳新的目标元数据，
        // 跳过 GetSnapshot 网络拉取，也不重新解析配置或触发业务变更通知。
        if (values.containsKey(dataSetId) && Targets.sameContent(existing, t)) {
            adoptTarget(dataSetId, t);
            return;
        }
        try {
            Wire.Snapshot snap;
            try {
                snap = ClientCalls.blockingUnaryCall(channel, Rpc.FETCH,
                        CallOptions.DEFAULT.withDeadlineAfter(3, TimeUnit.SECONDS), t);
            } catch (StatusRuntimeException failure) {
                loadFailed(dataSetId, "FETCH_FAILED/" + failure.getStatus().getCode().name());
                disconnect(epoch, failure.getStatus());
                return;
            }
            if (!t.equals(snap.getTarget())) throw new SnapshotValidationException("TARGET_MISMATCH");
            // 到此仅说明已取回匹配的响应；校验摘要和执行业务应用回调都在 apply 内完成。
            router.healthy(currentEndpoint);
            synchronized (this) { fetched.put(dataSetId,t.getVersion()); }
            apply(snap, false);
            try { cache.save(dataSetId,snap); } catch (IOException e) { LOG.warning("Cache write failed for "+dataSetId); }
            if (active.keySet().containsAll(requiredDataSetIds)) ready.complete(null);
        } catch (Exception e) {
            String reason = e instanceof SnapshotValidationException ? e.getMessage() : e.getClass().getSimpleName();
            loadFailed(dataSetId, reason);
            if (existing == null && requiredDataSetIds.contains(dataSetId)) ready.completeExceptionally(e);
        }
        report();
    }

    /**
     * 在内容摘要未变化时采纳服务端下发的新目标元数据。
     *
     * <p>版本号、站点代次或计划修订可能变化，但只要 SHA-256 与当前已装入内容一致，
     * 就无需重复拉取和解析整集配置。这里仅推进目标与上报状态，不替换业务快照视图。</p>
     */
    private synchronized void adoptTarget(String dataSetId, Wire.Target target) {
        if (closed) return;
        active.put(dataSetId, target);
        fetched.put(dataSetId, target.getVersion());
        Progress progress = this.progress.get(dataSetId);
        progress.load = ConfigHealth.LoadState.LOADED;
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

    /** 校验快照原始字节，解析完整 Properties，在整集应用成功后切换内存视图，再通知批量监听器和单键观察者。 */
    private void apply(Wire.Snapshot snap, boolean cached) throws IOException {
        Wire.Target t=snap.getTarget();
        if (!snap.hasTarget() || t.getGeneration() < 0 || t.getRevision() <= 0 || t.getVersion() <= 0)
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
            errors.remove(dataSetId);
            p.loads++;
            if (!t.equals(active.put(dataSetId, t))) {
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
        }
        heartbeat.shutdownNow();
        notifications.close();
        objectBindings.close();
        loop.shutdownNow();
        if (previous != null) previous.shutdownNow();
        router.close();
    }
}
