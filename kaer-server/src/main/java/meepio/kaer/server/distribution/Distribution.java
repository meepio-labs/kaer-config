package meepio.kaer.server.distribution;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.instance.PresenceService;
import meepio.kaer.server.release.SnapshotService;
import meepio.kaer.server.support.RequestValidation;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.*;
import meepio.kaer.protocol.*;
import meepio.kaer.storage.mapper.InstanceMapper;
import meepio.kaer.storage.mapper.ReleaseMapper;
import java.io.File;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.*;
import java.util.concurrent.*;
import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 配置分发服务。Watch 流传递目标与实例报告，GetSnapshot 单独提供该实例当前获准读取的全量内容。 */
@Component
public class Distribution implements ServerInterceptor {
    /** 分发日志，记录增量扫描失败、目标计算失败和订阅清理异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(Distribution.class);
    /** target_change 单批读取上限，与 ReleaseMapper.xml 中的 LIMIT 保持一致。 */
    private static final int CHANGE_BATCH_SIZE = 500;
    /** 从客户端凭证解析的隔离范围，随 gRPC Context 传递给各处理方法。 */
    private static final Context.Key<String> SCOPE = Context.key("scope");
    /** 通过格式检查的实例标识，用于分桶以及校验上报实例一致性。 */
    private static final Context.Key<String> INSTANCE = Context.key("instance");
    /** 建流时从 gRPC 传输层读取的对端 IP，供实例回报展示。 */
    private static final Context.Key<String> CLIENT_IP = Context.key("client-ip");
    /** 实例名对应的 gRPC 请求头。 */
    private static final Metadata.Key<String> INSTANCE_HEADER = Metadata.Key.of("kaer-instance",Metadata.ASCII_STRING_MARSHALLER);
    /** 本机仍在服务的订阅流，用于定向刷新订阅索引和全量核对。 */
    private final Set<Watch> watches = ConcurrentHashMap.newKeySet();
    /** 按 scope + "/" + dataSetId 建立的在线订阅索引，收到变更时只唤醒相关连接。 */
    private final Map<String, Set<Watch>> subscribers = new ConcurrentHashMap<>();
    /** 单线程调度器负责增量轮询 target_change 和低频全量核对，避免多线程同时维护游标。 */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    /** 结合当前计划、配置集及实例计算目标，并读取对应快照。 */
    private final SnapshotService snapshots;
    /** 保存订阅方最近报告的拉取、生效及错误状态。 */
    private final PresenceService instances;
    /** 把客户端 Bearer 凭证映射为其授权范围。 */
    private final Access access;
    /** 读取 target_change 游标及变更记录，通知所有节点上的在线订阅。 */
    private final ReleaseMapper releases;
    /** 最近一次已消费的 target_change 自增 ID，只由调度线程推进。 */
    private volatile long changeCursor;
    /** 是否已经从数据库取得初始游标；延后到第一次轮询时执行，避免早于 H2/MySQL 建表脚本运行。 */
    private volatile boolean cursorReady;
    /** 增量扫描间隔毫秒。发布命令提交后，本机订阅最多在该时间窗内收到新目标。 */
    @Value("${kaer.distribution.poll-ms:1000}") long pollMillis = 1000;
    /** 全量核对间隔毫秒，兜底下行流短暂不可写或索引异常造成的遗漏通知。 */
    @Value("${kaer.distribution.reconcile-ms:30000}") long reconcileMillis = 30000;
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
    /** 用于获取实际绑定端口和关闭监听的服务实例。 */
    private Server server;
    /** 组装分发所需的目标查询、报告存储、身份校验和增量变更游标组件。 */
    public Distribution(SnapshotService snapshots, PresenceService instances, Access access, ReleaseMapper releases) {
        this.snapshots = snapshots;
        this.instances = instances;
        this.access = access;
        this.releases = releases;
    }

    /** 注册 Watch、GetSnapshot 及拦截器，启动 Netty，并周期检查活跃流的目标。 */
    @PostConstruct public void start() throws Exception {
        // 强制 TLS 时证书和私钥必须同时存在，缺少配置直接拒绝启动，避免带着明文端口上线。
        if (requireTls && (cert.trim().isEmpty() || key.trim().isEmpty())) {
            throw new IllegalStateException("kaer.grpc.require-tls=true requires both kaer.grpc.cert and kaer.grpc.key");
        }
        // 只配一半证书同样无法建立 TLS，启动阶段直接给出明确原因。
        if (cert.trim().isEmpty() != key.trim().isEmpty()) {
            throw new IllegalStateException("kaer.grpc.cert and kaer.grpc.key must be configured together");
        }
        ServerServiceDefinition service = ServerServiceDefinition.builder(Rpc.SERVICE)
                .addMethod(Rpc.WATCH,ServerCalls.asyncBidiStreamingCall(this::watch))
                .addMethod(Rpc.FETCH,ServerCalls.asyncUnaryCall(this::fetch)).build();
        NettyServerBuilder builder = NettyServerBuilder.forAddress(new InetSocketAddress(host,port));
        if (!cert.isEmpty()) builder.useTransportSecurity(new File(cert),new File(key));
        server = builder.addService(ServerInterceptors.intercept(service,this)).build().start();
        lastReconcileAt = System.currentTimeMillis();
        // 允许测试缩短轮询间隔，但限制最小 10 毫秒，避免配置错误形成忙循环。
        long poll = Math.max(10L, pollMillis);
        timer.scheduleWithFixedDelay(this::poll, poll, poll, TimeUnit.MILLISECONDS);
    }
    /** 返回系统实际分配的监听端口。 */
    public int listeningPort() { return server.getPort(); }
    /** 关闭后台扫描和网络服务。 */
    @PreDestroy public void stop() { timer.shutdownNow(); if (server!=null) server.shutdownNow(); }

    /** 认证 token 并校验实例头，将授权 scope 和实例标识放入调用上下文。 */
    @Override public <Q,R> ServerCall.Listener<Q> interceptCall(ServerCall<Q,R> call,Metadata headers,ServerCallHandler<Q,R> next) {
        String scope=access.scope(headers.get(Rpc.TOKEN),false), instance=headers.get(INSTANCE_HEADER);
        if (scope==null || instance==null || !instance.matches("[a-zA-Z0-9_.-]{1,128}")) {
            call.close(Status.UNAUTHENTICATED,new Metadata()); return new ServerCall.Listener<Q>() {};
        }
        SocketAddress remote = call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
        InetSocketAddress peer = remote instanceof InetSocketAddress ? (InetSocketAddress) remote : null;
        String ip = peer != null && peer.getAddress() != null ? peer.getAddress().getHostAddress().split("%",2)[0] : "";
        return Contexts.interceptCall(Context.current().withValues(SCOPE,scope,INSTANCE,instance,CLIENT_IP,ip),call,headers,next);
    }
    /** 重新计算实例当前目标。通知与拉取之间计划可能发生变化，目标不一致时拒绝读取。 */
    private void fetch(Wire.Target request,StreamObserver<Wire.Snapshot> out) {
        String scope=SCOPE.get();
        Wire.Target current=snapshots.target(scope,request.getDataSetId(),INSTANCE.get(),CLIENT_IP.get());
        if (current==null || !current.equals(request)) { out.onError(Status.FAILED_PRECONDITION.asRuntimeException()); return; }
        out.onNext(Wire.Snapshot.newBuilder().setTarget(current)
                .setContent(ByteString.copyFrom(snapshots.content(scope,current.getDataSetId(),current.getVersion()))).build());
        out.onCompleted();
    }
    /** 为每条流独立记录订阅及通知进度，取消时移出扫描集合。 */
    private StreamObserver<Wire.ClientReport> watch(StreamObserver<Wire.Target> out) {
        Watch watch = new Watch(SCOPE.get(),INSTANCE.get(),CLIENT_IP.get(),out);
        ((ServerCallStreamObserver<?>)out).setOnCancelHandler(()->removeWatch(watch));
        watches.add(watch); return watch;
    }

    /** 单轮调度：先消费增量变更，再按周期做全量核对，最后刷新所有待处理订阅。 */
    private void poll() {
        boolean firstCursor = false;
        try {
            firstCursor = ensureCursor();
            drainChanges();
        } catch (RuntimeException e) {
            // 数据库暂时不可用时保留游标，下一轮重试，避免一次失败终止整个调度器。
            LOG.warn("incremental target change scan failed", e);
        }
        // 首次拿到游标前建立的订阅可能错过窗口期内的变更，统一标记一次全量刷新兜底。
        if (firstCursor) {
            for (Watch watch : watches) watch.markAllPending();
        }
        long now = System.currentTimeMillis();
        if (now - lastReconcileAt >= Math.max(pollMillis, reconcileMillis)) {
            lastReconcileAt = now;
            for (Watch watch : watches) watch.markAllPending();
        }
        for (Watch watch : watches) {
            try {
                watch.flushPending();
            } catch (RuntimeException e) {
                // 计算目标时的临时异常保留 pending，由下一轮继续重试，不主动断开客户端连接。
                LOG.warn("subscription target refresh failed", e);
            }
        }
    }

    /**
     * 按自增游标读取 target_change，并把变更映射为对应订阅的待刷新标记。
     * 单轮最多连续消费 20 批，避免积压时长期占用调度线程；剩余变更留到下一轮继续消费。
     */
    private void drainChanges() {
        for (int batch = 0; batch < 20; batch++) {
            List<Map<String,Object>> rows = releases.changesAfter(changeCursor);
            if (rows.isEmpty()) return;
            long max = changeCursor;
            for (Map<String,Object> row : rows) {
                long id = number(row.get("ID"));
                if (id > max) max = id;
                String scope = text(row.get("SCOPE"));
                String name = text(row.get("NAME"));
                if (scope == null || name == null) continue;
                // name 为 "*" 表示站点角色或代次发生变化，需要刷新该工作空间下的全部在线订阅。
                if ("*".equals(name)) markScopePending(scope);
                else markDataSetPending(scope, name);
            }
            changeCursor = max;
            if (rows.size() < CHANGE_BATCH_SIZE) return;
        }
    }

    /**
     * 首次从数据库读取最大自增 ID 作为起点；历史变更无需重放，
     * 放在调度线程中执行可以确保应用建表脚本已经完成，避免 Bean 初始化顺序导致查询失败。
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
        if (targets == null) return;
        for (Watch watch : targets) watch.markPending(dataSetId);
    }

    /** 把工作空间级变更标记到该 scope 下的全部在线流上。 */
    private void markScopePending(String scope) {
        for (Watch watch : watches) {
            if (scope.equals(watch.scope)) watch.markAllPending();
        }
    }

    /** 把一个配置集订阅加入索引，使其后续能收到定向刷新。 */
    private void register(Watch watch, String dataSetId) {
        subscribers.computeIfAbsent(subscriptionKey(watch.scope, dataSetId), key -> ConcurrentHashMap.newKeySet()).add(watch);
    }

    /** 从订阅索引移除一个配置集，索引为空时删除节点，避免无订阅配置集长期占用内存。 */
    private void unregister(Watch watch, String dataSetId) {
        String key = subscriptionKey(watch.scope, dataSetId);
        Set<Watch> targets = subscribers.get(key);
        if (targets == null) return;
        targets.remove(watch);
        if (targets.isEmpty()) subscribers.remove(key, targets);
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

    /** 移除一条流及其全部订阅索引，重复调用保持幂等。 */
    private void removeWatch(Watch watch) {
        watches.remove(watch);
        List<String> subscriptions;
        synchronized (watch) {
            watch.closed = true;
            subscriptions = new ArrayList<>(watch.subscribed);
            watch.subscribed.clear();
            watch.pending.clear();
        }
        for (String dataSetId : subscriptions) unregister(watch, dataSetId);
    }

    /** 一条双向流的状态，实例报告与定时检查通过同步方法串行发送目标。 */
    private class Watch implements StreamObserver<Wire.ClientReport> {
        /** 流创建时固定的授权范围和实例名。 */
        final String scope,instance,clientIp;
        /** 向客户端推送目标的输出端。 */
        final StreamObserver<Wire.Target> out;
        /** 保护目标发送与目标计算的串行性，避免 gRPC 回调线程和调度线程并发写入同一条下行流。 */
        private final Object refreshLock = new Object();
        /** 当前报告声明的订阅集，仅在 synchronized(this) 中更新，用于过滤失效的变更通知。 */
        private final Set<String> subscribed = new HashSet<>();
        /** 每个集在本连接上最后发出的目标，仅用于去重；生效进度由客户端另行上报。 */
        final Map<String,Wire.Target> sent = new HashMap<>();
        /** 已收到变更但尚未成功发送目标的配置集，暂不可写时保留到下一轮重试。 */
        private final Set<String> pending = new HashSet<>();
        /** 流是否已结束，结束后拒绝新的订阅注册和目标发送。 */
        private boolean closed;
        /** 最近通过检查的订阅报告，用于确定需扫描哪些集。 */
        Wire.ClientReport last;
        /** 保存本次建流身份，新连接从空的发送记录开始。 */
        Watch(String scope,String instance,String clientIp,StreamObserver<Wire.Target> out) { this.clientIp=clientIp; this.scope=scope; this.instance=instance; this.out=out; }
        /** 校验并持久化实例报告，只对新增或移除的订阅更新索引，再尝试发送待刷新目标。 */
        public void onNext(Wire.ClientReport report) {
            try {
                if (!instance.equals(report.getInstance()) || report.getSubscriptionsCount()>256) throw new IllegalArgumentException();
                RequestValidation.name(report.getBoot());
                for (Wire.Subscription sub : report.getSubscriptionsList()) {
                    RequestValidation.name(sub.getDataSetId());
                    RequestValidation.check(sub.getNotifyError().length() <= 256 && sub.getLoadState().length() <= 24,
                            "notification report field too long");
                    RequestValidation.check(sub.getError().length()<=256,"error too long");
                }
                instances.report(scope,clientIp,report);
            } catch (Exception e) {
                removeWatch(this);
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            List<String> added = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            synchronized (this) {
                if (closed) return;
                last = report;
                Set<String> next = new HashSet<>();
                for (Wire.Subscription sub : report.getSubscriptionsList()) next.add(sub.getDataSetId());
                for (String old : subscribed) if (!next.contains(old)) removed.add(old);
                for (String now : next) if (!subscribed.contains(now)) added.add(now);
                subscribed.clear();
                subscribed.addAll(next);
                pending.retainAll(next);
                pending.addAll(added);
                sent.keySet().retainAll(next);
            }
            // 订阅索引在状态锁外更新，随后立即计算新订阅的目标，避免每次心跳都查全部配置集。
            for (String dataSetId : removed) unregister(this, dataSetId);
            for (String dataSetId : added) register(this, dataSetId);
            flushPending();
        }
        /** 标记单个配置集需要重新计算目标；只接受当前仍在订阅中的配置集。 */
        void markPending(String dataSetId) {
            synchronized (this) {
                if (!closed && subscribed.contains(dataSetId)) pending.add(dataSetId);
            }
        }
        /** 标记当前全部订阅需要重新计算目标，用于全量核对和站点级变更。 */
        void markAllPending() {
            synchronized (this) {
                if (!closed && last != null) pending.addAll(subscribed);
            }
        }
        /**
         * 刷新所有待处理配置集。数据库目标查询在状态锁外执行，避免阻塞报告接收；
         * 真正写入下行流前再次确认订阅关系和流可写状态，发送失败则移除整条连接。
         */
        void flushPending() {
            synchronized (refreshLock) {
                List<String> due;
                synchronized (this) {
                    if (closed || last == null || pending.isEmpty()) return;
                    if (!((ServerCallStreamObserver<?>)out).isReady()) return;
                    due = new ArrayList<>(pending);
                }
                for (String dataSetId : due) {
                    Wire.Target target;
                    try {
                        target = snapshots.target(scope, dataSetId, instance, clientIp);
                    } catch (RuntimeException e) {
                        // 保留 pending 等下一轮重试；临时数据库故障不应断开在线客户端。
                        LOG.warn("target query failed for {}/{}", scope, dataSetId, e);
                        continue;
                    }
                    boolean sendFailed = false;
                    synchronized (this) {
                        if (closed) return;
                        if (!subscribed.contains(dataSetId)) {
                            pending.remove(dataSetId);
                            continue;
                        }
                        if (target == null || Objects.equals(sent.get(dataSetId), target)) {
                            pending.remove(dataSetId);
                            continue;
                        }
                        if (!((ServerCallStreamObserver<?>)out).isReady()) continue;
                        try {
                            out.onNext(target);
                            sent.put(dataSetId, target);
                            pending.remove(dataSetId);
                        } catch (RuntimeException e) {
                            sendFailed = true;
                        }
                    }
                    if (sendFailed) {
                        removeWatch(this);
                        try { out.onError(Status.CANCELLED.asRuntimeException()); } catch (RuntimeException ignored) { }
                        return;
                    }
                }
            }
        }
        /** 流异常时取消本机跟踪。 */
        public void onError(Throwable t) { removeWatch(this); }
        /** 上行结束时移除订阅并结束下行流。 */
        public void onCompleted() { removeWatch(this); out.onCompleted(); }
    }
}
