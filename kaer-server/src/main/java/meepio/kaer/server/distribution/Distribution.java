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
import java.io.File;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.*;
import java.util.concurrent.*;
import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.slf4j.LoggerFactory;

/** 配置分发服务。Watch 流传递目标与实例报告，GetSnapshot 单独提供该实例当前获准读取的全量内容。 */
@Component
public class Distribution implements ServerInterceptor {
    /** 从客户端凭证解析的隔离范围，随 gRPC Context 传递给各处理方法。 */
    private static final Context.Key<String> SCOPE = Context.key("scope");
    /** 通过格式检查的实例标识，用于分桶以及校验上报实例一致性。 */
    private static final Context.Key<String> INSTANCE = Context.key("instance");
    /** 建流时从 gRPC 传输层读取的对端 IP，供实例回报展示。 */
    private static final Context.Key<String> CLIENT_IP = Context.key("client-ip");
    /** 实例名对应的 gRPC 请求头。 */
    private static final Metadata.Key<String> INSTANCE_HEADER = Metadata.Key.of("kaer-instance",Metadata.ASCII_STRING_MARSHALLER);
    /** 本机仍在服务的订阅流，定时扫描发现其他节点已提交的计划变更。 */
    private final Set<Watch> watches = ConcurrentHashMap.newKeySet();
    /** 每轮扫描结束后间隔一秒再检查目标，单条流失败只记录日志。 */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    /** 结合当前计划、配置集及实例计算目标，并读取对应快照。 */
    private final SnapshotService snapshots;
    /** 保存订阅方最近报告的拉取、生效及错误状态。 */
    private final PresenceService instances;
    /** 把客户端 Bearer 凭证映射为其授权范围。 */
    private final Access access;
    /** gRPC 服务监听地址。 */
    @Value("${kaer.grpc.host}") String host;
    /** 监听端口；测试可传 0 由系统分配。 */
    @Value("${kaer.grpc.port}") int port;
    /** 证书路径，配置后启用 TLS。 */
    @Value("${kaer.grpc.cert:}") String cert;
    /** 与服务端证书配对的私钥路径。 */
    @Value("${kaer.grpc.key:}") String key;
    /** 用于获取实际绑定端口和关闭监听的服务实例。 */
    private Server server;
    /** 组装分发所需的目标查询、报告存储与身份校验组件。 */
    public Distribution(SnapshotService snapshots, PresenceService instances, Access access) {
        this.snapshots = snapshots;
        this.instances = instances;
        this.access = access;
    }

    /** 注册 Watch、GetSnapshot 及拦截器，启动 Netty，并周期检查活跃流的目标。 */
    @PostConstruct public void start() throws Exception {
        ServerServiceDefinition service = ServerServiceDefinition.builder(Rpc.SERVICE)
                .addMethod(Rpc.WATCH,ServerCalls.asyncBidiStreamingCall(this::watch))
                .addMethod(Rpc.FETCH,ServerCalls.asyncUnaryCall(this::fetch)).build();
        NettyServerBuilder builder = NettyServerBuilder.forAddress(new InetSocketAddress(host,port));
        if (!cert.isEmpty()) builder.useTransportSecurity(new File(cert),new File(key));
        server = builder.addService(ServerInterceptors.intercept(service,this)).build().start();
        timer.scheduleWithFixedDelay(()->{
            for (Watch watch : watches) {
                try { watch.refresh(); }
                catch (RuntimeException e) { LoggerFactory.getLogger(Distribution.class).warn("subscription refresh failed",e); }
            }
        },0,1,TimeUnit.SECONDS);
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
        ((ServerCallStreamObserver<?>)out).setOnCancelHandler(()->watches.remove(watch));
        watches.add(watch); return watch;
    }
    /** 一条双向流的状态，实例报告与定时检查通过同步方法串行发送目标。 */
    private class Watch implements StreamObserver<Wire.ClientReport> {
        /** 流创建时固定的授权范围和实例名。 */
        final String scope,instance,clientIp;
        /** 向客户端推送目标的输出端。 */
        final StreamObserver<Wire.Target> out;
        /** 每个集在本连接上最后发出的计划修订，仅用于去重；生效进度由客户端另行上报。 */
        final Map<String,Wire.Target> sent = new HashMap<>();
        /** 最近通过检查的订阅报告，用于确定需扫描哪些集。 */
        Wire.ClientReport last;
        /** 保存本次建流身份，新连接从空的发送记录开始。 */
        Watch(String scope,String instance,String clientIp,StreamObserver<Wire.Target> out) { this.clientIp=clientIp; this.scope=scope; this.instance=instance; this.out=out; }
        /** 按集持久化拉取和生效状态，再根据报告中的订阅列表检查目标。 */
        public synchronized void onNext(Wire.ClientReport report) {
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
                last=report; refresh();
            } catch (Exception e) { watches.remove(this); out.onError(Status.INVALID_ARGUMENT.asRuntimeException()); }
        }
        /** 流可写时比较当前目标修订与已发送修订，新流首次扫描会重新发送目标。 */
        synchronized void refresh() {
            if (last==null || !((ServerCallStreamObserver<?>)out).isReady()) return;
            for (Wire.Subscription sub:last.getSubscriptionsList()) {
                Wire.Target t=snapshots.target(scope,sub.getDataSetId(),instance,clientIp);
                if (t!=null && !Objects.equals(sent.get(t.getDataSetId()),t)) {
                    out.onNext(t); sent.put(t.getDataSetId(),t);
                }
            }
        }
        /** 流异常时取消本机跟踪。 */
        public void onError(Throwable t) { watches.remove(this); }
        /** 上行结束时移除订阅并结束下行流。 */
        public synchronized void onCompleted() { watches.remove(this); out.onCompleted(); }
    }
}
