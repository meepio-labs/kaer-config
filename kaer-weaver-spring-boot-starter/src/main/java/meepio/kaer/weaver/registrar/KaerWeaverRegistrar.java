package meepio.kaer.weaver.registrar;

import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/**
 * Kaer 分发面服务端自动注册到 Weaver 的生命周期组件。
 *
 * <p>启动时使用 Weaver Java SDK 建立临时实例会话并注册 Kaer gRPC 地址；注册失败不会阻塞 Kaer 启动，
 * 而是按 {@code kaer.weaver.retry-interval-ms} 后台重试直到成功。注册成功后由 Weaver SDK 自动心跳/
 * 断线重连补注册；停止时先尽力注销再关闭会话（Close 会立即删除临时实例）。</p>
 *
 * <p>生命周期 phase 设为 {@code Integer.MAX_VALUE - 1000}，晚于普通单例初始化（包括 Kaer Distribution
 * 的 {@code @PostConstruct} gRPC 监听启动），停止时较早执行以便在 gRPC 端口关闭前完成摘除。</p>
 */
public class KaerWeaverRegistrar implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KaerWeaverRegistrar.class);

    /** 配置属性。 */
    private final KaerWeaverProperties properties;
    /** Kaer gRPC 监听主机（用于未显式配置 kaer.weaver.host 时的通告地址推导）。 */
    private final String grpcHost;
    /** Kaer gRPC 监听端口（用于未显式配置 kaer.weaver.port 时的注册端口）。 */
    private final int grpcPort;
    /** Kaer 本地机房标签（kaer.local-zone，用于未显式配置 kaer.weaver.zone 时）。 */
    private final String localZone;

    /** 生命周期与注册状态锁。 */
    private final Object lock = new Object();
    /** 是否处于运行态（SmartLifecycle）。 */
    private volatile boolean running;
    /** 是否已注册成功。 */
    private volatile boolean registered;
    /** 是否已停止/关闭。 */
    private volatile boolean closed;
    /** Weaver SDK 客户端（首次注册尝试时惰性创建）。 */
    private WeaverClient client;
    /** 当前已注册实例键（停止时用于注销）。 */
    private InstanceKey registeredKey;
    /** 注册失败重试调度器。 */
    private ScheduledExecutorService retryExecutor;
    /** 当前重试任务句柄。 */
    private ScheduledFuture<?> retryFuture;

    /**
     * 构造注册组件并校验必填配置。
     *
     * @param properties 配置属性，不能为空
     * @param grpcHost   Kaer gRPC 监听主机
     * @param grpcPort   Kaer gRPC 监听端口
     * @param localZone  Kaer 本地机房
     */
    public KaerWeaverRegistrar(KaerWeaverProperties properties, String grpcHost, int grpcPort, String localZone) {
        if (properties == null) {
            throw new IllegalArgumentException("kaer.weaver properties must not be null");
        }
        this.properties = properties;
        this.grpcHost = grpcHost == null ? "" : grpcHost;
        this.grpcPort = grpcPort;
        this.localZone = localZone == null ? "" : localZone;
        if (normalizedEndpoints(properties.getEndpoints()).isEmpty()) {
            throw new IllegalArgumentException("kaer.weaver.endpoints must not be empty when kaer.weaver.enabled=true");
        }
    }

    /** 启动注册：首次同步尝试一次，失败后转入后台定时重试；不向容器抛出网络异常。 */
    @Override
    public void start() {
        synchronized (lock) {
            if (running || closed) {
                return;
            }
            running = true;
            retryExecutor = Executors.newSingleThreadScheduledExecutor(new ThreadFactory() {
                @Override
                public Thread newThread(Runnable runnable) {
                    Thread thread = new Thread(runnable, "kaer-weaver-registrar");
                    thread.setDaemon(true);
                    return thread;
                }
            });
        }
        tryRegister();
        synchronized (lock) {
            if (!registered && !closed && retryExecutor != null && retryFuture == null) {
                long interval = properties.getRetryIntervalMs() > 0 ? properties.getRetryIntervalMs() : 5000L;
                retryFuture = retryExecutor.scheduleWithFixedDelay(new Runnable() {
                    @Override
                    public void run() {
                        tryRegister();
                    }
                }, interval, interval, TimeUnit.MILLISECONDS);
            }
        }
    }

    /** 停止注册：取消重试、尽力注销实例并关闭 Weaver 会话；幂等。 */
    @Override
    public void stop() {
        final WeaverClient activeClient;
        final InstanceKey key;
        synchronized (lock) {
            if (!running && closed) {
                return;
            }
            running = false;
            closed = true;
            if (retryFuture != null) {
                retryFuture.cancel(false);
                retryFuture = null;
            }
            if (retryExecutor != null) {
                retryExecutor.shutdownNow();
                retryExecutor = null;
            }
            activeClient = client;
            key = registeredKey;
            client = null;
            registeredKey = null;
            registered = false;
        }
        if (activeClient != null) {
            if (key != null && activeClient.isReady()) {
                try {
                    activeClient.deregister(Collections.singletonList(key));
                } catch (RuntimeException e) {
                    log.warn("Kaer deregister from Weaver failed during shutdown: {}", e.getMessage());
                }
            }
            try {
                activeClient.close();
            } catch (RuntimeException e) {
                log.warn("Close Weaver client failed during shutdown: {}", e.getMessage());
            }
        }
    }

    /** SmartLifecycle 带回调停止：无论停止是否异常都触发回调。 */
    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            if (callback != null) {
                callback.run();
            }
        }
    }

    /** @return 是否运行中 */
    @Override
    public boolean isRunning() {
        return running;
    }

    /** @return 是否随容器自动启动 */
    @Override
    public boolean isAutoStartup() {
        return true;
    }

    /** @return 生命周期 phase（晚启动、早停止） */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1000;
    }

    /** @return 是否已成功注册（测试/诊断用） */
    public boolean isRegistered() {
        return registered;
    }

    /** 尝试建立会话并注册实例；失败记录告警等待下一次重试。 */
    private void tryRegister() {
        synchronized (lock) {
            if (closed || registered) {
                return;
            }
            try {
                if (client == null) {
                    SdkOptions options = SdkOptions.builder()
                            .endpoints(normalizedEndpoints(properties.getEndpoints()))
                            .clientId(valueOrDefault(properties.getClientId(), "kaer-server"))
                            .rpcTimeoutMs(properties.getRpcTimeoutMs() > 0 ? properties.getRpcTimeoutMs() : 5000L)
                            .build();
                    client = new WeaverClient(options);
                }
                if (!client.isReady()) {
                    client.start();
                }
                if (!client.isReady()) {
                    throw new IllegalStateException("Weaver session is not ready");
                }
                InstanceRegistration registration = buildRegistration(properties, grpcHost, grpcPort, localZone);
                List<InstanceAck> acks = client.register(Collections.singletonList(registration));
                if (acks == null || acks.isEmpty() || !acks.get(0).getAccepted()) {
                    InstanceAck ack = acks == null || acks.isEmpty() ? null : acks.get(0);
                    throw new IllegalStateException("Weaver register rejected: "
                            + (ack == null ? "empty ack" : ack.getCode() + " " + ack.getMessage()));
                }
                registeredKey = InstanceKey.newBuilder()
                        .setServiceKey(registration.getServiceKey())
                        .setHost(registration.getHost())
                        .setPort(registration.getPort())
                        .build();
                registered = true;
                if (retryFuture != null) {
                    retryFuture.cancel(false);
                    retryFuture = null;
                }
                log.info("Kaer registered to Weaver: service={}/{}/{}/{} host={} port={} zone={} session={}",
                        registration.getServiceKey().getNamespace(),
                        registration.getServiceKey().getGroup(),
                        registration.getServiceKey().getServiceName(),
                        registration.getCluster(),
                        registration.getHost(), registration.getPort(), registration.getZone(), client.sessionId());
            } catch (RuntimeException e) {
                log.warn("Kaer register to Weaver failed (will retry): {}", e.getMessage());
            }
        }
    }

    /**
     * 构造 Weaver 临时实例注册载荷（包内可见便于单元测试）。
     *
     * <p>主机/端口解析优先级：{@code kaer.weaver.host/port} → {@code kaer.grpc.host/port}；
     * 若监听主机为 {@code 0.0.0.0}/{@code ::} 则回退本机可达地址，避免把通配地址注册给客户端。</p>
     */
    static InstanceRegistration buildRegistration(KaerWeaverProperties properties, String grpcHost,
                                                  int grpcPort, String localZone) {
        String service = valueOrDefault(properties.getService(), "kaer-server");
        String namespace = valueOrDefault(properties.getNamespace(), "default");
        String group = valueOrDefault(properties.getGroup(), "default");
        String cluster = valueOrDefault(properties.getCluster(), "default");
        String host = resolveAdvertiseHost(properties.getHost(), grpcHost);
        int port = properties.getPort() > 0 ? properties.getPort() : grpcPort;
        if (port <= 0 || port > 65535) {
            throw new IllegalStateException("Kaer gRPC port is not registrable: " + port
                    + " (set kaer.weaver.port or kaer.grpc.port to a fixed port)");
        }
        String zone = valueOrDefault(properties.getZone(), localZone == null ? "" : localZone.trim());
        Map<String, String> metadata = new LinkedHashMap<String, String>();
        if (properties.getMetadata() != null) {
            for (Map.Entry<String, String> entry : properties.getMetadata().entrySet()) {
                if (entry.getKey() != null) {
                    metadata.put(entry.getKey(), entry.getValue() == null ? "" : entry.getValue());
                }
            }
        }
        return InstanceRegistration.newBuilder()
                .setServiceKey(ServiceKey.newBuilder().setNamespace(namespace).setGroup(group)
                        .setServiceName(service))
                .setHost(host)
                .setPort(port)
                .setCluster(cluster)
                .setProtocol("grpc")
                .setZone(zone)
                .putAllMetadata(metadata)
                .build();
    }

    /** 解析对外通告地址：显式 host 优先；监听通配地址时回退本机地址。 */
    private static String resolveAdvertiseHost(String configuredHost, String grpcHost) {
        String host = trimToNull(configuredHost);
        if (host == null) {
            host = trimToNull(grpcHost);
        }
        if (host == null) {
            host = "127.0.0.1";
        }
        if ("0.0.0.0".equals(host) || "::".equals(host)) {
            try {
                String local = InetAddress.getLocalHost().getHostAddress();
                return trimToNull(local) == null ? "127.0.0.1" : local;
            } catch (Exception ignored) {
                return "127.0.0.1";
            }
        }
        return host;
    }

    /** 规范化 endpoints 列表，去空白与空项。 */
    private static List<String> normalizedEndpoints(List<String> raw) {
        List<String> result = new ArrayList<String>();
        if (raw == null) {
            return result;
        }
        for (String item : raw) {
            String trimmed = trimToNull(item);
            if (trimmed != null) {
                result.add(trimmed);
            }
        }
        return result;
    }

    private static String valueOrDefault(String value, String defaultValue) {
        String trimmed = trimToNull(value);
        return trimmed == null ? defaultValue : trimmed;
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
