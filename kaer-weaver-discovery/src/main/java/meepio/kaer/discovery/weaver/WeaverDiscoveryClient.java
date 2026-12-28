package meepio.kaer.discovery.weaver;

import com.meepio.middleware.weaver.proto.HealthStatus;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import com.meepio.middleware.weaver.sdk.view.ServiceViewSnapshot;
import meepio.kaer.client.EndpointProviderSettings;
import meepio.kaer.discovery.DiscoveredEndpoint;
import meepio.kaer.discovery.DiscoveryClient;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

/**
 * Kaer 注册中心发现插件的 Weaver 适配客户端。
 *
 * <p>通过 Kaer 现有 {@code kaer-discovery} 插件机制加载：</p>
 * <pre>
 * kaer.discovery.provider=meepio.kaer.discovery.DiscoveryEndpointProviderFactory
 * kaer.discovery.client=meepio.kaer.discovery.weaver.WeaverDiscoveryClient
 * kaer.discovery.service=kaer-server
 * kaer.discovery.weaver.endpoints=127.0.0.1:9090
 * </pre>
 *
 * <p>配置项（读取 {@link EndpointProviderSettings}，与 Kaer 普通 Java / Spring / Boot 的配置来源一致）：</p>
 * <ul>
 *   <li>{@code kaer.discovery.weaver.endpoints}：必填，Weaver Server gRPC 地址（逗号分隔）；</li>
 *   <li>{@code kaer.discovery.weaver.namespace}：Weaver namespace，默认 {@code default}；</li>
 *   <li>{@code kaer.discovery.weaver.group}：Weaver 逻辑分组/别名（ServiceKey.group），默认 {@code default}；</li>
 *   <li>{@code kaer.discovery.weaver.cluster}：可选实例集群过滤（实例属性），默认空串表示全部集群；</li>
 *   <li>{@code kaer.discovery.weaver.client-id}：Weaver 客户端标识，默认 {@code kaer-discovery-weaver}；</li>
 *   <li>{@code kaer.discovery.weaver.rpc-timeout-ms}：单次拉取超时毫秒，默认 5000。</li>
 * </ul>
 *
 * <p>语义：{@link #lookup(String)} 每次通过 Weaver Java SDK 拉取完整服务快照（内部自动处理会话、心跳与重连）；
 * Kaer {@code DiscoveryEndpointProvider} 负责后台刷新、内存不可变快照、失败保留上次结果与静态地址降级。
 * 转换时过滤 {@code enabled=false} 与 {@code health=UNHEALTHY} 的实例，并把 `zone` 映射为机房标签。</p>
 *
 * <p>线程安全：工厂通过 public 无参构造器创建实例并调用 {@link #configure(EndpointProviderSettings)}；
 * lookup 与 close 通过内部锁保护 SDK 客户端生命周期。</p>
 */
public final class WeaverDiscoveryClient implements DiscoveryClient {

    /** Weaver gRPC 地址列表配置键（逗号分隔）。 */
    public static final String ENDPOINTS_PROPERTY = "kaer.discovery.weaver.endpoints";
    /** Weaver namespace 配置键。 */
    public static final String NAMESPACE_PROPERTY = "kaer.discovery.weaver.namespace";
    /** Weaver 逻辑分组/别名配置键。 */
    public static final String GROUP_PROPERTY = "kaer.discovery.weaver.group";
    /** Weaver cluster 配置键。 */
    public static final String CLUSTER_PROPERTY = "kaer.discovery.weaver.cluster";
    /** Weaver 客户端标识配置键。 */
    public static final String CLIENT_ID_PROPERTY = "kaer.discovery.weaver.client-id";
    /** Weaver RPC 超时配置键（毫秒）。 */
    public static final String RPC_TIMEOUT_PROPERTY = "kaer.discovery.weaver.rpc-timeout-ms";

    private static final String DEFAULT_NAMESPACE = "default";
    private static final String DEFAULT_GROUP = "default";
    private static final String DEFAULT_CLIENT_ID = "kaer-discovery-weaver";
    private static final long DEFAULT_RPC_TIMEOUT_MS = 5000L;

    /** 保护配置与 SDK 客户端生命周期。 */
    private final Object lock = new Object();
    /** 规范化后的 Weaver gRPC 地址列表；configure 前为 null。 */
    private List<String> endpoints;
    /** Weaver namespace。 */
    private String namespace = DEFAULT_NAMESPACE;
    /** Weaver 逻辑分组/别名。 */
    private String group = DEFAULT_GROUP;
    /** 可选 Weaver 实例集群过滤；空串表示全部集群。 */
    private String cluster = "";
    /** Weaver 客户端标识。 */
    private String clientId = DEFAULT_CLIENT_ID;
    /** 单次 RPC/握手超时毫秒。 */
    private long rpcTimeoutMs = DEFAULT_RPC_TIMEOUT_MS;
    /** 是否已完成 configure。 */
    private boolean configured;
    /** SDK 客户端；首次 lookup 时惰性创建。 */
    private WeaverClient client;
    /** 是否已关闭。 */
    private boolean closed;

    /** 工厂反射要求的 public 无参构造器。 */
    public WeaverDiscoveryClient() {
    }

    /**
     * 注入 Kaer 部署配置并校验 Weaver 必填配置。
     *
     * @param settings 部署配置只读入口，不能为空
     * @throws IllegalArgumentException 缺少或非法的 Weaver 配置
     */
    @Override
    public void configure(EndpointProviderSettings settings) {
        if (settings == null) {
            throw new IllegalArgumentException("settings must not be null");
        }
        List<String> parsedEndpoints = parseEndpoints(settings.get(ENDPOINTS_PROPERTY));
        String ns = trimToNull(settings.get(NAMESPACE_PROPERTY));
        String groupValue = trimToNull(settings.get(GROUP_PROPERTY));
        String clusterValue = trimToNull(settings.get(CLUSTER_PROPERTY));
        String cid = trimToNull(settings.get(CLIENT_ID_PROPERTY));
        long timeout = parsePositiveLong(settings.get(RPC_TIMEOUT_PROPERTY), DEFAULT_RPC_TIMEOUT_MS, RPC_TIMEOUT_PROPERTY);
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("WeaverDiscoveryClient is closed");
            }
            this.endpoints = Collections.unmodifiableList(parsedEndpoints);
            this.namespace = ns == null ? DEFAULT_NAMESPACE : ns;
            this.group = groupValue == null ? DEFAULT_GROUP : groupValue;
            this.cluster = clusterValue == null ? "" : clusterValue;
            this.clientId = cid == null ? DEFAULT_CLIENT_ID : cid;
            this.rpcTimeoutMs = timeout;
            this.configured = true;
        }
    }

    /**
     * 查询服务当前可用的 Kaer 实例（Weaver 完整快照）。
     *
     * @param serviceName Kaer 服务名（默认 {@code kaer-server}）
     * @return 可用实例列表（按 host/port 排序；可能为空）
     * @throws Exception Weaver 连接/拉取失败或未配置时
     */
    @Override
    public List<DiscoveredEndpoint> lookup(String serviceName) throws Exception {
        String service = trimToNull(serviceName);
        if (service == null) {
            throw new IllegalArgumentException("serviceName must not be empty");
        }
        final WeaverClient activeClient;
        final String ns;
        final String grp;
        final String cl;
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("WeaverDiscoveryClient is closed");
            }
            if (!configured || endpoints == null) {
                throw new IllegalStateException("WeaverDiscoveryClient is not configured; set " + ENDPOINTS_PROPERTY);
            }
            if (client == null) {
                SdkOptions options = SdkOptions.builder()
                        .endpoints(endpoints)
                        .clientId(clientId)
                        .rpcTimeoutMs(rpcTimeoutMs)
                        .build();
                client = new WeaverClient(options);
            }
            if (!client.isReady()) {
                // start() 首次连接失败会重置启动标记，下一次刷新可再次尝试；已启动重连窗口内为幂等调用。
                client.start();
            }
            if (!client.isReady()) {
                throw new IllegalStateException("Weaver session is not ready");
            }
            activeClient = client;
            ns = namespace;
            grp = group;
            cl = cluster;
        }
        ServiceKey key = ServiceKey.newBuilder()
                .setNamespace(ns)
                .setGroup(grp)
                .setServiceName(service)
                .build();
        ServiceViewSnapshot snapshot = activeClient.fetchServiceSnapshot(key);
        return toDiscoveredEndpoints(snapshot.instances(), cl);
    }

    /** 关闭底层 Weaver 客户端；幂等。 */
    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            if (client != null) {
                try {
                    client.close();
                } catch (RuntimeException ignored) {
                    // 关闭阶段尽力释放，异常不再向上传播。
                }
                client = null;
            }
        }
    }

    /**
     * 把 Weaver 客户端视图实例转换为 Kaer 发现端点。
     *
     * <p>过滤 {@code enabled=false} 与 {@code health=UNHEALTHY}；使用未解析的 InetSocketAddress，
     * 将 DNS 解析推迟到客户端真正建连时（与 Kaer DiscoveredEndpoint 约定一致）；按 host/port/zone 排序保证输出稳定。</p>
     */
    static List<DiscoveredEndpoint> toDiscoveredEndpoints(List<InstanceView> views) {
        return toDiscoveredEndpoints(views, "");
    }

    /**
     * 把 Weaver 客户端视图实例转换为 Kaer 发现端点，并可按实例 cluster 做可选过滤。
     *
     * @param views         实例视图列表，可为 null
     * @param clusterFilter 可选集群过滤；null/空串表示不过滤
     * @return 过滤、排序后的发现端点列表
     */
    static List<DiscoveredEndpoint> toDiscoveredEndpoints(List<InstanceView> views, String clusterFilter) {
        List<DiscoveredEndpoint> result = new ArrayList<DiscoveredEndpoint>();
        if (views == null) {
            return result;
        }
        String filter = clusterFilter == null ? "" : clusterFilter.trim();
        for (InstanceView view : views) {
            if (view == null || !view.getEnabled() || view.getHealth() == HealthStatus.UNHEALTHY) {
                continue;
            }
            if (!filter.isEmpty() && !filter.equals(view.getCluster())) {
                continue;
            }
            InstanceKey key = view.getKey();
            if (key == null || key.getHost().trim().isEmpty() || key.getPort() <= 0) {
                continue;
            }
            String zone = view.getZone() == null ? "" : view.getZone().trim();
            result.add(new DiscoveredEndpoint(
                    InetSocketAddress.createUnresolved(key.getHost().trim(), key.getPort()), zone));
        }
        Collections.sort(result, new Comparator<DiscoveredEndpoint>() {
            @Override
            public int compare(DiscoveredEndpoint left, DiscoveredEndpoint right) {
                int cmp = left.address().getHostString().compareTo(right.address().getHostString());
                if (cmp != 0) {
                    return cmp;
                }
                cmp = Integer.compare(left.address().getPort(), right.address().getPort());
                if (cmp != 0) {
                    return cmp;
                }
                return left.zone().compareTo(right.zone());
            }
        });
        return result;
    }

    /** 解析逗号分隔的 Weaver 地址；缺失或为空立即 fail-fast。 */
    private static List<String> parseEndpoints(String raw) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            throw new IllegalArgumentException("Missing " + ENDPOINTS_PROPERTY);
        }
        List<String> result = new ArrayList<String>();
        for (String part : trimmed.split(",")) {
            String item = trimToNull(part);
            if (item != null) {
                result.add(item);
            }
        }
        if (result.isEmpty()) {
            throw new IllegalArgumentException("Invalid " + ENDPOINTS_PROPERTY + ": " + raw);
        }
        return result;
    }

    /** 解析正整数配置；缺失使用默认值，非法抛 IllegalArgumentException。 */
    private static long parsePositiveLong(String raw, long defaultValue, String key) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return defaultValue;
        }
        try {
            long value = Long.parseLong(trimmed);
            if (value <= 0L) {
                throw new IllegalArgumentException(key + " must be positive: " + raw);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + key + ": " + raw, e);
        }
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
