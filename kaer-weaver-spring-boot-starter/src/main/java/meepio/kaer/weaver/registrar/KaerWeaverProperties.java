package meepio.kaer.weaver.registrar;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kaer 服务端自动注册到 Weaver 的配置属性（前缀 {@code kaer.weaver}）。
 *
 * <p>默认关闭（{@code enabled=false}），启用后由 {@link KaerWeaverRegistrar} 在应用启动时把
 * Kaer 分发面 gRPC 地址注册为 Weaver 临时实例，并在关闭时注销与关闭会话。
 */
@ConfigurationProperties(prefix = "kaer.weaver")
public class KaerWeaverProperties {

    /** 是否启用自动注册，默认 false。 */
    private boolean enabled;
    /** Weaver Server gRPC 地址列表（host:port），启用时必填。 */
    private List<String> endpoints = new ArrayList<String>();
    /** Weaver namespace，默认 default。 */
    private String namespace = "default";
    /** Weaver 逻辑分组/别名（ServiceKey.group），默认 default。 */
    private String group = "default";
    /** Weaver cluster，默认 default。 */
    private String cluster = "default";
    /** 注册到 Weaver 的服务名，默认 kaer-server（与 kaer-discovery 默认查询服务名一致）。 */
    private String service = "kaer-server";
    /** 对外通告主机；为空时使用 kaer.grpc.host（若为 0.0.0.0 会回退本机地址）。 */
    private String host = "";
    /** 对外通告端口；<=0 时使用 kaer.grpc.port。 */
    private int port = 0;
    /** 可用区/机房标签；为空时回退 kaer.local-zone。 */
    private String zone = "";
    /** Weaver 客户端标识，默认 kaer-server。 */
    private String clientId = "kaer-server";
    /** 单次 RPC/握手超时毫秒，默认 5000。 */
    private long rpcTimeoutMs = 5000L;
    /** 注册失败时的重试间隔毫秒，默认 5000。 */
    private long retryIntervalMs = 5000L;
    /** 附加实例 metadata（写入 Weaver InstanceRegistration.metadata）。 */
    private Map<String, String> metadata = new LinkedHashMap<String, String>();

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public List<String> getEndpoints() { return endpoints; }
    public void setEndpoints(List<String> endpoints) {
        this.endpoints = endpoints == null ? new ArrayList<String>() : endpoints;
    }
    public String getNamespace() { return namespace; }
    public void setNamespace(String namespace) { this.namespace = namespace; }
    public String getGroup() { return group; }
    public void setGroup(String group) { this.group = group; }
    public String getCluster() { return cluster; }
    public void setCluster(String cluster) { this.cluster = cluster; }
    public String getService() { return service; }
    public void setService(String service) { this.service = service; }
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    public String getZone() { return zone; }
    public void setZone(String zone) { this.zone = zone; }
    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }
    public long getRpcTimeoutMs() { return rpcTimeoutMs; }
    public void setRpcTimeoutMs(long rpcTimeoutMs) { this.rpcTimeoutMs = rpcTimeoutMs; }
    public long getRetryIntervalMs() { return retryIntervalMs; }
    public void setRetryIntervalMs(long retryIntervalMs) { this.retryIntervalMs = retryIntervalMs; }
    public Map<String, String> getMetadata() { return metadata; }
    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata == null ? new LinkedHashMap<String, String>() : metadata;
    }
}
