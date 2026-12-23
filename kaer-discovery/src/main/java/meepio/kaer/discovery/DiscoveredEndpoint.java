package meepio.kaer.discovery;

import java.net.InetSocketAddress;
import java.util.Objects;

/** 注册中心返回的单个服务节点，包含客户端建连地址和可选的机房标签。 */
public final class DiscoveredEndpoint {
    /** gRPC 建连使用的地址；主机名在真正建连时才解析。 */
    private final InetSocketAddress address;
    /** 节点所在机房，空串表示注册中心没有提供机房信息。 */
    private final String zone;

    /** 创建节点描述，地址必填，机房为 null 时统一视为空串。 */
    public DiscoveredEndpoint(InetSocketAddress address, String zone) {
        this.address = Objects.requireNonNull(address, "address");
        this.zone = zone == null ? "" : zone.trim();
    }

    /** 返回节点的连接地址。 */
    public InetSocketAddress address() {
        return address;
    }

    /** 返回节点所在机房；未知时为不包含任何字符的空串。 */
    public String zone() {
        return zone;
    }
}
