package meepio.kaer.client;

import java.net.InetSocketAddress;
import java.util.List;

/** 客户端的端点发现扩展接口。直连实现提供固定地址，也允许其他实现逐次提供新列表。 */
@FunctionalInterface
public interface EndpointProvider {
    /** 每次连接尝试前调用；实现应返回至少一个可连接的地址。 */
    List<InetSocketAddress> endpoints();

    /** 当前客户端是否优先使用该端点。未提供机房信息时所有地址属于同一优先级。 */
    default boolean isLocal(InetSocketAddress endpoint) { return false; }
}
