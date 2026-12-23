package meepio.kaer.client;

import java.net.InetSocketAddress;
import java.util.List;

/** 在每轮连接尝试开始时选择优先级，只调整候选地址顺序。首项优先，每项最多尝试一次。 */
@FunctionalInterface
public interface EndpointLoadBalancer {
    void order(String instance, List<InetSocketAddress> endpoints);
}
