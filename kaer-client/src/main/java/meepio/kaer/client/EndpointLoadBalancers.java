package meepio.kaer.client;

import meepio.kaer.protocol.Rpc;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/** 内置的连接级均衡策略。每个客户端单独创建，避免多个客户端从相同的轮询位置启动。 */
public final class EndpointLoadBalancers {
    /** 保存工厂，以便每个客户端拥有自己的轮询起点。 */
    private static final Map<String, Supplier<EndpointLoadBalancer>> FACTORIES;

    static {
        Map<String, Supplier<EndpointLoadBalancer>> factories = new LinkedHashMap<>();
        factories.put("random", EndpointLoadBalancers::random);
        factories.put("round-robin", EndpointLoadBalancers::roundRobin);
        factories.put("consistent-hash", EndpointLoadBalancers::consistentHash);
        FACTORIES = Collections.unmodifiableMap(factories);
    }

    private EndpointLoadBalancers() {}

    /** 将 Spring 等外部配置中的策略名称解析为当前客户端的策略实例。 */
    public static EndpointLoadBalancer named(String name) {
        Supplier<EndpointLoadBalancer> factory = FACTORIES.get(name);
        if (factory == null) {
            throw new IllegalArgumentException("Unknown kaer.load-balancer: " + name
                    + " (expected one of " + FACTORIES.keySet() + ")");
        }
        return factory.get();
    }

    /** 每轮尝试开始时重新打乱地址顺序。 */
    public static EndpointLoadBalancer random() {
        return (instance, addresses) -> Collections.shuffle(addresses, ThreadLocalRandom.current());
    }

    /** 客户端独立选择起点，KaerClient 在重连时依次消费排序后的地址。 */
    public static EndpointLoadBalancer roundRobin() {
        final int start = ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE);
        return (instance, addresses) -> {
            if (!addresses.isEmpty()) {
                Collections.rotate(addresses, -(start % addresses.size()));
            }
        };
    }

    /** 相同实例标识与候选节点集合产生稳定的节点优先级。 */
    public static EndpointLoadBalancer consistentHash() {
        return EndpointLoadBalancers::rankByInstance;
    }

    /** Rendezvous hashing：对实例与各端点的组合分别打分，首选最高分，故障时按分数递减尝试。 */
    private static void rankByInstance(String instance,List<InetSocketAddress> addresses) {
        Map<InetSocketAddress,String> scores = new HashMap<>();
        for (InetSocketAddress address : addresses) {
            String key = instance + "/" + address.getHostString().toLowerCase(Locale.ROOT) + "/" + address.getPort();
            scores.put(address,Rpc.digest(key.getBytes(StandardCharsets.UTF_8)));
        }
        addresses.sort((a,b) -> scores.get(b).compareTo(scores.get(a)));
    }
}
