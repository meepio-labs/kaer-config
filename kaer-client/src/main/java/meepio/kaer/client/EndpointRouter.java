package meepio.kaer.client;

import java.net.InetSocketAddress;
import java.util.*;

/** 每个客户端独享的建连状态，仅由 Watch 的串行线程访问。时间参数为单调时钟的毫秒数。 */
final class EndpointRouter {
    private final EndpointProvider provider;
    private final EndpointLoadBalancer strategy;
    private final String instance;
    private final Map<InetSocketAddress, Failure> failures = new HashMap<>();
    /** 记录本轮已试地址，确保连续失败时能走完同机房再走异地。 */
    private final Set<InetSocketAddress> tried = new HashSet<>();
    private final List<InetSocketAddress> pending = new ArrayList<>();
    private long retryDelayMillis;

    EndpointRouter(EndpointProvider provider, EndpointLoadBalancer strategy, String instance) {
        this.provider = Objects.requireNonNull(provider);
        this.strategy = Objects.requireNonNull(strategy);
        this.instance = instance;
    }

    /** 返回下一次尝试的端点；全部冷却或发现列表为空时返回 null，并设置下次检查的延迟。 */
    InetSocketAddress next(long now) {
        Set<InetSocketAddress> discovered = new LinkedHashSet<>(provider.endpoints());
        failures.keySet().retainAll(discovered);
        tried.retainAll(discovered);
        Set<InetSocketAddress> eligible = new LinkedHashSet<>();
        long earliest = Long.MAX_VALUE;
        for (InetSocketAddress address : discovered) {
            Failure failure = failures.get(address);
            if (failure == null || failure.retryAt <= now) eligible.add(address);
            else earliest = Math.min(earliest, failure.retryAt);
        }
        if (eligible.isEmpty()) {
            retryDelayMillis = discovered.isEmpty() ? 1000 : earliest - now;
            return null;
        }
        if (tried.containsAll(eligible)) tried.clear();
        eligible.removeAll(tried);
        Set<InetSocketAddress> local = new LinkedHashSet<>();
        for (InetSocketAddress address : eligible) {
            if (provider.isLocal(address)) local.add(address);
        }
        Set<InetSocketAddress> candidates = local.isEmpty() ? eligible : local;
        // 保留同一批候选的原有顺序，使轮询按队列推进；发现或优先级变化时重新排序。
        if (!candidates.equals(new HashSet<>(pending))) {
            pending.clear();
            pending.addAll(candidates);
            strategy.order(instance,pending);
            if (pending.size() != candidates.size() || !candidates.equals(new HashSet<>(pending)))
                throw new IllegalStateException("endpoint strategy must only reorder available addresses");
        }
        InetSocketAddress address = pending.remove(0);
        tried.add(address);
        return address;
    }

    long retryDelayMillis() { return retryDelayMillis; }

    /** 客户端关闭时释放发现插件资源；直连实现没有可释放资源。 */
    void close() { EndpointProviders.close(provider); }

    /** 连续传输失败按 2、4、8、16、30 秒退避，达到上限后每隔 30 秒才可重试。 */
    void failed(InetSocketAddress address, long now) {
        Failure failure = failures.computeIfAbsent(address, ignored -> new Failure());
        failure.delayMillis = failure.delayMillis == 0 ? 2000 : Math.min(30000, failure.delayMillis * 2);
        failure.retryAt = now + failure.delayMillis;
    }

    /** 收到有效快照响应后结束故障轮次；下次断开时重新比较本地与异地端点。 */
    void healthy(InetSocketAddress address) {
        failures.remove(address);
        tried.clear();
    }

    private static final class Failure {
        long delayMillis;
        long retryAt;
    }
}
