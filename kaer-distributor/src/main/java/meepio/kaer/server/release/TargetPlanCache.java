package meepio.kaer.server.release;

import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.TargetPlanRow;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * 按工作空间和配置集缓存当前目标计划，把分发目标计算从“每连接一次 SQL”收敛为“每配置集一次 SQL”。
 *
 * <p>失效来源有三类：
 * <ol>
 *   <li>增量扫描 target_change 时，按变更的工作空间/配置集主动失效；</li>
 *   <li>站点角色变化产生的通配变更会失效该工作空间下的全部计划；</li>
 *   <li>低频全量核对时清空本节点计划缓存，兜底漏消费变更或数据库漂移。</li>
 * </ol>
 * 另保留可配置 TTL 作为最后一道兜底，避免外部直接改库时缓存无限期陈旧。</p>
 */
@Service
public class TargetPlanCache {
    /** 读取生效计划、稳定/候选摘要和站点代次。 */
    private final ReleaseMapper releases;
    /** 记录缓存命中、加载耗时、失效数量和当前条目数。 */
    private final KaerMetrics metrics;

    /**
     * 计划缓存兜底有效期，默认五分钟。
     * 正常情况下由 target_change 实时失效；TTL 仅用于异常场景下最终收敛，小于等于 0 表示不按时长过期。
     */
    @Value("${kaer.distribution.plan-cache-ttl-ms:300000}") long ttlMillis = 300000;

    /** 第一层按 scope 隔离，第二层按 dataSetId 索引，便于工作空间级失效一次移除整组计划。 */
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> byScope = new ConcurrentHashMap<>();
    /** 当前缓存条目数的增量计数，避免每次变更失效都遍历整个缓存来刷新仪表。 */
    private final AtomicInteger entries = new AtomicInteger();

    /** 注入计划读取组件和指标采集器。 */
    public TargetPlanCache(ReleaseMapper releases, KaerMetrics metrics) {
        this.releases = releases;
        this.metrics = metrics;
    }

    /**
     * 读取配置集当前计划；缓存有效时直接复用，未命中或已过期时每个配置集只加载一次。
     *
     * <p>数据库查询在条目级锁内执行，同一配置集的并发刷新不会放大 SQL；不同配置集互不阻塞。
     * 返回 null 表示当前没有可分发目标（计划尚未产生或目标快照缺失），该结果同样会被短时缓存。</p>
     */
    public TargetPlan get(String scope, String dataSetId) {
        Entry entry = entry(scope, dataSetId);
        if (fresh(entry)) {
            metrics.planCacheHit();
            return entry.plan;
        }
        synchronized (entry) {
            // 等待加载锁期间可能已有其它线程完成加载，二次检查避免重复查询数据库。
            if (fresh(entry)) {
                metrics.planCacheHit();
                return entry.plan;
            }
            metrics.planCacheMiss();
            long start = System.nanoTime();
            try {
                TargetPlan plan = load(scope, dataSetId);
                entry.plan = plan;
                entry.loadedAt = System.currentTimeMillis();
                metrics.planCacheLoaded(System.nanoTime() - start);
                return plan;
            } catch (RuntimeException error) {
                // 加载失败不写入 loadedAt，下一轮刷新会继续重试，避免把数据库故障缓存成“无目标”。
                metrics.planCacheLoadFailed();
                throw error;
            }
        }
    }

    /** 失效单个配置集计划，收到对应 target_change 后调用。 */
    public void invalidate(String scope, String dataSetId) {
        ConcurrentHashMap<String, Entry> scopeEntries = byScope.get(scope);
        if (scopeEntries == null) return;
        if (scopeEntries.remove(dataSetId) != null) {
            metrics.planCacheInvalidated(1);
            metrics.setPlanCacheEntries(entries.decrementAndGet());
        }
        if (scopeEntries.isEmpty()) byScope.remove(scope, scopeEntries);
    }

    /** 失效整个工作空间的计划，站点代次变化产生通配变更时调用。 */
    public void invalidateScope(String scope) {
        ConcurrentHashMap<String, Entry> removed = byScope.remove(scope);
        if (removed != null && !removed.isEmpty()) {
            int count = removed.size();
            metrics.planCacheInvalidated(count);
            metrics.setPlanCacheEntries(entries.addAndGet(-count));
        }
    }

    /** 清空本节点全部计划，用于首次游标就绪和低频全量核对时强制对齐数据库。 */
    public void invalidateAll() {
        int count = Math.max(0, entries.getAndSet(0));
        byScope.clear();
        if (count > 0) metrics.planCacheInvalidated(count);
        metrics.setPlanCacheEntries(0);
    }

    /** 返回当前缓存的配置集计划数量，供指标采集。 */
    public int size() {
        int total = 0;
        for (ConcurrentHashMap<String, Entry> entries : byScope.values()) total += entries.size();
        return total;
    }

    /** 获取或创建配置集缓存条目；条目创建后固定不变，失效通过从 map 移除完成。 */
    private Entry entry(String scope, String dataSetId) {
        ConcurrentHashMap<String, Entry> scopeEntries = byScope.computeIfAbsent(scope, key -> new ConcurrentHashMap<>());
        Entry entry = scopeEntries.computeIfAbsent(dataSetId, key -> {
            entries.incrementAndGet();
            return new Entry();
        });
        metrics.setPlanCacheEntries(entries.get());
        return entry;
    }

    /** 判断条目是否在有效期内；loadedAt 为 0 表示从未成功加载。 */
    private boolean fresh(Entry entry) {
        long loadedAt = entry.loadedAt;
        if (loadedAt <= 0) return false;
        long ttl = ttlMillis;
        return ttl <= 0 || System.currentTimeMillis() - loadedAt < ttl;
    }

    /** 从数据库加载计划；仅在按 IP 灰度时额外读取冻结或当前的灰度 IP 名单。 */
    private TargetPlan load(String scope, String dataSetId) {
        TargetPlanRow row = releases.targetPlan(scope, dataSetId);
        if (row == null) return null;
        Set<String> ips = Collections.emptySet();
        if (row.candidate > 0 && row.percentage == 0) {
            List<String> addresses = "DELIVERY".equals(row.source)
                    ? releases.deliveryIps(scope, dataSetId, row.revision)
                    : releases.grayIps(scope, dataSetId, row.candidate);
            if (addresses != null && !addresses.isEmpty()) ips = new HashSet<>(addresses);
        }
        return new TargetPlan(scope, dataSetId, row, ips);
    }

    /** 单个配置集的不可变计划及加载时间；volatile 保证读取侧无锁看到完整计划引用。 */
    private static final class Entry {
        /** 最近一次成功加载的计划；null 表示当前没有可分发目标。 */
        volatile TargetPlan plan;
        /** 最近一次成功加载时间；0 表示尚未加载。 */
        volatile long loadedAt;
    }
}
