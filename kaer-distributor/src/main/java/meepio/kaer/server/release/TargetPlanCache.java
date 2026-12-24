package meepio.kaer.server.release;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;

import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.TargetPlanRow;

import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * 按工作空间和配置集缓存当前目标计划，把分发目标计算从“每请求一次 SQL”收敛为“每配置集一次 SQL”。
 *
 * <p>缓存同时服务于两条链路：</p>
 * <ol>
 *   <li>Watch 下行：为在线连接计算当前应下发的目标版本；</li>
 *   <li>GetSnapshot：校验客户端请求的目标仍是本节点认可的目标版本，避免每次拉取正文都回源查询数据库。</li>
 * </ol>
 *
 * <p>底层采用 Caffeine 有界本地缓存，利用其按 key 原子加载能力实现 single-flight：同一配置集并发未命中时
 * 只执行一次数据库查询，其余线程等待并复用结果。缓存条目携带加载开始前捕获的失效版本，若数据库加载
 * 期间发生单配置集、工作空间或全量失效，旧结果会被条件删除并重新加载，避免失效之后又把旧计划写回缓存。</p>
 *
 * <p>失效来源有三类：</p>
 * <ol>
 *   <li>增量扫描 target_change 时，按变更的工作空间/配置集主动失效；</li>
 *   <li>站点角色变化产生的通配变更会失效该工作空间下的全部计划；</li>
 *   <li>低频全量核对时清空本节点计划缓存，兜底漏消费变更或数据库漂移。</li>
 * </ol>
 * 另保留可配置 TTL 和最大条目数作为最后一道兜底，避免外部直接改库时缓存无限期陈旧，也避免配置集
 * 数量持续增长导致本地堆内存失控。
 */
@Service
public class TargetPlanCache {
    /** 单次读取遇到并发失效时的最大重新加载次数，避免持续变更下无界阻塞分发线程。 */
    private static final int MAX_FENCED_RELOADS = 3;
    /** 作用域和配置集失效版本使用固定数量分片，既隔离大部分无关配置集，又避免版本表随配置集数量无限增长。 */
    private static final int VERSION_STRIPES = 256;

    /** 读取生效计划、稳定/候选摘要和站点代次。 */
    private final ReleaseMapper releases;
    /** 记录缓存命中、加载耗时、失效数量和当前条目数。 */
    private final KaerMetrics metrics;
    /** 全量失效版本，用于阻止失效前开始的加载结果在失效后重新进入缓存。 */
    private final AtomicLong invalidateAllVersion = new AtomicLong();
    /** 按工作空间分片记录的失效版本，阻止整工作空间失效期间的在途加载回写旧结果。 */
    private final AtomicLongArray scopeVersions = new AtomicLongArray(VERSION_STRIPES);
    /** 按配置集键分片记录的失效版本，阻止单配置集失效期间的在途加载回写旧结果。 */
    private final AtomicLongArray keyVersions = new AtomicLongArray(VERSION_STRIPES);

    /**
     * 计划缓存兜底有效期，默认五分钟。
     * 正常情况下由 target_change 实时失效；TTL 仅用于异常场景下最终收敛，小于等于 0 表示不按时长过期。
     */
    @Value("${kaer.distribution.plan-cache-ttl-ms:300000}") long ttlMillis = 300000;

    /** 计划缓存最大条目数，默认 4096；配置非法时回退到默认值，防止 Caffeine 因非正容量拒绝构建。 */
    @Value("${kaer.distribution.plan-cache-max-entries:4096}") int maxEntries = 4096;

    /**
     * 实际 Caffeine 缓存实例。
     *
     * <p>字段由 Spring 注入完成后才首次构建缓存，因此这里延迟创建；使用 volatile 保证多个分发线程
     * 看到同一个已构建实例。缓存键为 scope + dataSetId，值为携带失效版本的待分发目标计划。</p>
     */
    private volatile Cache<PlanKey, VersionedPlan> cache;

    /** 注入计划读取组件和指标采集器。 */
    public TargetPlanCache(ReleaseMapper releases, KaerMetrics metrics) {
        this.releases = releases;
        this.metrics = metrics;
    }

    /**
     * 读取配置集当前计划；缓存有效时直接复用，未命中或已过期时每个配置集只加载一次。
     *
     * <p>Caffeine 的 {@code get(key, mappingFunction)} 对同一 key 的并发未命中只会执行一次加载函数，
     * 其余等待线程复用首个线程的结果，等价于原实现的条目级 single-flight。返回 null 表示当前没有可分发
     * 目标（计划尚未产生或目标快照缺失），该结果通过 Optional.empty() 同样会被短时缓存。</p>
     */
    public TargetPlan get(String scope, String dataSetId) {
        Cache<PlanKey, VersionedPlan> current = cache();
        PlanKey key = new PlanKey(scope, dataSetId);
        int scopeStripe = stripeOf(scope.hashCode());
        int keyStripe = stripeOf(key.hashCode());
        try {
            for (int attempt = 0; ; attempt++) {
                // 快速路径：命中且加载期间没有发生相关失效时直接复用，不进入加载函数。
                VersionedPlan cached = current.getIfPresent(key);
                if (cached != null) {
                    if (cached.isCurrent(invalidateAllVersion, scopeVersions, keyVersions, scopeStripe, keyStripe)) {
                        metrics.planCacheHit();
                        return cached.plan.orElse(null);
                    }
                    // 条件删除只移除本次看到的旧条目，避免误删其它线程刚写入的新版本。
                    current.asMap().remove(key, cached);
                }

                // 标记本次调用是否真正执行了加载函数。若其它线程已经完成同一 key 的加载，本线程只计入命中。
                AtomicBoolean mapped = new AtomicBoolean();
                VersionedPlan value = current.get(key, ignored -> {
                    long all = invalidateAllVersion.get();
                    long scopeVersion = scopeVersions.get(scopeStripe);
                    long keyVersion = keyVersions.get(keyStripe);
                    mapped.set(true);
                    Optional<TargetPlan> plan = loadAndRecord(scope, dataSetId);
                    return new VersionedPlan(plan, all, scopeVersion, keyVersion);
                });

                if (value.isCurrent(invalidateAllVersion, scopeVersions, keyVersions, scopeStripe, keyStripe)) {
                    if (!mapped.get()) {
                        metrics.planCacheHit();
                    }
                    return value.plan.orElse(null);
                }

                // 加载期间已经发生失效：移除旧结果，再尝试加载最新计划。
                current.asMap().remove(key, value);
                if (attempt >= MAX_FENCED_RELOADS) {
                    // 持续变更下避免分发线程无界重载；旧结果已移出缓存，本次直接返回且不保留。
                    return value.plan.orElse(null);
                }
            }
        } finally {
            // 查询、加载和偶然淘汰都可能改变条目数，这里统一同步仪表，避免额外遍历整个缓存。
            metrics.setPlanCacheEntries(current.estimatedSize());
        }
    }

    /** 失效单个配置集计划，收到对应 target_change 后调用。 */
    public void invalidate(String scope, String dataSetId) {
        PlanKey key = new PlanKey(scope, dataSetId);
        keyVersions.incrementAndGet(stripeOf(key.hashCode()));
        Cache<PlanKey, VersionedPlan> current = cache;
        if (current == null) return;
        if (current.asMap().remove(key) != null) {
            metrics.planCacheInvalidated(1);
            metrics.setPlanCacheEntries(current.estimatedSize());
        }
    }

    /** 失效整个工作空间的计划，站点代次变化产生通配变更时调用。 */
    public void invalidateScope(String scope) {
        scopeVersions.incrementAndGet(stripeOf(scope.hashCode()));
        Cache<PlanKey, VersionedPlan> current = cache;
        if (current == null) return;
        int removed = 0;
        Iterator<PlanKey> iterator = current.asMap().keySet().iterator();
        while (iterator.hasNext()) {
            PlanKey key = iterator.next();
            if (scope.equals(key.scope)) {
                iterator.remove();
                removed++;
            }
        }
        if (removed > 0) {
            metrics.planCacheInvalidated(removed);
            metrics.setPlanCacheEntries(current.estimatedSize());
        }
    }

    /** 清空本节点全部计划，用于首次游标就绪和低频全量核对时强制对齐数据库。 */
    public void invalidateAll() {
        invalidateAllVersion.incrementAndGet();
        Cache<PlanKey, VersionedPlan> current = cache;
        if (current == null) {
            metrics.setPlanCacheEntries(0);
            return;
        }
        int count = (int) Math.min(Integer.MAX_VALUE, current.estimatedSize());
        current.invalidateAll();
        current.cleanUp();
        if (count > 0) metrics.planCacheInvalidated(count);
        metrics.setPlanCacheEntries(current.estimatedSize());
    }

    /** 返回当前缓存的配置集计划数量，供指标采集和排障使用。 */
    public int size() {
        Cache<PlanKey, VersionedPlan> current = cache;
        if (current == null) return 0;
        current.cleanUp();
        return (int) Math.min(Integer.MAX_VALUE, current.estimatedSize());
    }

    /**
     * 首次访问时按当前配置创建 Caffeine 缓存。
     *
     * <p>使用双重检查加锁保证只创建一次；移除监听器同步刷新条目仪表，使过期或容量淘汰也能及时反映。
     * 监听器内部只读取原子计数，不访问数据库或业务锁，避免在缓存写路径上引入额外阻塞。</p>
     */
    private Cache<PlanKey, VersionedPlan> cache() {
        Cache<PlanKey, VersionedPlan> current = cache;
        if (current != null) return current;
        synchronized (this) {
            current = cache;
            if (current != null) return current;
            long ttl = ttlMillis;
            int size = maxEntries > 0 ? maxEntries : 4096;
            Caffeine<Object, Object> builder = Caffeine.newBuilder()
                    .maximumSize(size)
                    // 使用同步执行器，让移除监听器在写路径内直接刷新仪表，不额外创建公共池任务。
                    .executor(Runnable::run);
            if (ttl > 0) builder.expireAfterWrite(ttl, TimeUnit.MILLISECONDS);
            Cache<PlanKey, VersionedPlan> built = builder
                    .removalListener((PlanKey key, VersionedPlan value, RemovalCause cause) -> {
                        Cache<PlanKey, VersionedPlan> active = cache;
                        if (active != null) metrics.setPlanCacheEntries(active.estimatedSize());
                    })
                    .build();
            cache = built;
            return built;
        }
    }

    /** 将任意哈希收敛到固定分片范围，负哈希与整数最小值都能安全落到有效下标。 */
    private static int stripeOf(int hash) {
        return Math.floorMod(hash, VERSION_STRIPES);
    }

    /** 执行一次真正的数据库加载，并在同一处记录未命中、加载耗时和失败次数。 */
    private Optional<TargetPlan> loadAndRecord(String scope, String dataSetId) {
        metrics.planCacheMiss();
        long start = System.nanoTime();
        try {
            TargetPlan plan = load(scope, dataSetId);
            metrics.planCacheLoaded(System.nanoTime() - start);
            return Optional.ofNullable(plan);
        } catch (RuntimeException error) {
            // 加载失败时不写缓存，Caffeine 会放弃本次计算；下一次请求会继续重试，避免把数据库故障缓存成“无目标”。
            metrics.planCacheLoadFailed();
            throw error;
        }
    }

    /** 从数据库加载计划；仅在按 IP 灰度时额外读取冻结或当前的灰度 IP 名单。 */
    private TargetPlan load(String scope, String dataSetId) {
        TargetPlanRow row = releases.targetPlan(scope, dataSetId);
        if (row == null) return null;
        Set<String> ips = Collections.emptySet();
        // 撤销计划固定投递墓碑，与灰度名单无关，不再额外查询候选名单。
        if (!row.revoked && row.candidate > 0 && row.percentage == 0) {
            List<String> addresses = "DELIVERY".equals(row.source)
                    ? releases.deliveryIps(scope, dataSetId, row.revision)
                    : releases.grayIps(scope, dataSetId, row.candidate);
            if (addresses != null && !addresses.isEmpty()) ips = new HashSet<>(addresses);
        }
        return new TargetPlan(scope, dataSetId, row, ips);
    }

    /** 缓存键由工作空间与配置集组成，二者共同唯一确定一条目标计划。 */
    private static final class PlanKey {
        /** 授权隔离范围，同时也是缓存按工作空间批量失效的匹配条件。 */
        final String scope;
        /** 配置集标识。 */
        final String dataSetId;

        PlanKey(String scope, String dataSetId) {
            this.scope = scope;
            this.dataSetId = dataSetId;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) return true;
            if (!(other instanceof PlanKey)) return false;
            PlanKey key = (PlanKey) other;
            return Objects.equals(scope, key.scope) && Objects.equals(dataSetId, key.dataSetId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(scope, dataSetId);
        }
    }

    /** 缓存计划及其加载开始前捕获的失效版本，用于识别加载期间已经发生失效的旧结果。 */
    private static final class VersionedPlan {
        /** Caffeine 不缓存 null，空计划也通过 Optional 缓存，避免无目标配置集反复穿透数据库。 */
        final Optional<TargetPlan> plan;
        /** 加载开始前的全量失效版本。 */
        final long allVersion;
        /** 加载开始前的工作空间分片失效版本。 */
        final long scopeVersion;
        /** 加载开始前的配置集分片失效版本。 */
        final long keyVersion;

        VersionedPlan(Optional<TargetPlan> plan, long allVersion, long scopeVersion, long keyVersion) {
            this.plan = plan;
            this.allVersion = allVersion;
            this.scopeVersion = scopeVersion;
            this.keyVersion = keyVersion;
        }

        /** 只有全局、工作空间和配置集三个维度都未发生变化时，加载结果才允许保留在缓存中。 */
        boolean isCurrent(AtomicLong allVersions, AtomicLongArray scopeVersions, AtomicLongArray keyVersions,
                          int scopeStripe, int keyStripe) {
            return allVersion == allVersions.get()
                    && scopeVersion == scopeVersions.get(scopeStripe)
                    && keyVersion == keyVersions.get(keyStripe);
        }
    }
}
