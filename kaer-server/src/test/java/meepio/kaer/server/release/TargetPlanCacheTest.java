package meepio.kaer.server.release;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.TargetPlanRow;

import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;
import static org.junit.Assert.*;

/** 验证目标计划缓存按配置集共享数据库查询，并能按工作空间、配置集和全量失效。 */
public class TargetPlanCacheTest {
    /** 记录测试替身被调用的次数以及当前返回的计划行。 */
    private static final class Fixture {
        final AtomicInteger planCalls = new AtomicInteger();
        final AtomicInteger deliveryIpCalls = new AtomicInteger();
        final AtomicInteger grayIpCalls = new AtomicInteger();
        final AtomicReference<TargetPlanRow> row = new AtomicReference<>();
        /** 非空时模拟数据库查询异常，用于验证失败结果不会进入缓存。 */
        final AtomicReference<RuntimeException> failure = new AtomicReference<>();
    }

    /** 用动态代理实现 ReleaseMapper，只响应本测试关注的目标计划相关查询。 */
    private static ReleaseMapper mapper(Fixture fixture) {
        return (ReleaseMapper) Proxy.newProxyInstance(
                ReleaseMapper.class.getClassLoader(),
                new Class<?>[]{ReleaseMapper.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "targetPlan":
                            fixture.planCalls.incrementAndGet();
                            if (fixture.failure.get() != null) throw fixture.failure.get();
                            return fixture.row.get();
                        case "deliveryIps":
                            fixture.deliveryIpCalls.incrementAndGet();
                            return Collections.singletonList("127.0.0.1");
                        case "grayIps":
                            fixture.grayIpCalls.incrementAndGet();
                            return Collections.singletonList("127.0.0.2");
                        default:
                            return defaultValue(method.getReturnType());
                    }
                });
    }

    /** 为未使用的方法返回类型提供一个安全的默认值，保持代理实现简洁。 */
    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) return null;
        if (type == boolean.class) return false;
        if (type == long.class) return 0L;
        if (type == int.class) return 0;
        if (type == double.class) return 0D;
        return 0;
    }

    /** 测试用的失效动作，用于对单配置集、工作空间和全量三类失效复用同一竞态场景。 */
    @FunctionalInterface
    private interface Invalidator {
        void apply(TargetPlanCache cache);
    }

    /** 构造一条本地配置计划，候选版本使用 gray_ip 名单。 */
    private static TargetPlanRow configRow() {
        TargetPlanRow row = new TargetPlanRow();
        row.source = "CONFIG";
        row.revision = 4;
        row.stable = 10;
        row.candidate = 11;
        row.percentage = 0;
        row.generation = 1;
        row.stableDigest = "s10";
        row.candidateDigest = "s11";
        return row;
    }

    /** 同一配置集的多个连接只触发一次计划查询，失效后重新加载。 */
    @Test public void sharesPlanAndReloadsAfterInvalidation() {
        Fixture fixture = new Fixture();
        fixture.row.set(configRow());
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(new SimpleMeterRegistry()));
        TargetPlan first = cache.get("a/orders/prod", "orders");
        TargetPlan second = cache.get("a/orders/prod", "orders");
        assertSame(first, second);
        assertEquals(1, fixture.planCalls.get());
        assertEquals(1, fixture.grayIpCalls.get());
        cache.invalidate("a/orders/prod", "orders");
        assertNotSame(first, cache.get("a/orders/prod", "orders"));
        assertEquals(2, fixture.planCalls.get());
        cache.invalidateScope("a/orders/prod");
        assertNotNull(cache.get("a/orders/prod", "orders"));
        assertEquals(3, fixture.planCalls.get());
        cache.invalidateAll();
        assertNotNull(cache.get("a/orders/prod", "orders"));
        assertEquals(4, fixture.planCalls.get());
    }

    /** 交付计划使用冻结的 delivery_ip，且空计划结果也会被缓存避免重复回源。 */
    @Test public void deliveryPlanUsesFrozenIpsAndCachesNullPlan() {
        Fixture fixture = new Fixture();
        TargetPlanRow row = configRow();
        row.source = "DELIVERY";
        fixture.row.set(row);
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(new SimpleMeterRegistry()));
        TargetPlan plan = cache.get("a/orders/prod", "orders");
        assertNotNull(plan);
        assertEquals(11L, plan.target("i", "127.0.0.1").getVersion());
        assertEquals(1, fixture.deliveryIpCalls.get());
        assertEquals(0, fixture.grayIpCalls.get());

        fixture.row.set(null);
        assertNull(cache.get("a/orders/prod", "missing"));
        assertNull(cache.get("a/orders/prod", "missing"));
        assertEquals(2, fixture.planCalls.get());
    }

    /** 同一配置集并发未命中时只执行一次数据库加载，其余线程复用首次加载结果。 */
    @Test public void concurrentMissesShareSingleDatabaseLoad() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TargetPlanRow row = configRow();
        ReleaseMapper blockingMapper = (ReleaseMapper) Proxy.newProxyInstance(
                ReleaseMapper.class.getClassLoader(),
                new Class<?>[]{ReleaseMapper.class},
                (proxy, method, args) -> {
                    if ("targetPlan".equals(method.getName())) {
                        calls.incrementAndGet();
                        entered.countDown();
                        release.await(5, TimeUnit.SECONDS);
                        return row;
                    }
                    if ("grayIps".equals(method.getName())) return Collections.emptyList();
                    return defaultValue(method.getReturnType());
                });
        TargetPlanCache cache = new TargetPlanCache(blockingMapper, new KaerMetrics(new SimpleMeterRegistry()));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<TargetPlan> first = pool.submit(() -> cache.get("a/orders/prod", "orders"));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Future<TargetPlan> second = pool.submit(() -> cache.get("a/orders/prod", "orders"));
            // 给第二个线程时间进入同一个 key 的等待队列，再释放首个数据库加载。
            Thread.sleep(100L);
            release.countDown();
            assertSame(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /** 单配置集失效发生在旧加载期间时，旧结果不得回写缓存，读取应拿到失效后的新计划。 */
    @Test public void invalidationDuringLoadDiscardsStalePlan() throws Exception {
        assertInvalidationDuringLoadReturnsFreshPlan(cache -> cache.invalidate("a/orders/prod", "orders"));
    }

    /** 整工作空间失效发生在旧加载期间时，旧计划同样不得覆盖工作空间内配置集的新结果。 */
    @Test public void scopeInvalidationDuringLoadDiscardsStalePlan() throws Exception {
        assertInvalidationDuringLoadReturnsFreshPlan(cache -> cache.invalidateScope("a/orders/prod"));
    }

    /** 全量失效发生在旧加载期间时，旧计划不得在清空之后重新进入缓存。 */
    @Test public void fullInvalidationDuringLoadDiscardsStalePlan() throws Exception {
        assertInvalidationDuringLoadReturnsFreshPlan(TargetPlanCache::invalidateAll);
    }

    /** 模拟数据库旧查询尚未返回期间发生失效，验证旧结果被条件删除并重新加载最新计划。 */
    private void assertInvalidationDuringLoadReturnsFreshPlan(Invalidator invalidator) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<TargetPlanRow> currentRow = new AtomicReference<>(configRow());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ReleaseMapper blockingMapper = (ReleaseMapper) Proxy.newProxyInstance(
                ReleaseMapper.class.getClassLoader(),
                new Class<?>[]{ReleaseMapper.class},
                (proxy, method, args) -> {
                    if ("targetPlan".equals(method.getName())) {
                        int call = calls.incrementAndGet();
                        // 第一次查询在更新前读到旧行，模拟数据库查询结果返回时失效已经发生。
                        TargetPlanRow snapshot = currentRow.get();
                        if (call == 1) {
                            entered.countDown();
                            release.await(5, TimeUnit.SECONDS);
                        }
                        return snapshot;
                    }
                    if ("grayIps".equals(method.getName())) return Collections.emptyList();
                    return defaultValue(method.getReturnType());
                });
        TargetPlanCache cache = new TargetPlanCache(blockingMapper, new KaerMetrics(new SimpleMeterRegistry()));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<TargetPlan> first = pool.submit(() -> cache.get("a/orders/prod", "orders"));
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            TargetPlanRow updated = configRow();
            updated.revision = 5;
            currentRow.set(updated);

            CountDownLatch invalidationStarted = new CountDownLatch(1);
            Future<?> invalidating = pool.submit(() -> {
                invalidationStarted.countDown();
                invalidator.apply(cache);
            });
            assertTrue(invalidationStarted.await(5, TimeUnit.SECONDS));
            // 给失效线程时间先递增版本；旧加载尚未释放，之后返回的旧行不能再被缓存接受。
            Thread.sleep(100L);
            release.countDown();

            TargetPlan plan = first.get(5, TimeUnit.SECONDS);
            invalidating.get(5, TimeUnit.SECONDS);
            assertNotNull(plan);
            assertEquals(5L, plan.revision);
            assertEquals(2, calls.get());

            // 重新加载的新计划已进入缓存，后续读取不再回源数据库。
            assertSame(plan, cache.get("a/orders/prod", "orders"));
            assertEquals(2, calls.get());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /** 空计划同样使用 Caffeine 缓存，主动失效后应重新查询数据库并拿到新计划。 */
    @Test public void emptyPlanIsReloadedAfterInvalidation() {
        Fixture fixture = new Fixture();
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(new SimpleMeterRegistry()));
        assertNull(cache.get("a/orders/prod", "orders"));
        assertNull(cache.get("a/orders/prod", "orders"));
        assertEquals(1, fixture.planCalls.get());

        fixture.row.set(configRow());
        cache.invalidate("a/orders/prod", "orders");
        assertNotNull(cache.get("a/orders/prod", "orders"));
        assertEquals(2, fixture.planCalls.get());
    }

    /** 计划缓存超过配置的最大条目数后会自动淘汰，避免配置集持续增长导致本地堆内存失控。 */
    @Test public void cacheHonorsMaximumEntryBound() {
        Fixture fixture = new Fixture();
        fixture.row.set(configRow());
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(new SimpleMeterRegistry()));
        cache.maxEntries = 2;
        cache.get("a/orders/prod", "first");
        cache.get("a/orders/prod", "second");
        cache.get("a/orders/prod", "third");
        assertTrue(cache.size() <= 2);
    }

    /** 计划缓存超过 TTL 后自动过期，下一次读取会重新回源数据库。 */
    @Test public void cacheHonorsTtl() throws Exception {
        Fixture fixture = new Fixture();
        fixture.row.set(configRow());
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(new SimpleMeterRegistry()));
        cache.ttlMillis = 30L;
        assertNotNull(cache.get("a/orders/prod", "orders"));
        assertEquals(1, fixture.planCalls.get());
        Thread.sleep(120L);
        assertNotNull(cache.get("a/orders/prod", "orders"));
        assertEquals(2, fixture.planCalls.get());
    }

    /**
     * 数据库瞬时故障时目标计划加载必须直接失败且不写入缓存，恢复后的下一次读取要重新查询并成功缓存。
     *
     * <p>如果把异常或“无计划”写入 Caffeine，故障期间所有连接都会被当作没有配置，恢复后还会继续命中错误结果。</p>
     */
    @Test public void loadFailureIsNotCachedAndRecoversAfterDatabaseReturns() {
        Fixture fixture = new Fixture();
        fixture.failure.set(new IllegalStateException("database unavailable"));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(registry));

        try {
            cache.get("a/orders/prod", "orders");
            fail("Expected database failure");
        } catch (IllegalStateException expected) {
            // 故障原样向上抛出，由分发层保留 pending 并等待重试。
        }
        assertEquals(1, fixture.planCalls.get());
        assertEquals(1.0, registry.get("kaer.distribution.plan.cache.load.failures").counter().count(), 0.0);
        assertEquals(0.0, registry.get("kaer.distribution.plan.cache.loads").counter().count(), 0.0);

        fixture.failure.set(null);
        fixture.row.set(configRow());
        TargetPlan recovered = cache.get("a/orders/prod", "orders");
        assertNotNull(recovered);
        assertEquals(2, fixture.planCalls.get());
        assertEquals(1.0, registry.get("kaer.distribution.plan.cache.loads").counter().count(), 0.0);

        // 恢复后缓存生效，同一配置集继续共享同一份计划对象。
        assertSame(recovered, cache.get("a/orders/prod", "orders"));
        assertEquals(2, fixture.planCalls.get());
        assertEquals(1.0, registry.get("kaer.distribution.plan.cache.hits").counter().count(), 0.0);
    }

    /** 数据库查询返回的撤销标记必须透传到缓存计划，并让所有实例读取到墓碑目标。 */
    @Test public void cachesRevokedPlanFlag() {
        Fixture fixture = new Fixture();
        TargetPlanRow row = configRow();
        row.revoked = true;
        fixture.row.set(row);
        TargetPlanCache cache = new TargetPlanCache(mapper(fixture), new KaerMetrics(new SimpleMeterRegistry()));
        TargetPlan plan = cache.get("a/orders/prod", "orders");
        assertTrue(plan.revoked);
        Wire.Target target = plan.target("instance-a", "127.0.0.1");
        assertTrue(target.getRevoked());
        assertEquals(0L, target.getVersion());
        assertEquals(4L, target.getRevision());
        assertEquals(0, fixture.grayIpCalls.get());
    }
}
