package meepio.kaer.server.release;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.TargetPlanRow;

import java.lang.reflect.Proxy;
import java.util.Collections;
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
}
