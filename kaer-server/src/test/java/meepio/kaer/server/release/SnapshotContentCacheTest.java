package meepio.kaer.server.release;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import meepio.kaer.server.observability.KaerMetrics;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * 验证快照正文缓存的命中、并发合并加载、容量淘汰与缺失不缓存语义。
 *
 * <p>快照正文一旦写入数据库便不可变，缓存的核心价值是避免批量重连或批量发布时多个实例重复读取大字段。</p>
 */
public class SnapshotContentCacheTest {
    /** 构造带独立指标注册表的缓存实例，避免不同测试之间共享计数器。 */
    private static SnapshotContentCache cache(int maxEntries, long maxBytes, long ttlMillis) {
        return new SnapshotContentCache(new KaerMetrics(new SimpleMeterRegistry()),
                maxEntries, maxBytes, ttlMillis, true);
    }

    /** 同一版本的并发未命中只回源一次，其余线程复用加载结果，后续请求直接命中缓存。 */
    @Test public void mergesConcurrentLoadsAndReusesCachedContent() throws Exception {
        SnapshotContentCache cache = cache(8, 1024, 60000);
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<byte[]> first = executor.submit(() -> cache.get("scope", "orders", 11, () -> {
                loads.incrementAndGet();
                entered.countDown();
                try {
                    // 阻塞首个加载线程，确保第二个线程在加载完成前进入 single-flight 等待。
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return "v11".getBytes(StandardCharsets.UTF_8);
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Future<byte[]> second = executor.submit(() -> cache.get("scope", "orders", 11,
                    () -> {
                        loads.incrementAndGet();
                        return "unexpected".getBytes(StandardCharsets.UTF_8);
                    }));
            // 给第二个线程充足时间进入 inFlight 等待，再释放首个加载线程。
            Thread.sleep(50);
            release.countDown();
            assertArrayEquals("v11".getBytes(StandardCharsets.UTF_8), first.get(5, TimeUnit.SECONDS));
            assertArrayEquals("v11".getBytes(StandardCharsets.UTF_8), second.get(5, TimeUnit.SECONDS));
            assertEquals("并发加载应合并为一次数据库查询", 1, loads.get());

            // 加载完成后再次读取应直接命中内存缓存，不再调用加载器。
            assertArrayEquals("v11".getBytes(StandardCharsets.UTF_8),
                    cache.get("scope", "orders", 11, () -> {
                        loads.incrementAndGet();
                        return "unexpected".getBytes(StandardCharsets.UTF_8);
                    }));
            assertEquals(1, loads.get());
        } finally {
            executor.shutdownNow();
        }
    }

    /** 条目数达到上限时淘汰最久未访问的版本，最近命中的条目应保留。 */
    @Test public void evictsLeastRecentlyUsedEntryWhenCapacityReached() {
        SnapshotContentCache cache = cache(2, 1024, 60000);
        AtomicInteger loads = new AtomicInteger();
        byte[] v1 = cache.get("scope", "orders", 1, () -> {
            loads.incrementAndGet();
            return "v1".getBytes(StandardCharsets.UTF_8);
        });
        cache.get("scope", "orders", 2, () -> {
            loads.incrementAndGet();
            return "v2".getBytes(StandardCharsets.UTF_8);
        });
        assertArrayEquals("v1".getBytes(StandardCharsets.UTF_8), v1);
        // 再次命中 v1，使其成为最近访问项，此时 v2 变成最久未访问项。
        cache.get("scope", "orders", 1, () -> {
            loads.incrementAndGet();
            return "unexpected".getBytes(StandardCharsets.UTF_8);
        });
        assertEquals(2, loads.get());
        // 写入 v3 时淘汰 v2，随后读取 v2 会触发重新加载。
        cache.get("scope", "orders", 3, () -> {
            loads.incrementAndGet();
            return "v3".getBytes(StandardCharsets.UTF_8);
        });
        assertEquals(3, loads.get());
        cache.get("scope", "orders", 2, () -> {
            loads.incrementAndGet();
            return "v2-again".getBytes(StandardCharsets.UTF_8);
        });
        assertEquals(4, loads.get());
    }

    /** 数据库不存在的快照不进入缓存，避免把空结果误当成长期有效内容。 */
    @Test public void doesNotCacheMissingContent() {
        SnapshotContentCache cache = cache(8, 1024, 60000);
        AtomicInteger loads = new AtomicInteger();
        assertNull(cache.get("scope", "missing", 1, () -> {
            loads.incrementAndGet();
            return null;
        }));
        assertNull(cache.get("scope", "missing", 1, () -> {
            loads.incrementAndGet();
            return null;
        }));
        assertEquals(2, loads.get());
        assertNotNull(cache.get("scope", "missing", 1, () -> {
            loads.incrementAndGet();
            return "ready".getBytes(StandardCharsets.UTF_8);
        }));
        assertEquals(3, loads.get());
        assertNotNull(cache.get("scope", "missing", 1, () -> {
            loads.incrementAndGet();
            return "unexpected".getBytes(StandardCharsets.UTF_8);
        }));
        assertEquals(3, loads.get());
    }

    /** 超过缓存总字节上限的超大正文直接跳过缓存，但本次请求仍正常返回内容。 */
    @Test public void skipsContentLargerThanByteLimit() {
        SnapshotContentCache cache = cache(8, 4, 60000);
        AtomicInteger loads = new AtomicInteger();
        byte[] content = "12345".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(content, cache.get("scope", "orders", 1, () -> {
            loads.incrementAndGet();
            return content;
        }));
        assertArrayEquals(content, cache.get("scope", "orders", 1, () -> {
            loads.incrementAndGet();
            return content;
        }));
        assertEquals("超大正文不应被缓存", 2, loads.get());
    }

    /** 缓存条目超过 TTL 后按过期处理，下一次读取重新加载数据库。 */
    @Test public void reloadsExpiredEntry() throws Exception {
        SnapshotContentCache cache = cache(8, 1024, 10);
        AtomicInteger loads = new AtomicInteger();
        assertNotNull(cache.get("scope", "orders", 1, () -> {
            loads.incrementAndGet();
            return "v1".getBytes(StandardCharsets.UTF_8);
        }));
        Thread.sleep(50);
        assertNotNull(cache.get("scope", "orders", 1, () -> {
            loads.incrementAndGet();
            return "v1".getBytes(StandardCharsets.UTF_8);
        }));
        assertEquals(2, loads.get());
    }
}
