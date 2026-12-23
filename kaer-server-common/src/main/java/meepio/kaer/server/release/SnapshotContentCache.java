package meepio.kaer.server.release;

import meepio.kaer.server.observability.KaerMetrics;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

/**
 * 快照正文内存缓存。
 *
 * <p>快照一旦写入数据库就不可变，同一个 scope、配置集和内容版本的正文不会变化，因此非常适合缓存。
 * 缓存解决两个问题：</p>
 * <ol>
 *   <li>批量重连、批量发布后大量实例同时拉取同一版本时，避免每次 GetSnapshot 都回表读取大字段；</li>
 *   <li>同一版本的并发未命中通过 single-flight 合并为一次数据库加载，避免缓存击穿造成读放大。</li>
 * </ol>
 *
 * <p>缓存使用有界 LRU，同时限制条目数和总字节数，避免大量历史版本长期占用堆内存。
 * 返回的字节数组内部共享，调用方必须按只读使用，不允许修改数组内容。</p>
 */
@Component
public class SnapshotContentCache {
    /** 指标采集入口，记录缓存命中、合并加载、淘汰和内存占用。 */
    private final KaerMetrics metrics;

    /** 缓存最大条目数，超出后按最近最少使用顺序淘汰。 */
    @Value("${kaer.snapshot.cache.max-entries:1024}")
    int maxEntries = 1024;
    /** 缓存正文总字节上限，默认 64 MiB；超出后按最近最少使用顺序淘汰。 */
    @Value("${kaer.snapshot.cache.max-bytes:67108864}")
    long maxBytes = 64L * 1024L * 1024L;
    /** 缓存条目兜底有效期毫秒，默认十分钟；小于等于 0 表示不按时间过期。 */
    @Value("${kaer.snapshot.cache-ttl-ms:600000}")
    long ttlMillis = 600000L;
    /** 是否启用正文缓存；关闭后每次请求都直接加载数据库。 */
    @Value("${kaer.snapshot.cache.enabled:true}")
    boolean enabled = true;

    /** 保护 LRU 链表与字节计数的互斥锁，缓存命中只在内存中完成，不持有数据库事务。 */
    private final Object lock = new Object();
    /** 按访问顺序维护的 LRU 缓存，accessOrder=true 时每次命中会把条目移动到链表尾部。 */
    private final LinkedHashMap<CacheKey, Entry> entries =
            new LinkedHashMap<CacheKey, Entry>(128, 0.75f, true);
    /** 当前缓存正文总字节数，与 entries 在同一临界区内更新。 */
    private long totalBytes;
    /** 正在进行中的加载任务，用于合并同一版本的并发未命中（single-flight）。 */
    private final ConcurrentHashMap<CacheKey, CompletableFuture<byte[]>> inFlight = new ConcurrentHashMap<>();

    /** Spring 构造入口，注入指标组件。 */
    @Autowired
    public SnapshotContentCache(KaerMetrics metrics) {
        this.metrics = metrics;
    }

    /** 测试专用构造入口，允许显式指定容量和过期策略。 */
    SnapshotContentCache(KaerMetrics metrics, int maxEntries, long maxBytes, long ttlMillis, boolean enabled) {
        this.metrics = metrics;
        this.maxEntries = maxEntries;
        this.maxBytes = maxBytes;
        this.ttlMillis = ttlMillis;
        this.enabled = enabled;
    }

    /**
     * 读取快照正文；命中缓存时直接返回，未命中时合并并发加载并写回缓存。
     *
     * @param scope 授权隔离范围
     * @param dataSetId 配置集标识
     * @param version 不可变内容版本号
     * @param loader 数据库加载器，返回值不能为 null，否则按缺失处理
     * @return 快照原始字节，调用方只读使用
     */
    public byte[] get(String scope, String dataSetId, long version, Supplier<byte[]> loader) {
        // 缓存关闭或配置不合法时退化为直接加载，保证分发链路不受缓存配置影响。
        if (!enabled || maxEntries <= 0 || maxBytes <= 0) {
            return loader.get();
        }
        CacheKey key = new CacheKey(scope, dataSetId, version);
        byte[] cached = lookup(key);
        if (cached != null) {
            metrics.snapshotCacheHit();
            return cached;
        }
        CompletableFuture<byte[]> mine = new CompletableFuture<>();
        CompletableFuture<byte[]> existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) {
            // 已有线程在加载同一版本，等待并复用它的结果，避免重复查询数据库。
            metrics.snapshotCacheJoined();
            return await(existing);
        }
        metrics.snapshotCacheMiss();
        long started = System.nanoTime();
        try {
            byte[] loaded = loader.get();
            if (loaded == null) {
                // 缺失快照不进入缓存，避免把不存在的内容长期当成有效数据。
                mine.complete(null);
                return null;
            }
            store(key, loaded);
            mine.complete(loaded);
            metrics.snapshotCacheLoaded(loaded.length, System.nanoTime() - started);
            return loaded;
        } catch (RuntimeException e) {
            mine.completeExceptionally(e);
            metrics.snapshotCacheLoadFailed();
            throw e;
        } finally {
            // 加载结束后移除占位，后续未命中可以重新发起加载。
            inFlight.remove(key, mine);
        }
    }

    /** 在 LRU 链表中查找仍有效的条目；过期条目会同步移除，避免占用容量。 */
    private byte[] lookup(CacheKey key) {
        synchronized (lock) {
            Entry entry = entries.get(key);
            if (entry == null) return null;
            long ttl = ttlMillis;
            if (ttl > 0 && System.currentTimeMillis() - entry.loadedAt >= ttl) {
                entries.remove(key);
                totalBytes -= entry.byteSize();
                metrics.snapshotCacheEvicted();
                metrics.snapshotCacheState(entries.size(), totalBytes);
                return null;
            }
            return entry.content;
        }
    }

    /** 写入缓存并按条目数、总字节数淘汰最久未访问的条目；单条超出上限时直接跳过缓存。 */
    private void store(CacheKey key, byte[] content) {
        Entry entry = new Entry(content);
        if (entry.byteSize() > maxBytes) {
            metrics.snapshotCacheSkipped();
            return;
        }
        synchronized (lock) {
            Entry previous = entries.put(key, entry);
            if (previous != null) totalBytes -= previous.byteSize();
            totalBytes += entry.byteSize();
            Iterator<Map.Entry<CacheKey, Entry>> iterator = entries.entrySet().iterator();
            while ((entries.size() > maxEntries || totalBytes > maxBytes) && iterator.hasNext()) {
                Map.Entry<CacheKey, Entry> eldest = iterator.next();
                // 保留刚刚写入的条目，避免单条容量校验后出现写入即淘汰的抖动。
                if (eldest.getKey().equals(key)) continue;
                totalBytes -= eldest.getValue().byteSize();
                iterator.remove();
                metrics.snapshotCacheEvicted();
            }
            metrics.snapshotCacheState(entries.size(), totalBytes);
        }
    }

    /** 等待其他线程的加载结果，并把底层异常还原为调用方能理解的原始类型。 */
    private byte[] await(CompletableFuture<byte[]> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for snapshot content", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) throw (RuntimeException) cause;
            if (cause instanceof Error) throw (Error) cause;
            throw new IllegalStateException("snapshot content load failed", cause);
        }
    }

    /** 缓存键由范围、配置集和内容版本组成，三者共同唯一确定不可变正文。 */
    private static final class CacheKey {
        final String scope;
        final String dataSetId;
        final long version;
        /** 缓存键构造后不再变化，哈希值提前计算用于高频查找。 */
        final int hash;

        CacheKey(String scope, String dataSetId, long version) {
            this.scope = scope;
            this.dataSetId = dataSetId;
            this.version = version;
            this.hash = 31 * (31 * (scope == null ? 0 : scope.hashCode())
                    + (dataSetId == null ? 0 : dataSetId.hashCode())) + (int) (version ^ (version >>> 32));
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) return true;
            if (!(other instanceof CacheKey)) return false;
            CacheKey key = (CacheKey) other;
            return version == key.version
                    && (scope == null ? key.scope == null : scope.equals(key.scope))
                    && (dataSetId == null ? key.dataSetId == null : dataSetId.equals(key.dataSetId));
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    /** 缓存条目保存不可变字节数组及写入时间，字节数用于容量控制。 */
    private static final class Entry {
        final byte[] content;
        final long loadedAt;

        Entry(byte[] content) {
            this.content = content;
            this.loadedAt = System.currentTimeMillis();
        }

        long byteSize() {
            return content.length;
        }
    }
}
