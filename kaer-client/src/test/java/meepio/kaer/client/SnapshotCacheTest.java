package meepio.kaer.client;

import com.google.protobuf.ByteString;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** 验证本地离线缓存的大小边界、内容认证、有效期和部署身份隔离。 */
public class SnapshotCacheTest {
    /** 每个测试使用独立的临时缓存根目录。 */
    @Rule public final TemporaryFolder folder = new TemporaryFolder();

    /** 构造一份内容摘要、目标版本均合法的快照。 */
    private static Wire.Snapshot snapshot(String dataSetId, String content) {
        Wire.Target target = Wire.Target.newBuilder()
                .setDataSetId(dataSetId)
                .setGeneration(1)
                .setRevision(7)
                .setVersion(7)
                .setSha256(Rpc.digest(ByteString.copyFromUtf8(content).toByteArray()))
                .build();
        return Wire.Snapshot.newBuilder().setTarget(target)
                .setContent(ByteString.copyFromUtf8(content)).build();
    }

    /** 创建使用固定时钟的缓存实例，便于稳定验证时间戳边界。 */
    private static SnapshotCache cache(Path directory, String token, String instance, AtomicLong clock) {
        SnapshotCache cache = new SnapshotCache(directory, token, instance);
        cache.clock = clock::get;
        return cache;
    }

    /** 合法缓存可在有效期内恢复，并保留原始目标与正文。 */
    @Test public void savesAndRestoresValidSnapshot() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        SnapshotCache cache = cache(folder.getRoot().toPath(), "token-a", "instance-a", clock);
        cache.save("order", snapshot("order", "timeout=3"));

        Wire.Snapshot restored = cache.read("order", 5_000L);
        assertEquals("order", restored.getTarget().getDataSetId());
        assertEquals(7L, restored.getTarget().getVersion());
        assertEquals("timeout=3", restored.getContent().toStringUtf8());
    }

    /** 关闭缓存、过期以及未来时间戳都必须拒绝，不能仅依赖文件修改时间延长有效期。 */
    @Test public void rejectsDisabledExpiredAndFutureCache() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        SnapshotCache cache = cache(folder.getRoot().toPath(), "token-a", "instance-a", clock);
        cache.save("order", snapshot("order", "timeout=3"));

        assertThrows(IOException.class, () -> cache.read("order", 0L));
        clock.set(1_005_000L);
        assertThrows(IOException.class, () -> cache.read("order", 1_000L));
        clock.set(999_999L);
        assertThrows(IOException.class, () -> cache.read("order", 60_000L));
    }

    /** 截断或修改正文后认证标签不再匹配，必须拒绝整个缓存文件。 */
    @Test public void rejectsTruncatedAndTamperedCache() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        Path directory = folder.getRoot().toPath();
        SnapshotCache cache = cache(directory, "token-a", "instance-a", clock);
        cache.save("order", snapshot("order", "timeout=3"));
        Path file = directory.resolve("order.cache");

        byte[] original = Files.readAllBytes(file);
        byte[] tampered = original.clone();
        tampered[tampered.length - 1] ^= 0x01;
        Files.write(file, tampered);
        assertThrows(IOException.class, () -> cache.read("order", 60_000L));

        Files.write(file, java.util.Arrays.copyOf(original, 20));
        assertThrows(IOException.class, () -> cache.read("order", 60_000L));
    }

    /** 更换缓存目录、凭证、实例名或数据集文件名都不能复用原缓存。 */
    @Test public void rejectsCacheAcrossIdentityBoundaries() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        Path directory = folder.newFolder("cache-a").toPath();
        SnapshotCache owner = cache(directory, "token-a", "instance-a", clock);
        owner.save("order", snapshot("order", "timeout=3"));

        assertThrows(IOException.class, () ->
                cache(directory, "token-b", "instance-a", clock).read("order", 60_000L));
        assertThrows(IOException.class, () ->
                cache(directory, "token-a", "instance-b", clock).read("order", 60_000L));

        Path otherDirectory = folder.newFolder("cache-b").toPath();
        Files.copy(directory.resolve("order.cache"), otherDirectory.resolve("order.cache"),
                StandardCopyOption.REPLACE_EXISTING);
        assertThrows(IOException.class, () ->
                cache(otherDirectory, "token-a", "instance-a", clock).read("order", 60_000L));

        // 同一文件和凭证下仅改数据集文件名，认证内容中的 datasetId 也会失配。
        Files.copy(directory.resolve("order.cache"), directory.resolve("payment.cache"),
                StandardCopyOption.REPLACE_EXISTING);
        assertThrows(IOException.class, () -> owner.read("payment", 60_000L));
    }

    /** 损坏或异常放大的缓存文件在读取阶段就按上限拒绝，避免一次性分配超大内存。 */
    @Test public void rejectsCacheFileAboveConfiguredSizeLimit() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        SnapshotCache cache = cache(folder.getRoot().toPath(), "token-a", "instance-a", clock);
        cache.save("order", snapshot("order", "timeout=3"));
        long actualSize = Files.size(folder.getRoot().toPath().resolve("order.cache"));
        cache.maxFileBytes = actualSize - 1L;

        IOException failure = assertThrows(IOException.class, () -> cache.read("order", 60_000L));
        assertEquals("Cache file too large", failure.getMessage());
    }
}
