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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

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

    /** 构造指定修订号的撤销墓碑目标，供缓存高水位校验复用。 */
    private static Wire.Target tombstone(String dataSetId, long generation, long revision) {
        return Wire.Target.newBuilder()
                .setDataSetId(dataSetId)
                .setGeneration(generation)
                .setRevision(revision)
                .setVersion(0)
                .setSha256("")
                .setRevoked(true)
                .build();
    }

    /** 构造自增修订快照，便于验证墓碑只允许严格更新的目标覆盖。 */
    private static Wire.Snapshot snapshot(String dataSetId, long generation, long revision, String content) {
        Wire.Target target = Wire.Target.newBuilder()
                .setDataSetId(dataSetId)
                .setGeneration(generation)
                .setRevision(revision)
                .setVersion(revision)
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

    /** 撤销先写墓碑再删除旧快照，离线读取不能因缓存年龄限制恢复，只有更晚目标可以覆盖。 */
    @Test public void tombstoneRevokesCacheUntilNewerTargetArrives() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        Path directory = folder.getRoot().toPath();
        SnapshotCache cache = cache(directory, "token-a", "instance-a", clock);
        cache.save("order", snapshot("order", 1, 7, "timeout=3"));

        cache.revoke("order", tombstone("order", 1, 8));
        assertFalse(Files.exists(directory.resolve("order.cache")));
        assertTrue(Files.exists(directory.resolve("order.tombstone")));
        assertEquals(8L, cache.readTombstone("order").getRevision());

        // 墓碑不受离线快照 maxAge 影响，时间过去很久仍然拒绝恢复旧内容。
        clock.set(90_000_000L);
        assertThrows(SnapshotCache.RevokedException.class, () -> cache.read("order", 60_000L));

        // 同修订普通快照和更旧目标都不能越过墓碑高水位写回缓存。
        assertThrows(IOException.class, () -> cache.save("order", snapshot("order", 1, 7, "timeout=3")));
        assertThrows(IOException.class,
                () -> cache.save("order", snapshot("order", 1, 8, "timeout=4")));
        assertThrows(IOException.class,
                () -> cache.save("order", snapshot("order", 0, 99, "timeout=4")));

        // 真正重新发布产生的新目标严格晚于墓碑，可以写回并恢复读取。
        cache.save("order", snapshot("order", 1, 9, "timeout=5"));
        assertEquals("timeout=5", cache.read("order", 60_000L).getContent().toStringUtf8());
    }

    /** 墓碑使用独立认证域，篡改、复制到其他身份或回拨时钟都必须被拒绝。 */
    @Test public void rejectsTamperedOrMovedTombstone() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        Path directory = folder.newFolder("tombstone").toPath();
        SnapshotCache owner = cache(directory, "token-a", "instance-a", clock);
        owner.save("order", snapshot("order", 1, 7, "timeout=3"));
        owner.revoke("order", tombstone("order", 1, 8));
        Path file = directory.resolve("order.tombstone");

        byte[] original = Files.readAllBytes(file);
        byte[] tampered = original.clone();
        tampered[tampered.length - 1] ^= 0x01;
        Files.write(file, tampered);
        assertThrows(IOException.class, () -> owner.read("order", 60_000L));
        Files.write(file, original);

        // 靠近缓存的普通快照文件也无法被当作墓碑通过独立认证域校验。
        Files.copy(file, directory.resolve("payment.tombstone"), StandardCopyOption.REPLACE_EXISTING);
        assertThrows(IOException.class, () -> owner.read("payment", 60_000L));

        Path other = folder.newFolder("tombstone-other").toPath();
        Files.copy(file, other.resolve("order.tombstone"), StandardCopyOption.REPLACE_EXISTING);
        assertThrows(IOException.class,
                () -> cache(other, "token-a", "instance-a", clock).read("order", 60_000L));
        assertThrows(IOException.class,
                () -> cache(directory, "token-b", "instance-a", clock).read("order", 60_000L));

        // 系统时间早于墓碑写入时间时视为异常文件，避免通过改时间绕过撤销。
        clock.set(999_999L);
        assertThrows(IOException.class, () -> owner.readTombstone("order"));
    }
}
