package meepio.kaer.client;

import meepio.kaer.protocol.Wire;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.function.LongSupplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** 本地缓存封装。时间戳、部署身份、数据集和完整目标都参与认证，避免文件改名或修改时间延长有效期。 */
class SnapshotCache implements SnapshotCacheWriter.Store {
    /** 单个本地缓存文件允许读取的最大字节数，默认 64 MiB，与服务端 SnapshotContentCache 默认单节点总容量一致。 */
    static final long DEFAULT_MAX_FILE_BYTES = 64L * 1024L * 1024L;

    private final Path directory;
    private final byte[] secret;
    private final String instance;
    /** 读取缓存时允许的最大文件大小；测试可以调小以验证超限文件不会进入整文件读取。 */
    long maxFileBytes = DEFAULT_MAX_FILE_BYTES;
    /** 写入和校验缓存时使用的时间源，生产使用系统时钟，测试可通过注入固定时钟稳定验证边界。 */
    LongSupplier clock = System::currentTimeMillis;

    SnapshotCache(Path directory, String token, String instance) {
        this.directory = directory.toAbsolutePath().normalize();
        this.secret = token.getBytes(StandardCharsets.UTF_8);
        this.instance = instance;
    }

    private byte[] tag(String id, byte[] payload) throws IOException {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            mac.update(("Kaer cache v1\0" + directory + "\0" + instance + "\0" + id + "\0").getBytes(StandardCharsets.UTF_8));
            return mac.doFinal(payload);
        } catch (GeneralSecurityException e) {
            throw new IOException("Cannot authenticate local cache", e);
        }
    }

    /** 墓碑使用独立认证域，避免与普通快照文件互换后绕过撤销高水位校验。 */
    private byte[] tombstoneTag(String id, byte[] payload) throws IOException {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            mac.update(("Kaer tombstone v1\0" + directory + "\0" + instance + "\0" + id + "\0").getBytes(StandardCharsets.UTF_8));
            return mac.doFinal(payload);
        } catch (GeneralSecurityException e) {
            throw new IOException("Cannot authenticate local tombstone", e);
        }
    }

    /** 离线缓存因配置集已撤销而不可恢复时抛出，便于调用方记录 CACHE_REVOKED。 */
    static final class RevokedException extends IOException {
        RevokedException(String id) { super("Cache revoked: " + id); }
    }

    @Override public void save(String id, Wire.Snapshot snapshot) throws IOException {
        Wire.Target tombstone = readTombstone(id);
        if (tombstone != null && compareTarget(snapshot.getTarget(), tombstone) <= 0)
            throw new IOException("Cache target does not supersede tombstone");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream payload = new DataOutputStream(bytes);
        payload.writeLong(clock.getAsLong());
        snapshot.writeTo(payload);
        byte[] data = bytes.toByteArray();
        Files.createDirectories(directory);
        Path tmp = Files.createTempFile(directory, "snapshot-", ".tmp");
        try {
            try (OutputStream file = Files.newOutputStream(tmp)) {
                file.write(tag(id, data));
                file.write(data);
            }
            Files.move(tmp, directory.resolve(id + ".cache"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    Wire.Snapshot read(String id, long maxAge) throws IOException {
        if (maxAge <= 0) throw new IOException("Offline cache disabled");
        Wire.Target tombstone = readTombstone(id);
        byte[] file;
        try {
            file = readBounded(directory.resolve(id + ".cache"));
        } catch (NoSuchFileException missing) {
            if (tombstone != null) throw new RevokedException(id);
            throw missing;
        }
        if (file.length < 40) throw new IOException("Truncated cache");
        byte[] data = java.util.Arrays.copyOfRange(file, 32, file.length);
        if (!MessageDigest.isEqual(java.util.Arrays.copyOf(file, 32), tag(id, data)))
            throw new IOException("Cache identity or content mismatch");
        DataInputStream input = new DataInputStream(new ByteArrayInputStream(data));
        long timestamp = input.readLong();
        long now = clock.getAsLong();
        if (timestamp <= 0 || timestamp > now || now - timestamp > maxAge) throw new IOException("Cache expired");
        Wire.Snapshot snapshot = Wire.Snapshot.parseFrom(input);
        if (!id.equals(snapshot.getTarget().getDataSetId())) throw new IOException("Cache data set mismatch");
        if (tombstone != null && compareTarget(snapshot.getTarget(), tombstone) <= 0)
            throw new RevokedException(id);
        return snapshot;
    }

    /**
     * 持久化撤销墓碑并删除旧快照。先写墓碑再删缓存，即使删文件失败，后续读取也会被高水位拦住。
     */
    @Override public void revoke(String id, Wire.Target target) throws IOException {
        validateTombstone(id, target);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream payload = new DataOutputStream(bytes);
        payload.writeLong(clock.getAsLong());
        target.writeTo(payload);
        byte[] data = bytes.toByteArray();
        Files.createDirectories(directory);
        Path tmp = Files.createTempFile(directory, "tombstone-", ".tmp");
        try {
            try (OutputStream file = Files.newOutputStream(tmp)) {
                file.write(tombstoneTag(id, data));
                file.write(data);
            }
            Files.move(tmp, directory.resolve(id + ".tombstone"),
                    StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
        Files.deleteIfExists(directory.resolve(id + ".cache"));
    }

    /** 读取并校验签名墓碑；文件不存在返回 null，损坏或认证失败直接拒绝。 */
    Wire.Target readTombstone(String id) throws IOException {
        Path path = directory.resolve(id + ".tombstone");
        if (!Files.exists(path)) return null;
        byte[] file = readBounded(path);
        if (file.length < 40) throw new IOException("Truncated tombstone");
        byte[] data = java.util.Arrays.copyOfRange(file, 32, file.length);
        if (!MessageDigest.isEqual(java.util.Arrays.copyOf(file, 32), tombstoneTag(id, data)))
            throw new IOException("Tombstone identity or content mismatch");
        DataInputStream input = new DataInputStream(new ByteArrayInputStream(data));
        long timestamp = input.readLong();
        long now = clock.getAsLong();
        if (timestamp <= 0 || timestamp > now) throw new IOException("Invalid tombstone timestamp");
        Wire.Target target = Wire.Target.parseFrom(input);
        validateTombstone(id, target);
        return target;
    }

    /** 撤销墓碑必须表达目标数据集的无正文状态，并带有可比较的正修订号。 */
    private static void validateTombstone(String id, Wire.Target target) throws IOException {
        if (target == null || !target.getRevoked() || !id.equals(target.getDataSetId())
                || target.getVersion() != 0 || !target.getSha256().isEmpty()
                || target.getRevision() <= 0 || target.getGeneration() < 0)
            throw new IOException("Invalid tombstone target");
    }

    /** 先比较站点代次，再比较计划修订；同代同修订时撤销目标优先于普通快照。 */
    static int compareTarget(Wire.Target left, Wire.Target right) {
        if (left == null) return right == null ? 0 : -1;
        if (right == null) return 1;
        int generation = Long.compare(left.getGeneration(), right.getGeneration());
        if (generation != 0) return generation;
        int revision = Long.compare(left.getRevision(), right.getRevision());
        if (revision != 0) return revision;
        return Boolean.compare(left.getRevoked(), right.getRevoked());
    }

    /**
     * 以有界方式读取缓存文件，避免损坏或恶意放大的文件一次性占满客户端堆内存。
     *
     * <p>这里不能先依赖 {@link Files#readAllBytes(Path)}，即使读取前检查过文件大小，文件仍可能在
     * 检查与读取之间被替换。流式读取在累计超过上限时立即失败，保证最多只缓存上限附近的字节数。</p>
     */
    private byte[] readBounded(Path path) throws IOException {
        long limit = maxFileBytes > 0 ? maxFileBytes : DEFAULT_MAX_FILE_BYTES;
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (InputStream input = Files.newInputStream(path)) {
            byte[] buffer = new byte[8192];
            long total = 0L;
            int read;
            while ((read = input.read(buffer)) != -1) {
                total += read;
                if (total > limit) throw new IOException("Cache file too large");
                output.write(buffer, 0, read);
            }
        }
        return output.toByteArray();
    }
}
