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
final class SnapshotCache {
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

    void save(String id, Wire.Snapshot snapshot) throws IOException {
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
        byte[] file = readBounded(directory.resolve(id + ".cache"));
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
        return snapshot;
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
