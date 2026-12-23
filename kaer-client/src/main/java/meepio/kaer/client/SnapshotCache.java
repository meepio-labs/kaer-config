package meepio.kaer.client;

import meepio.kaer.protocol.Wire;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** 本地缓存封装。时间戳、部署身份、数据集和完整目标都参与认证，避免文件改名或修改时间延长有效期。 */
final class SnapshotCache {
    private final Path directory;
    private final byte[] secret;
    private final String instance;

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
        payload.writeLong(System.currentTimeMillis());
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
        byte[] file = Files.readAllBytes(directory.resolve(id + ".cache"));
        if (file.length < 40) throw new IOException("Truncated cache");
        byte[] data = java.util.Arrays.copyOfRange(file, 32, file.length);
        if (!MessageDigest.isEqual(java.util.Arrays.copyOf(file, 32), tag(id, data)))
            throw new IOException("Cache identity or content mismatch");
        DataInputStream input = new DataInputStream(new ByteArrayInputStream(data));
        long timestamp = input.readLong();
        long now = System.currentTimeMillis();
        if (timestamp <= 0 || timestamp > now || now - timestamp > maxAge) throw new IOException("Cache expired");
        Wire.Snapshot snapshot = Wire.Snapshot.parseFrom(input);
        if (!id.equals(snapshot.getTarget().getDataSetId())) throw new IOException("Cache data set mismatch");
        return snapshot;
    }
}
