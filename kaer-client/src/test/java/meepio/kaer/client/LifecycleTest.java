package meepio.kaer.client;

import meepio.kaer.protocol.Wire;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

public class LifecycleTest {
    @Rule public final TemporaryFolder temp = new TemporaryFolder();

    @Test public void cacheIsBoundToDirectoryAndDataSetAndExpiresIndependentlyOfFileTime() throws Exception {
        Path root = temp.newFolder().toPath();
        SnapshotCache cache = new SnapshotCache(root, "test", "node");
        Wire.Snapshot snap = Wire.Snapshot.newBuilder().setTarget(
                Wire.Target.newBuilder().setDataSetId("order").setRevision(4).setVersion(3)).build();
        cache.save("order", snap);
        assertEquals(snap, cache.read("order", 60000));
        rejectCache(() -> cache.read("order", 0));
        Path file = root.resolve("order.cache");
        Files.copy(file, root.resolve("other.cache"));
        rejectCache(() -> cache.read("other", 60000));
        Path other = temp.newFolder().toPath();
        Files.copy(file, other.resolve("order.cache"));
        rejectCache(() -> new SnapshotCache(other, "test", "node").read("order", 60000));
        rejectCache(() -> new SnapshotCache(root, "test", "other").read("order", 60000));
        Thread.sleep(20);
        Files.setLastModifiedTime(file, java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis()));
        rejectCache(() -> cache.read("order", 1));
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length - 1] ^= 1;
        Files.write(file, bytes);
        rejectCache(() -> cache.read("order", 60000));
    }

    private interface ReadCache { Wire.Snapshot read() throws IOException; }

    private static void rejectCache(ReadCache read) {
        try { read.read(); fail("cache should be rejected"); }
        catch (IOException expected) { assertFalse(expected.getMessage().isEmpty()); }
    }

    @Test public void retryOnlyCallsReceiversWithOutstandingFailures() {
        NotificationBatch batch = new NotificationBatch();
        AtomicBoolean failing = new AtomicBoolean(true);
        AtomicInteger failedCalls = new AtomicInteger();
        AtomicInteger successfulCalls = new AtomicInteger();
        batch.invoke("a", 12, () -> {
            failedCalls.incrementAndGet();
            if (failing.get()) throw new IllegalStateException("temporary");
        });
        batch.invoke("b", 12, successfulCalls::incrementAndGet);
        assertEquals(12, batch.firstFailure().version);
        failing.set(false);
        batch.retry();
        batch.retry();
        assertNull(batch.firstFailure());
        assertEquals(2, failedCalls.get());
        assertEquals(1, successfulCalls.get());
    }

    @Test public void optionalWithoutTargetTimesOutAndCanDistinguishMissingSnapshot() throws Exception {
        try (KaerBootstrap bootstrap = KaerBootstrap.builder()
                .endpointProvider(java.util.Collections::emptyList).token("test").instance("node")
                .optional("copy").startTimeout(Duration.ofMillis(60)).maxCacheAge(Duration.ZERO)
                .cacheDir(temp.getRoot().toPath()).buildAndStart()) {
            KaerConfig config = bootstrap.getConfig("copy");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (config.health().loadTimeouts == 0 && System.nanoTime() < deadline) Thread.sleep(10);
            assertEquals(ConfigHealth.LoadState.TIMED_OUT, config.health().loadState);
            assertFalse(config.health().isHealthy());
            assertFalse(config.health().hasSnapshot());
            assertFalse(config.findIfLoaded("title").isPresent());
            assertTrue(config.snapshot().isEmpty());
            assertThrows(IllegalStateException.class, () -> config.getRequired("title"));
            assertEquals("fallback", config.getOrDefault("title", "fallback"));
            try { config.find("title"); fail("snapshot unavailable"); }
            catch (IllegalStateException expected) { assertTrue(expected.getMessage().contains("copy")); }
        }
    }
}
