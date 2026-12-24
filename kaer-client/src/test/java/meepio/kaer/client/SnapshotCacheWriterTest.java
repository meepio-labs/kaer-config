package meepio.kaer.client;

import meepio.kaer.protocol.Wire;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import static org.junit.Assert.*;

/** 验证本地缓存异步持久化、同集合并、目标顺序和关闭语义。 */
public class SnapshotCacheWriterTest {
    @Test public void coalescesPendingUpdatesAndRunsOffCallerThread() throws Exception {
        RecordingStore store = new RecordingStore().block("gate");
        SnapshotCacheWriter writer = new SnapshotCacheWriter(store);
        try {
            assertTrue(writer.save("gate", snapshot("gate", 1), null));
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));

            assertTrue(writer.save("order", snapshot("order", 1), null));
            assertTrue(writer.save("order", snapshot("order", 2), null));
            assertTrue(writer.save("order", snapshot("order", 3), null));
            store.release.countDown();
            writer.close();
        } finally {
            store.release.countDown();
            writer.close();
        }

        assertEquals(Arrays.asList("save:gate:1", "save:order:3"), store.writes);
        assertFalse(store.threads.contains(Thread.currentThread().getName()));
        for (String thread : store.threads) assertTrue(thread.startsWith("kaer-cache"));
    }

    @Test public void rejectsTargetOlderThanAcceptedWrite() throws Exception {
        RecordingStore store = new RecordingStore();
        SnapshotCacheWriter writer = new SnapshotCacheWriter(store);
        CountDownLatch done = new CountDownLatch(1);
        try {
            assertTrue(writer.save("order", snapshot("order", 3),
                    (dataSetId, target, failure) -> done.countDown()));
            assertTrue(done.await(5, TimeUnit.SECONDS));
            assertFalse(writer.save("order", snapshot("order", 2), null));
        } finally {
            writer.close();
        }
        assertEquals(Collections.singletonList("save:order:3"), store.writes);
    }

    @Test public void preservesRevocationAndSnapshotOrderingWhenCoalescing() throws Exception {
        RecordingStore store = new RecordingStore().block("gate");
        SnapshotCacheWriter writer = new SnapshotCacheWriter(store);
        try {
            assertTrue(writer.save("gate", snapshot("gate", 1), null));
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));

            // 同代同修订时撤销优先，因此普通快照会被墓碑替换。
            assertTrue(writer.save("a", snapshot("a", 2), null));
            assertTrue(writer.revoke("a", revoked("a", 2), null));
            // 更晚的普通快照又能覆盖待写墓碑，只持久化最终目标。
            assertTrue(writer.save("b", snapshot("b", 2), null));
            assertTrue(writer.revoke("b", revoked("b", 2), null));
            assertTrue(writer.save("b", snapshot("b", 3), null));

            store.release.countDown();
            writer.close();
        } finally {
            store.release.countDown();
            writer.close();
        }
        assertEquals(Arrays.asList("save:gate:1", "revoke:a:2", "save:b:3"), store.writes);
    }

    @Test public void supersededOperationDoesNotInvokeCompletion() throws Exception {
        RecordingStore store = new RecordingStore().block("gate");
        SnapshotCacheWriter writer = new SnapshotCacheWriter(store);
        AtomicInteger completed = new AtomicInteger();
        try {
            assertTrue(writer.save("gate", snapshot("gate", 1), null));
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));

            assertTrue(writer.save("order", snapshot("order", 2),
                    (dataSetId, target, failure) -> completed.incrementAndGet()));
            assertTrue(writer.save("order", snapshot("order", 3),
                    (dataSetId, target, failure) -> completed.incrementAndGet()));

            store.release.countDown();
            writer.close();
        } finally {
            store.release.countDown();
            writer.close();
        }
        assertEquals(1, completed.get());
        assertEquals(Arrays.asList("save:gate:1", "save:order:3"), store.writes);
    }

    @Test public void failureOfSupersededOperationDoesNotOverrideNewerTarget() throws Exception {
        RecordingStore store = new RecordingStore().block("order").failNextRevoke();
        SnapshotCacheWriter writer = new SnapshotCacheWriter(store);
        AtomicInteger revokeCompleted = new AtomicInteger();
        AtomicInteger saveCompleted = new AtomicInteger();
        try {
            assertTrue(writer.revoke("order", revoked("order", 2),
                    (dataSetId, target, failure) -> revokeCompleted.incrementAndGet()));
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));

            assertTrue(writer.save("order", snapshot("order", 3),
                    (dataSetId, target, failure) -> saveCompleted.incrementAndGet()));
            store.release.countDown();
            writer.close();
        } finally {
            store.release.countDown();
            writer.close();
        }
        assertEquals(0, revokeCompleted.get());
        assertEquals(1, saveCompleted.get());
        assertEquals(Collections.singletonList("save:order:3"), store.writes);
    }

    @Test public void closeFlushesAcceptedWritesAndRejectsNewOperations() throws Exception {
        RecordingStore store = new RecordingStore();
        SnapshotCacheWriter writer = new SnapshotCacheWriter(store);
        assertTrue(writer.save("order", snapshot("order", 1), null));
        writer.close();
        writer.close();

        assertFalse(writer.save("order", snapshot("order", 2), null));
        assertFalse(writer.revoke("order", revoked("order", 2), null));
        assertEquals(Collections.singletonList("save:order:1"), store.writes);
    }

    private static Wire.Target target(String dataSetId, long revision, boolean revoked) {
        return Wire.Target.newBuilder().setDataSetId(dataSetId).setGeneration(1)
                .setRevision(revision).setVersion(revoked ? 0 : revision).setRevoked(revoked).build();
    }

    private static Wire.Snapshot snapshot(String dataSetId, long revision) {
        return Wire.Snapshot.newBuilder().setTarget(target(dataSetId, revision, false)).build();
    }

    private static Wire.Target revoked(String dataSetId, long revision) {
        return target(dataSetId, revision, true);
    }

    private static final class RecordingStore implements SnapshotCacheWriter.Store {
        final List<String> writes = Collections.synchronizedList(new ArrayList<>());
        final Set<String> threads = Collections.synchronizedSet(new HashSet<>());
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        volatile String blockedId = "";
        volatile boolean failNextRevoke;

        RecordingStore block(String dataSetId) {
            blockedId = dataSetId;
            return this;
        }

        RecordingStore failNextRevoke() {
            failNextRevoke = true;
            return this;
        }

        @Override public void save(String dataSetId, Wire.Snapshot snapshot) throws IOException {
            beforeWrite(dataSetId);
            writes.add("save:" + dataSetId + ":" + snapshot.getTarget().getRevision());
        }

        @Override public void revoke(String dataSetId, Wire.Target target) throws IOException {
            beforeWrite(dataSetId);
            if (failNextRevoke) {
                failNextRevoke = false;
                throw new IOException("disk full");
            }
            writes.add("revoke:" + dataSetId + ":" + target.getRevision());
        }

        private void beforeWrite(String dataSetId) throws IOException {
            threads.add(Thread.currentThread().getName());
            if (dataSetId.equals(blockedId)) {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("blocked store timed out");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException("blocked store interrupted", failure);
                }
            }
        }
    }
}
