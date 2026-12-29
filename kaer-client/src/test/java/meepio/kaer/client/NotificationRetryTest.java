package meepio.kaer.client;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerServiceDefinition;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

/** 验证通知失败后的本地自动补偿、令牌重推和重连对账。 */
public class NotificationRetryTest {
    @Rule public final TemporaryFolder cache = new TemporaryFolder();

    @Test public void automaticRetryRecoversAfterTransientFailure() throws Exception {
        Server server = serve();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "auto-retry", false, cache.getRoot().toPath())) {
            client.notifyRetryPolicy(true, 50, 200, 3);
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            AtomicInteger calls = new AtomicInteger();
            config.onChange(event -> {
                if (calls.incrementAndGet() == 1) throw new IllegalStateException("transient failure");
            });
            client.start(5000, 0);
            waitUntil(() -> config.health().isHealthy() && calls.get() == 2);
            assertEquals(1, config.health().notifiedVersion);
            assertEquals("", config.health().notifyError);
            assertEquals(0, config.health().notifyFailedVersion);
            assertEquals(1, config.health().notificationFailures);
            assertEquals("v1", config.getRequired("source"));
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void automaticRetryStopsAtConfiguredLimit() throws Exception {
        Server server = serve();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "limited-retry", false, cache.getRoot().toPath())) {
            client.notifyRetryPolicy(true, 20, 40, 2);
            client.notifyRetrySlowPolicy(false, 60000);
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            AtomicBoolean failing = new AtomicBoolean(true);
            AtomicInteger calls = new AtomicInteger();
            config.onChange(event -> {
                calls.incrementAndGet();
                if (failing.get()) throw new IllegalStateException("persistent failure");
            });
            client.start(5000, 0);
            // 首次失败 + 两次自动重试后停止，不再继续调用业务监听器。
            waitUntil(() -> calls.get() == 3);
            Thread.sleep(200);
            assertEquals(3, calls.get());
            assertEquals("IllegalStateException", config.health().notifyError);
            assertEquals(1, config.health().notifyFailedVersion);
            assertFalse(config.health().isHealthy());
            failing.set(false);
            config.retryNotifications();
            waitUntil(() -> config.health().isHealthy() && calls.get() == 4);
            assertEquals("", config.health().notifyError);
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void serverNotifyTokenRetriesWithoutRefetchAndDeduplicates() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        Server server = serve(fetches);
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "token-retry", false, cache.getRoot().toPath())) {
            // 关闭自动补偿，仅验证服务端重推令牌的触发和去重。
            client.notifyRetryPolicy(false, 20, 40, 2);
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            AtomicInteger calls = new AtomicInteger();
            config.onChange(event -> {
                if (calls.incrementAndGet() <= 2) throw new IllegalStateException("still failing");
            });
            client.start(5000, 0);
            waitUntil(() -> "IllegalStateException".equals(config.health().notifyError));
            assertEquals(1, calls.get());
            assertEquals(1, fetches.get());

            StreamObserver<Wire.Target> stream = downstream.get();
            assertNotNull(stream);
            stream.onNext(retriedTarget("retry-1"));
            waitUntil(() -> calls.get() == 2);
            // 同一令牌重复下发不能重复触发回调。
            stream.onNext(retriedTarget("retry-1"));
            Thread.sleep(150);
            assertEquals(2, calls.get());
            assertEquals("IllegalStateException", config.health().notifyError);

            stream.onNext(retriedTarget("retry-2"));
            waitUntil(() -> config.health().isHealthy() && calls.get() == 3);
            assertEquals(1, fetches.get());
            assertEquals(1, config.health().notifiedVersion);
            assertEquals("", config.health().notifyError);
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void slowRetryContinuesAfterFastBudgetExhausted() throws Exception {
        Server server = serve();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "slow-retry", false, cache.getRoot().toPath())) {
            client.notifyRetryPolicy(true, 10, 20, 1);
            client.notifyRetrySlowPolicy(true, 40);
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            AtomicInteger calls = new AtomicInteger();
            config.onChange(event -> {
                // 首次失败、1 次快退避重试失败后，仍由慢速周期重试继续直到成功。
                if (calls.incrementAndGet() <= 3) throw new IllegalStateException("still failing");
            });
            client.start(5000, 0);
            waitUntil(() -> config.health().isHealthy() && calls.get() == 4);
            assertEquals(1, config.health().notifiedVersion);
            assertEquals("", config.health().notifyError);
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void reconnectRetriesFailedCallbackWithoutServerTarget() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        AtomicReference<StreamObserver<Wire.Target>> first = new AtomicReference<>();
        AtomicBoolean sentOnFirstConnection = new AtomicBoolean();
        Server server = ServerBuilder.forPort(0)
                .addService(ServerServiceDefinition.builder(Rpc.SERVICE)
                        .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> {
                            if (first.compareAndSet(null, out)) {
                                return new StreamObserver<Wire.ClientReport>() {
                                    @Override public void onNext(Wire.ClientReport report) {
                                        if (sentOnFirstConnection.compareAndSet(false, true)) out.onNext(plainTarget());
                                    }
                                    @Override public void onError(Throwable failure) { }
                                    @Override public void onCompleted() { out.onCompleted(); }
                                };
                            }
                            // 重连后的流不再发送目标，客户端只能依靠重连对账恢复失败回调。
                            return new StreamObserver<Wire.ClientReport>() {
                                @Override public void onNext(Wire.ClientReport report) { }
                                @Override public void onError(Throwable failure) { }
                                @Override public void onCompleted() { out.onCompleted(); }
                            };
                        }))
                        .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((Wire.Target request, StreamObserver<Wire.Snapshot> out) -> {
                            fetches.incrementAndGet();
                            out.onNext(snapshot(request));
                            out.onCompleted();
                        })).build())
                .build().start();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "reconnect-retry", false, cache.getRoot().toPath())) {
            // 用极长的自动退避隔离出“重连对账”这一条触发路径，避免测试等待定时重试。
            client.notifyRetryPolicy(true, 60000, 60000, 3);
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            AtomicInteger calls = new AtomicInteger();
            config.onChange(event -> {
                if (calls.incrementAndGet() == 1) throw new IllegalStateException("first callback failed");
            });
            client.start(5000, 0);
            waitUntil(() -> "IllegalStateException".equals(config.health().notifyError));
            assertEquals(1, calls.get());
            assertNotNull(first.get());
            first.get().onCompleted();
            // 重连流不发送目标时连接状态保持非 CONNECTED，这里只验证失败回调被自动补偿恢复。
            waitUntil(() -> config.health().notifyError.isEmpty() && calls.get() == 2);
            assertEquals(1, fetches.get());
            assertEquals(1, config.health().notifiedVersion);
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void revokedTargetNotifyTokenRetriesDeletionCallback() throws Exception {
        AtomicInteger fetches = new AtomicInteger();
        Server server = serve(fetches);
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "revoked-token", false, cache.getRoot().toPath())) {
            client.notifyRetryPolicy(false, 20, 40, 2);
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            java.util.concurrent.CountDownLatch baseline = new java.util.concurrent.CountDownLatch(1);
            AtomicInteger deletions = new AtomicInteger();
            config.onChange("source", change -> {
                if (change.type == KeyChanges.Type.ADDED) baseline.countDown();
                else if (deletions.incrementAndGet() == 1) throw new IllegalStateException("deletion failed");
            });
            client.start(5000, 0);
            assertTrue(baseline.await(2, TimeUnit.SECONDS));
            Wire.Target revoked = Wire.Target.newBuilder().setDataSetId("order").setGeneration(1)
                    .setRevision(2).setVersion(0).setSha256("").setRevoked(true).build();
            StreamObserver<Wire.Target> stream = downstream.get();
            assertNotNull(stream);
            stream.onNext(revoked);
            waitUntil(() -> "IllegalStateException".equals(config.health().notifyError) && deletions.get() == 1);
            assertTrue(config.isRevoked());
            assertFalse(config.health().notifiedRevoked);

            stream.onNext(revoked.toBuilder().setNotifyToken("retry-revoked").build());
            waitUntil(() -> config.health().notifiedRevoked && config.health().notifyError.isEmpty()
                    && deletions.get() == 2);
            assertEquals(1, fetches.get());
        } finally {
            server.shutdownNow();
        }
    }

    private static AtomicReference<StreamObserver<Wire.Target>> downstream = new AtomicReference<>();

    private static Server serve() throws Exception {
        return serve(new AtomicInteger());
    }

    private static Server serve(AtomicInteger fetches) throws Exception {
        downstream = new AtomicReference<>();
        return ServerBuilder.forPort(0)
                .addService(ServerServiceDefinition.builder(Rpc.SERVICE)
                        .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> {
                            downstream.set(out);
                            return new StreamObserver<Wire.ClientReport>() {
                                private boolean sent;
                                @Override public void onNext(Wire.ClientReport report) {
                                    if (sent) return;
                                    sent = true;
                                    out.onNext(plainTarget());
                                }
                                @Override public void onError(Throwable failure) { }
                                @Override public void onCompleted() { out.onCompleted(); }
                            };
                        }))
                        .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((Wire.Target request, StreamObserver<Wire.Snapshot> out) -> {
                            fetches.incrementAndGet();
                            out.onNext(snapshot(request));
                            out.onCompleted();
                        })).build())
                .build().start();
    }

    private static Wire.Target plainTarget() {
        return Wire.Target.newBuilder().setDataSetId("order").setGeneration(1)
                .setRevision(1).setVersion(1).setSha256(Rpc.digest("source=v1".getBytes()))
                .build();
    }

    private static Wire.Target retriedTarget(String token) {
        return plainTarget().toBuilder().setNotifyToken(token).build();
    }

    private static Wire.Snapshot snapshot(Wire.Target target) {
        return Wire.Snapshot.newBuilder().setTarget(target)
                .setContent(ByteString.copyFromUtf8("source=v1")).build();
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(10);
        assertTrue(condition.getAsBoolean());
    }
}
