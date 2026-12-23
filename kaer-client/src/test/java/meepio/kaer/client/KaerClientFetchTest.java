package meepio.kaer.client;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

/** 验证客户端并发拉取、单集失败隔离、协议上限和不可重试连接错误处理。 */
public class KaerClientFetchTest {
    @Rule public final TemporaryFolder cache = new TemporaryFolder();

    @Test public void slowFetchDoesNotBlockOtherDataSet() throws Exception {
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        Server server = ServerBuilder.forPort(0)
                .addService(ServerServiceDefinition.builder(Rpc.SERVICE)
                        .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> new StreamObserver<Wire.ClientReport>() {
                            private boolean sent;
                            @Override public void onNext(Wire.ClientReport report) {
                                if (sent) return;
                                sent = true;
                                // 故意先下发慢配置集，确认快配置集不会被它的阻塞拉取拖住。
                                out.onNext(target("slow", 1, "source=slow"));
                                out.onNext(target("fast", 1, "source=fast"));
                            }
                            @Override public void onError(Throwable failure) { }
                            @Override public void onCompleted() { out.onCompleted(); }
                        }))
                        .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((Wire.Target request, StreamObserver<Wire.Snapshot> out) -> {
                            if ("slow".equals(request.getDataSetId())) {
                                slowEntered.countDown();
                                try {
                                    releaseSlow.await(5, TimeUnit.SECONDS);
                                } catch (InterruptedException failure) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                            out.onNext(snapshot(request, contentFor(request)));
                            out.onCompleted();
                        })).build())
                .build().start();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "parallel-fetch", false, cache.getRoot().toPath())) {
            client.subscribeOptional("slow").subscribe("fast");
            // 慢拉取会一直阻塞到测试放行；旧实现串行拉取时无法在 2.5 秒内完成必需集启动。
            client.start(2500, 0);
            assertEquals("fast", client.getConfig("fast").getRequired("source"));
            assertTrue("slow fetch should already be in flight", slowEntered.await(2, TimeUnit.SECONDS));
            releaseSlow.countDown();
            waitUntil(() -> "slow".equals(client.getConfig("slow").getString("source", null)));
        } finally {
            releaseSlow.countDown();
            server.shutdownNow();
        }
    }

    @Test public void singleDataSetFetchFailureKeepsWatchConnected() throws Exception {
        AtomicInteger watchCalls = new AtomicInteger();
        AtomicBoolean firstReport = new AtomicBoolean();
        AtomicReference<StreamObserver<Wire.Target>> downstream = new AtomicReference<>();
        Server server = ServerBuilder.forPort(0)
                .addService(ServerServiceDefinition.builder(Rpc.SERVICE)
                        .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> {
                            watchCalls.incrementAndGet();
                            downstream.set(out);
                            return new StreamObserver<Wire.ClientReport>() {
                                @Override public void onNext(Wire.ClientReport report) {
                                    if (!firstReport.compareAndSet(false, true)) return;
                                    out.onNext(target("broken", 1, "source=broken"));
                                    out.onNext(target("healthy", 1, "source=healthy1"));
                                }
                                @Override public void onError(Throwable failure) { }
                                @Override public void onCompleted() { out.onCompleted(); }
                            };
                        }))
                        .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((Wire.Target request, StreamObserver<Wire.Snapshot> out) -> {
                            if ("broken".equals(request.getDataSetId())) {
                                out.onError(Status.INTERNAL.asRuntimeException());
                                return;
                            }
                            out.onNext(snapshot(request, contentFor(request)));
                            out.onCompleted();
                        })).build())
                .build().start();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "failure-isolation", false, cache.getRoot().toPath())) {
            client.subscribeOptional("broken").subscribe("healthy");
            client.start(2500, 0);
            KaerConfig healthy = client.getConfig("healthy");
            KaerConfig broken = client.getConfig("broken");
            assertEquals("healthy1", healthy.getRequired("source"));
            waitUntil(() -> broken.health().loadState == ConfigHealth.LoadState.FAILED
                    && "FETCH_FAILED/INTERNAL".equals(broken.health().lastError));
            // 同一 Watch 上继续下发新目标；若单集失败触发断线或重建，这里会失败或产生多次连接。
            StreamObserver<Wire.Target> stream = downstream.get();
            assertNotNull(stream);
            stream.onNext(target("healthy", 2, "source=healthy2"));
            waitUntil(() -> "healthy2".equals(healthy.getString("source", null)));
            assertEquals("single fetch failure must not reconnect watch", 1, watchCalls.get());
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void subscriptionLimitMatchesServerProtocolBeforeStart() throws Exception {
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:1"), "test", "limit", false,
                cache.getRoot().toPath())) {
            for (int i = 0; i < KaerClient.MAX_SUBSCRIPTIONS; i++) client.subscribeOptional("set-" + i);
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> client.subscribeOptional("set-overflow"));
            assertTrue(failure.getMessage().contains("256"));
        }
    }

    @Test public void retryableFetchFailureIsRetriedOnSameWatch() throws Exception {
        AtomicInteger watchCalls = new AtomicInteger();
        AtomicInteger fetchCalls = new AtomicInteger();
        Server server = ServerBuilder.forPort(0)
                .addService(ServerServiceDefinition.builder(Rpc.SERVICE)
                        .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> {
                            watchCalls.incrementAndGet();
                            return new StreamObserver<Wire.ClientReport>() {
                                private boolean sent;
                                @Override public void onNext(Wire.ClientReport report) {
                                    if (sent) return;
                                    sent = true;
                                    out.onNext(target("order", 1, "source=order"));
                                }
                                @Override public void onError(Throwable failure) { }
                                @Override public void onCompleted() { out.onCompleted(); }
                            };
                        }))
                        .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((Wire.Target request, StreamObserver<Wire.Snapshot> out) -> {
                            // 第一次返回可重试的内部错误，第二次恢复成功；验证退避重试不重建 Watch。
                            if (fetchCalls.incrementAndGet() == 1) {
                                out.onError(Status.INTERNAL.asRuntimeException());
                                return;
                            }
                            out.onNext(snapshot(request, contentFor(request)));
                            out.onCompleted();
                        })).build())
                .build().start();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "retry-fetch", false, cache.getRoot().toPath())) {
            client.subscribe("order");
            client.start(2500, 0);
            assertEquals("order", client.getConfig("order").getRequired("source"));
            assertTrue("retry should recover on the existing watch", fetchCalls.get() >= 2);
            assertEquals(1, watchCalls.get());
        } finally {
            server.shutdownNow();
        }
    }

    @Test public void invalidArgumentStopsReconnectLoopAndFailsStartup() throws Exception {
        AtomicInteger watchCalls = new AtomicInteger();
        Server server = ServerBuilder.forPort(0)
                .addService(ServerServiceDefinition.builder(Rpc.SERVICE)
                        .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> {
                            watchCalls.incrementAndGet();
                            out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                            return new StreamObserver<Wire.ClientReport>() {
                                @Override public void onNext(Wire.ClientReport report) { }
                                @Override public void onError(Throwable failure) { }
                                @Override public void onCompleted() { }
                            };
                        }))
                        .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((Wire.Target request, StreamObserver<Wire.Snapshot> out) ->
                                out.onError(Status.UNIMPLEMENTED.asRuntimeException())))
                        .build())
                .build().start();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "invalid-argument", false, cache.getRoot().toPath())) {
            client.subscribe("order");
            Exception failure = assertThrows(Exception.class, () -> client.start(1000, 0));
            Throwable root = failure;
            while (root.getCause() != null) root = root.getCause();
            assertTrue(root instanceof StatusRuntimeException
                    && ((StatusRuntimeException) root).getStatus().getCode() == Status.Code.INVALID_ARGUMENT);
            // 旧实现会对 INVALID_ARGUMENT 每 500~1500ms 重连，这里确认启动失败后不再循环建流。
            Thread.sleep(1700);
            assertEquals(1, watchCalls.get());
            assertEquals("INVALID_ARGUMENT", client.getConfig("order").health().connectionState);
        } finally {
            server.shutdownNow();
        }
    }

    private static String contentFor(Wire.Target target) {
        if ("healthy".equals(target.getDataSetId())) {
            return target.getVersion() == 2 ? "source=healthy2" : "source=healthy1";
        }
        return "source=" + target.getDataSetId();
    }

    private static Wire.Target target(String dataSetId, long version, String content) {
        return Wire.Target.newBuilder().setDataSetId(dataSetId).setGeneration(1)
                .setRevision(version).setVersion(version)
                .setSha256(Rpc.digest(ByteString.copyFromUtf8(content).toByteArray())).build();
    }

    private static Wire.Snapshot snapshot(Wire.Target target, String content) {
        return Wire.Snapshot.newBuilder().setTarget(target)
                .setContent(ByteString.copyFromUtf8(content)).build();
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(10);
        assertTrue(condition.getAsBoolean());
    }
}
