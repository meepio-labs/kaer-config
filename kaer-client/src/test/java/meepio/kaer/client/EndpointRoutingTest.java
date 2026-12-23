package meepio.kaer.client;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.stub.*;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

public class EndpointRoutingTest {
    @Rule public final TemporaryFolder cache = new TemporaryFolder();

    @Test public void triesBothLocalAddressesThenRemoteAndWaitsForEarliestRetry() {
        DirectEndpoints endpoints = new DirectEndpoints("sh@r:1,bj@a:1,bj@b:1","bj");
        EndpointRouter router = new EndpointRouter(endpoints,(instance, addresses) -> {}, "one");
        InetSocketAddress a = router.next(0);
        assertEquals("a",a.getHostString());
        router.failed(a,0);
        InetSocketAddress b = router.next(100);
        assertEquals("b",b.getHostString());
        router.failed(b,100);
        assertEquals("r",router.next(2500).getHostString());
        router.failed(endpoints.endpoints().get(0),2500);
        assertEquals(a,router.next(2501));
        router.failed(a,2501);
        assertEquals(b,router.next(2502));
        router.failed(b,2502);
        assertNull(router.next(2503));
        assertEquals(1997,router.retryDelayMillis());
    }

    @Test public void cooldownCapsAndSuccessfulFetchResetsIt() {
        EndpointRouter router = new EndpointRouter(new DirectEndpoints("[::1]:9080"),
                EndpointLoadBalancers.roundRobin(),"one");
        long now = 0;
        for (long delay : new long[]{2000,4000,8000,16000,30000,30000}) {
            InetSocketAddress address = router.next(now);
            assertNotNull(address);
            router.failed(address,now);
            assertNull(router.next(now));
            assertEquals(delay,router.retryDelayMillis());
            now += delay;
        }
        InetSocketAddress recovered = router.next(now);
        router.healthy(recovered);
        router.failed(recovered,now);
        assertNull(router.next(now));
        assertEquals(2000,router.retryDelayMillis());
    }

    @Test public void watchStartsLocallyAndFetchesRemoteSnapshotAfterLocalShutdown() throws Exception {
        Server remote = serve("remote");
        try {
            Server local = serve("local");
            try (KaerClient client = new KaerClient(new DirectEndpoints("sh@127.0.0.1:" + remote.getPort()
                    + ",bj@127.0.0.1:" + local.getPort(),"bj"),"test","one",false,cache.getRoot().toPath())) {
                client.subscribe("order");
                client.start(8000,0);
                assertEquals("local",client.current("order").get("source"));
                local.shutdownNow().awaitTermination(3,TimeUnit.SECONDS);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!"remote".equals(client.current("order").get("source")) && System.nanoTime() < deadline)
                    Thread.sleep(25);
                assertEquals("remote",client.current("order").get("source"));
            } finally { local.shutdownNow(); }
        } finally { remote.shutdownNow(); }
    }

    @Test public void callbackFailureKeepsInstalledSnapshotReadableUntilRetrySucceeds() throws Exception {
        Server remote = serve("");
        java.util.concurrent.atomic.AtomicBoolean failCallback = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.CountDownLatch failed = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger healthyCalls = new java.util.concurrent.atomic.AtomicInteger();
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + remote.getPort()),
                "test", "observer", false, cache.getRoot().toPath())) {
            client.subscribe("order");
            KaerConfig config = client.getConfig("order");
            assertThrows(IllegalStateException.class, config::snapshot);
            assertThrows(IllegalStateException.class, () -> config.getString("source", "fallback"));
            config.onChange(event -> healthyCalls.incrementAndGet());
            config.onChange("source", change -> {
                if (failCallback.get()) {
                    failed.countDown();
                    throw new IllegalStateException("temporary callback failure");
                }
            });
            client.start(5000, 0);
            assertTrue(failed.await(2, TimeUnit.SECONDS));
            waitUntil(() -> config.health().notifyFailedVersion == 1);
            assertEquals("", config.getRequired("source"));
            assertEquals("", config.getString("source", "fallback"));
            assertEquals("", config.findIfLoaded("source").get());
            assertTrue(config.health().hasSnapshot());
            assertFalse(config.find("absent").isPresent());
            assertThrows(java.util.NoSuchElementException.class, () -> config.getRequired("absent"));
            assertEquals(1, config.health().installedVersion);
            assertEquals(0, config.health().notifiedVersion);
            assertEquals(1, config.health().notificationFailures);
            assertFalse(config.health().isHealthy());
            failCallback.set(false);
            config.retryNotifications();
            waitUntil(() -> config.health().isHealthy());
            assertEquals(1, config.health().notifiedVersion);
            assertEquals("", config.health().notifyError);
            assertEquals(1, healthyCalls.get());
        } finally { remote.shutdownNow(); }
    }

    @Test public void firstReportAfterOfflineStartupSeparatesCacheFromNetworkFetch() throws Exception {
        java.nio.file.Path root = cache.getRoot().toPath();
        java.util.concurrent.atomic.AtomicBoolean available = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<Wire.ClientReport> first = new java.util.concurrent.atomic.AtomicReference<>();
        Server server = serve("primary", first);
        try {
            DirectEndpoints direct = new DirectEndpoints("127.0.0.1:" + server.getPort());
            try (KaerClient warm = new KaerClient(direct, "test", "cached", false, root)) {
                warm.subscribe("order").start(5000, 0);
            }
            EndpointProvider discovery = () -> available.get() ? direct.endpoints() : java.util.Collections.emptyList();
            try (KaerClient recovered = new KaerClient(discovery, "test", "cached", false, root)) {
                recovered.subscribe("order").start(500, 60000);
                assertEquals(ConfigHealth.LoadState.CACHED, recovered.getConfig("order").health().loadState);
                first.set(null);
                available.set(true);
                waitUntil(() -> first.get() != null);
                Wire.Subscription cached = first.get().getSubscriptions(0);
                assertEquals("CACHED", cached.getLoadState());
                assertEquals(1, cached.getApplied());
                assertEquals(0, cached.getFetched());
                waitUntil(() -> recovered.getConfig("order").health().isHealthy());
            }
        } finally { server.shutdownNow(); }
    }

    @Test public void deploymentScopeControlsOfflineStartup() throws Exception {
        Server server = serve("primary");
        try {
            EndpointProvider online = new DirectEndpoints("127.0.0.1:" + server.getPort());
            try (KaerBootstrap warm = scoped(online, "pre").buildAndStart()) {
                assertEquals("primary", warm.getConfig("order").getRequired("source"));
            }
            EndpointProvider offline = java.util.Collections::emptyList;
            try (KaerBootstrap same = scoped(offline, "pre").startTimeout(java.time.Duration.ofMillis(500)).buildAndStart()) {
                assertEquals(ConfigHealth.LoadState.CACHED, same.getConfig("order").health().loadState);
            }
            try (KaerBootstrap different = scoped(offline, "product").startTimeout(java.time.Duration.ofMillis(500)).buildAndStart()) {
                fail("Different deployment must not load the pre snapshot");
            } catch (java.util.concurrent.ExecutionException expected) {
                assertTrue(expected.getCause().getCause() instanceof java.nio.file.NoSuchFileException);
            }
        } finally { server.shutdownNow(); }
    }

    @Test public void corruptFetchExposesChecksumFailureWithoutInstallingTheSnapshot() throws Exception {
        Server server = serve("primary", new java.util.concurrent.atomic.AtomicReference<>(), ByteString.EMPTY);
        try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + server.getPort()),
                "test", "checksum", false, cache.getRoot().toPath())) {
            client.subscribeOptional("order").start(5000, 0);
            KaerConfig order = client.getConfig("order");
            waitUntil(() -> "CHECKSUM_FAILED".equals(order.health().lastError));
            assertEquals(ConfigHealth.LoadState.FAILED, order.health().loadState);
            assertFalse(order.health().hasSnapshot());
        } finally { server.shutdownNow(); }
    }

    private KaerBootstrap.Builder scoped(EndpointProvider provider, String scope) {
        return KaerBootstrap.builder().endpointProvider(provider).token("test").instance("same-node")
                .cacheDir(cache.getRoot().toPath()).cacheScope(scope).tls(false).required("order")
                .maxCacheAge(java.time.Duration.ofMinutes(1));
    }

    @Test public void lateWholeSetRegistrationGetsOneBaselineBeforeLaterChange() throws Exception {
        Server first = serve("first");
        Server second = serve("second");
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        java.util.List<String> received = new java.util.concurrent.CopyOnWriteArrayList<>();
        try (KaerClient client = new KaerClient(new DirectEndpoints("local@127.0.0.1:" + first.getPort()
                + ",remote@127.0.0.1:" + second.getPort(), "local"), "test", "late", false, cache.getRoot().toPath())) {
            client.subscribe("order");
            KaerConfig order = client.getConfig("order");
            order.onChange(event -> {
                if (event.isInitial()) {
                    try { release.await(8, TimeUnit.SECONDS); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                }
            });
            client.start(5000, 0);
            order.onChange(event -> received.add((event.isInitial() ? "baseline " : "update ")
                    + event.getChange("source").getNewValue()));
            first.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            waitUntil(() -> "second".equals(order.getRequired("source")));
            release.countDown();
            waitUntil(() -> order.health().isHealthy());
            assertEquals(java.util.Arrays.asList("baseline first", "update second"), received);
        } finally {
            release.countDown();
            first.shutdownNow();
            second.shutdownNow();
        }
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < end) Thread.sleep(10);
        assertTrue(condition.getAsBoolean());
    }

    /** 每个测试服务发布带自身标识的快照，通过 SDK 读到的值断言实际连接目标。 */
    private Server serve(String source) throws Exception {
        return serve(source, new java.util.concurrent.atomic.AtomicReference<>());
    }

    private Server serve(String source, java.util.concurrent.atomic.AtomicReference<Wire.ClientReport> first) throws Exception {
        return serve(source, first, ByteString.copyFromUtf8("source=" + source));
    }

    private Server serve(String source, java.util.concurrent.atomic.AtomicReference<Wire.ClientReport> first,
            ByteString responseContent) throws Exception {
        ByteString content = ByteString.copyFromUtf8("source=" + source);
        Wire.Target target = Wire.Target.newBuilder().setDataSetId("order").setVersion(1)
                .setRevision(1).setSha256(Rpc.digest(content.toByteArray())).build();
        ServerServiceDefinition service = ServerServiceDefinition.builder(Rpc.SERVICE)
                .addMethod(Rpc.WATCH, ServerCalls.asyncBidiStreamingCall(out -> new StreamObserver<Wire.ClientReport>() {
                    boolean sent;
                    public void onNext(Wire.ClientReport report) {
                        if (!sent) { sent = true; first.set(report); out.onNext(target); }
                    }
                    public void onError(Throwable failure) {}
                    public void onCompleted() { out.onCompleted(); }
                }))
                .addMethod(Rpc.FETCH, ServerCalls.asyncUnaryCall((request,out) -> {
                    out.onNext(Wire.Snapshot.newBuilder().setTarget(target).setContent(responseContent).build());
                    out.onCompleted();
                })).build();
        return ServerBuilder.forPort(0).addService(service).build().start();
    }
}
