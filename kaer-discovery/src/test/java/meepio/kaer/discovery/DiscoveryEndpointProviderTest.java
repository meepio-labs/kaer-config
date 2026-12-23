package meepio.kaer.discovery;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import meepio.kaer.client.DirectEndpoints;
import org.junit.Test;
import static org.junit.Assert.*;

public class DiscoveryEndpointProviderTest {
    @Test public void startLoadsSnapshotAndClassifiesLocalZone() {
        FakeDiscoveryClient client = new FakeDiscoveryClient();
        client.result = Arrays.asList(
                new DiscoveredEndpoint(address("127.0.0.1", 9080), "bj"),
                new DiscoveredEndpoint(address("127.0.0.2", 9081), "sh"));
        DiscoveryEndpointProvider provider = new DiscoveryEndpointProvider(client, "kaer-server", "bj", 60000, null);
        try {
            provider.start(1000);
            assertEquals(2, provider.endpoints().size());
            assertTrue(provider.isLocal(address("127.0.0.1", 9080)));
            assertFalse(provider.isLocal(address("127.0.0.2", 9081)));
            assertNull(provider.lastError());
        } finally {
            provider.close();
        }
    }

    @Test public void failedOrEmptyRefreshKeepsPreviousSnapshot() {
        FakeDiscoveryClient client = new FakeDiscoveryClient();
        client.result = Collections.singletonList(new DiscoveredEndpoint(address("127.0.0.1", 9080), "bj"));
        DiscoveryEndpointProvider provider = new DiscoveryEndpointProvider(client, "kaer-server", "bj", 60000, null);
        try {
            provider.refresh();
            assertEquals(1, provider.endpoints().size());

            client.result = Collections.emptyList();
            provider.refresh();
            assertEquals(1, provider.endpoints().size());
            assertNotNull(provider.lastError());

            client.result = null;
            client.failure = new IllegalStateException("registry unavailable");
            provider.refresh();
            assertEquals(1, provider.endpoints().size());
            assertTrue(provider.lastError().contains("registry unavailable"));
        } finally {
            provider.close();
        }
    }

    @Test public void firstFailureUsesFallbackAndRecoversToDiscoveredEndpoints() {
        FakeDiscoveryClient client = new FakeDiscoveryClient();
        client.failure = new IllegalStateException("registry unavailable");
        DirectEndpoints fallback = new DirectEndpoints("bj@127.0.0.9:19080", "bj");
        DiscoveryEndpointProvider provider = new DiscoveryEndpointProvider(
                client, "kaer-server", "bj", 60000, fallback);
        try {
            provider.start(1000);
            assertEquals(1, provider.endpoints().size());
            assertEquals("127.0.0.9", provider.endpoints().get(0).getHostString());
            assertTrue(provider.isLocal(address("127.0.0.9", 19080)));

            client.failure = null;
            client.result = Collections.singletonList(
                    new DiscoveredEndpoint(address("127.0.0.1", 9080), "bj"));
            provider.refresh();
            assertEquals("127.0.0.1", provider.endpoints().get(0).getHostString());
            assertTrue(provider.isLocal(address("127.0.0.1", 9080)));
            assertNull(provider.lastError());
        } finally {
            provider.close();
        }
    }

    @Test public void closeIsIdempotentAndClosesDiscoveryClient() {
        FakeDiscoveryClient client = new FakeDiscoveryClient();
        DiscoveryEndpointProvider provider = new DiscoveryEndpointProvider(client, "kaer-server", "", 60000, null);
        provider.start(1000);
        provider.close();
        provider.close();
        assertEquals(1, client.closes.get());
        try {
            provider.start(1000);
            fail("expected IllegalStateException");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("closed"));
        }
    }

    private static InetSocketAddress address(String host, int port) {
        return InetSocketAddress.createUnresolved(host, port);
    }

    /** 可切换成功、空结果和异常的注册中心适配客户端。 */
    private static final class FakeDiscoveryClient implements DiscoveryClient {
        volatile List<DiscoveredEndpoint> result = Collections.emptyList();
        volatile Exception failure;
        final AtomicInteger closes = new AtomicInteger();

        @Override public List<DiscoveredEndpoint> lookup(String serviceName) throws Exception {
            if (failure != null)
                throw failure;
            return result;
        }

        @Override public void close() {
            closes.incrementAndGet();
        }
    }
}
