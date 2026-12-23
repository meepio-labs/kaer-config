package meepio.kaer.discovery;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import meepio.kaer.client.EndpointProvider;
import meepio.kaer.client.EndpointProviderSettings;
import meepio.kaer.client.EndpointProviders;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

public class DiscoveryEndpointProviderFactoryTest {
    @Before public void resetFakeClient() {
        FakeDiscoveryClient.result = Collections.singletonList(
                new DiscoveredEndpoint(InetSocketAddress.createUnresolved("127.0.0.1", 9080), "bj"));
        FakeDiscoveryClient.failure = null;
        FakeDiscoveryClient.closes = 0;
    }

    @Test public void endpointProvidersLoadsFactoryThroughReflection() {
        Map<String, String> values = new HashMap<>();
        values.put(EndpointProviders.PROVIDER_PROPERTY, DiscoveryEndpointProviderFactory.class.getName());
        values.put(DiscoveryEndpointProviderFactory.CLIENT_PROPERTY, FakeDiscoveryClient.class.getName());
        values.put("kaer.local-zone", "bj");
        EndpointProvider provider = EndpointProviders.create(settings(values));
        try {
            assertEquals(1, provider.endpoints().size());
            assertTrue(provider.isLocal(InetSocketAddress.createUnresolved("127.0.0.1", 9080)));
            assertEquals(1, FakeDiscoveryClient.lookups);
        } finally {
            EndpointProviders.close(provider);
        }
        assertEquals(1, FakeDiscoveryClient.closes);
    }

    @Test public void discoveryFailureFallsBackToStaticEndpoints() {
        FakeDiscoveryClient.failure = new IllegalStateException("registry unavailable");
        Map<String, String> values = new HashMap<>();
        values.put(EndpointProviders.PROVIDER_PROPERTY, DiscoveryEndpointProviderFactory.class.getName());
        values.put(DiscoveryEndpointProviderFactory.CLIENT_PROPERTY, FakeDiscoveryClient.class.getName());
        values.put("kaer.endpoints", "bj@127.0.0.9:19080");
        values.put("kaer.local-zone", "bj");
        EndpointProvider provider = EndpointProviders.create(settings(values));
        try {
            assertEquals(1, provider.endpoints().size());
            assertEquals("127.0.0.9", provider.endpoints().get(0).getHostString());
            assertTrue(provider.isLocal(InetSocketAddress.createUnresolved("127.0.0.9", 19080)));
        } finally {
            EndpointProviders.close(provider);
        }
    }

    @Test public void missingDiscoveryClientIsRejected() {
        Map<String, String> values = new HashMap<>();
        values.put(EndpointProviders.PROVIDER_PROPERTY, DiscoveryEndpointProviderFactory.class.getName());
        try {
            EndpointProviders.create(settings(values));
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("kaer.discovery.client"));
        }
    }

    private static EndpointProviderSettings settings(final Map<String, String> values) {
        return new EndpointProviderSettings() {
            @Override public String get(String key) {
                return values.get(key);
            }
        };
    }

    /** 由反射实例化的测试客户端，必须保持 public 无参构造器。 */
    public static final class FakeDiscoveryClient implements DiscoveryClient {
        static volatile List<DiscoveredEndpoint> result;
        static volatile Exception failure;
        static volatile int lookups;
        static volatile int closes;

        public FakeDiscoveryClient() {
        }

        @Override public List<DiscoveredEndpoint> lookup(String serviceName) throws Exception {
            lookups++;
            if (failure != null)
                throw failure;
            return result;
        }

        @Override public void close() {
            closes++;
        }
    }
}
