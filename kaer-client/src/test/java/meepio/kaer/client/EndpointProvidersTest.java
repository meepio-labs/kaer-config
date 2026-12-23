package meepio.kaer.client;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Test;
import static org.junit.Assert.*;

public class EndpointProvidersTest {
    @Test public void defaultsToDirectEndpointsWhenDiscoveryPluginIsNotConfigured() {
        Map<String, String> values = new HashMap<>();
        values.put("kaer.endpoints", "bj@127.0.0.1:9080,sh@127.0.0.1:9081");
        values.put("kaer.local-zone", "bj");
        EndpointProvider provider = EndpointProviders.create(settings(values));
        assertEquals(2, provider.endpoints().size());
        assertTrue(provider.isLocal(InetSocketAddress.createUnresolved("127.0.0.1", 9080)));
    }

    @Test public void createsConfiguredFactoryAndPassesAllSettings() {
        Map<String, String> values = new HashMap<>();
        values.put(EndpointProviders.PROVIDER_PROPERTY, RecordingFactory.class.getName());
        values.put("kaer.discovery.custom", "value");
        RecordingFactory.settings = null;
        EndpointProvider provider = EndpointProviders.create(settings(values));
        assertNotNull(RecordingFactory.settings);
        assertEquals("value", RecordingFactory.settings.get("kaer.discovery.custom"));
        assertEquals("127.0.0.1", provider.endpoints().get(0).getHostString());
    }

    @Test public void requiresEndpointsWhenNoDiscoveryPluginIsConfigured() {
        try {
            EndpointProviders.create(settings(new HashMap<String, String>()));
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("kaer.endpoints"));
        }
    }

    @Test public void rejectsProviderClassThatDoesNotImplementFactory() {
        Map<String, String> values = new HashMap<>();
        values.put(EndpointProviders.PROVIDER_PROPERTY, String.class.getName());
        try {
            EndpointProviders.create(settings(values));
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("EndpointProviderFactory"));
        }
    }

    @Test public void routerCloseReleasesAutoCloseableProvider() {
        final AtomicBoolean closed = new AtomicBoolean();
        EndpointProvider provider = new AutoCloseableProvider(closed);
        EndpointRouter router = new EndpointRouter(provider, EndpointLoadBalancers.random(), "one");
        router.close();
        assertTrue(closed.get());
    }

    private static EndpointProviderSettings settings(final Map<String, String> values) {
        return new EndpointProviderSettings() {
            @Override public String get(String key) { return values.get(key); }
        };
    }

    /** 由反射加载的测试工厂，验证配置项可以完整传给插件。 */
    public static final class RecordingFactory implements EndpointProviderFactory {
        static EndpointProviderSettings settings;

        @Override public EndpointProvider create(EndpointProviderSettings value) {
            settings = value;
            return new DirectEndpoints("127.0.0.1:19080");
        }
    }

    /** 模拟注册中心插件，验证客户端关闭时会释放其后台刷新线程。 */
    private static final class AutoCloseableProvider implements EndpointProvider, AutoCloseable {
        private final AtomicBoolean closed;

        AutoCloseableProvider(AtomicBoolean closed) { this.closed = closed; }

        @Override public List<InetSocketAddress> endpoints() {
            return Collections.singletonList(InetSocketAddress.createUnresolved("127.0.0.1", 9080));
        }

        @Override public void close() { closed.set(true); }
    }
}
