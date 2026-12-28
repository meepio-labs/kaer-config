package meepio.kaer.discovery;

import meepio.kaer.client.EndpointProvider;
import meepio.kaer.client.EndpointProviderSettings;
import meepio.kaer.client.EndpointProviders;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/** 验证 DiscoveryEndpointProviderFactory 在反射创建适配客户端后注入部署配置。 */
public class DiscoveryClientConfigureTest {

    @Test
    public void factoryPassesSettingsToDiscoveryClient() {
        ConfigRecordingClient.reset();
        Map<String, String> values = new HashMap<String, String>();
        values.put(EndpointProviders.PROVIDER_PROPERTY, DiscoveryEndpointProviderFactory.class.getName());
        values.put(DiscoveryEndpointProviderFactory.CLIENT_PROPERTY, ConfigRecordingClient.class.getName());
        values.put("kaer.discovery.custom", "value-1");
        EndpointProvider provider = EndpointProviders.create(new EndpointProviderSettings() {
            @Override
            public String get(String key) {
                return values.get(key);
            }
        });
        try {
            assertNotNull(ConfigRecordingClient.captured);
            assertEquals("value-1", ConfigRecordingClient.captured.get("kaer.discovery.custom"));
        } finally {
            EndpointProviders.close(provider);
        }
    }

    /** 由反射实例化的测试客户端：记录注入的配置并返回固定端点。 */
    public static final class ConfigRecordingClient implements DiscoveryClient {
        static volatile EndpointProviderSettings captured;

        static void reset() {
            captured = null;
        }

        public ConfigRecordingClient() {
        }

        @Override
        public void configure(EndpointProviderSettings settings) {
            captured = settings;
        }

        @Override
        public List<DiscoveredEndpoint> lookup(String serviceName) {
            return Collections.singletonList(
                    new DiscoveredEndpoint(InetSocketAddress.createUnresolved("127.0.0.1", 9080), ""));
        }
    }
}
