package meepio.kaer.discovery.weaver;

import com.meepio.middleware.weaver.proto.InstanceAck;
import com.meepio.middleware.weaver.proto.InstanceRegistration;
import com.meepio.middleware.weaver.proto.ServiceKey;
import com.meepio.middleware.weaver.sdk.WeaverClient;
import com.meepio.middleware.weaver.sdk.config.SdkOptions;
import meepio.kaer.client.EndpointProviderSettings;
import meepio.kaer.discovery.DiscoveredEndpoint;
import org.junit.Assume;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 对真实 Weaver Server 的发现适配集成测试；通过系统属性 {@code weaver.it.endpoint} 或环境变量
 * {@code WEAVER_IT_ENDPOINT} 指定 gRPC 地址，未设置时跳过。
 */
public class WeaverDiscoveryClientIntegrationTest {

    @Test
    public void discoversKaerInstancesFromWeaver() throws Exception {
        String endpoint = System.getProperty("weaver.it.endpoint", System.getenv("WEAVER_IT_ENDPOINT"));
        Assume.assumeTrue("weaver.it.endpoint not configured", endpoint != null && !endpoint.trim().isEmpty());
        String serviceName = "kaer-it-" + System.nanoTime();
        ServiceKey key = ServiceKey.newBuilder()
                .setNamespace("default").setGroup("default").setServiceName(serviceName).build();

        SdkOptions writerOptions = SdkOptions.builder()
                .addEndpoint(endpoint.trim()).clientId("kaer-it-writer").build();
        WeaverClient writer = new WeaverClient(writerOptions);
        writer.start();
        try {
            InstanceRegistration registration = InstanceRegistration.newBuilder()
                    .setServiceKey(key).setHost("10.9.8.7").setPort(9080).setCluster("default").setZone("bj")
                    .putMetadata("role", "kaer-distributor").build();
            List<InstanceAck> acks = writer.register(Collections.singletonList(registration));
            assertTrue(!acks.isEmpty() && acks.get(0).getAccepted());

            WeaverDiscoveryClient discovery = new WeaverDiscoveryClient();
            Map<String, String> values = new HashMap<String, String>();
            values.put(WeaverDiscoveryClient.ENDPOINTS_PROPERTY, endpoint.trim());
            discovery.configure(new EndpointProviderSettings() {
                @Override
                public String get(String key) {
                    return values.get(key);
                }
            });
            try {
                List<DiscoveredEndpoint> endpoints = discovery.lookup(serviceName);
                assertEquals(1, endpoints.size());
                assertEquals("10.9.8.7", endpoints.get(0).address().getHostString());
                assertEquals(9080, endpoints.get(0).address().getPort());
                assertEquals("bj", endpoints.get(0).zone());
            } finally {
                discovery.close();
            }
        } finally {
            writer.close();
        }
    }
}
