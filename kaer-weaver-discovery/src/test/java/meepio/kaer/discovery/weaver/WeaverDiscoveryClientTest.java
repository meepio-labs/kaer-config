package meepio.kaer.discovery.weaver;

import com.meepio.middleware.weaver.proto.HealthStatus;
import com.meepio.middleware.weaver.proto.InstanceKey;
import com.meepio.middleware.weaver.proto.InstanceView;
import com.meepio.middleware.weaver.proto.ServiceKey;
import meepio.kaer.client.EndpointProviderSettings;
import meepio.kaer.discovery.DiscoveredEndpoint;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * WeaverDiscoveryClient 单元测试：配置校验与发现端点转换（健康/启用过滤、zone 映射、确定性排序）。
 */
public class WeaverDiscoveryClientTest {

    /** 缺少 endpoints 配置必须在 configure 阶段 fail-fast。 */
    @Test
    public void rejectsMissingEndpoints() {
        WeaverDiscoveryClient client = new WeaverDiscoveryClient();
        try {
            client.configure(settings(Collections.<String, String>emptyMap()));
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains(WeaverDiscoveryClient.ENDPOINTS_PROPERTY));
        } finally {
            client.close();
        }
    }

    /** 非法超时/空地址列表在 configure 阶段拒绝。 */
    @Test
    public void rejectsInvalidEndpointOrTimeout() {
        WeaverDiscoveryClient client = new WeaverDiscoveryClient();
        Map<String, String> values = new HashMap<String, String>();
        values.put(WeaverDiscoveryClient.ENDPOINTS_PROPERTY, " , ");
        try {
            client.configure(settings(values));
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("Invalid"));
        }
        values.put(WeaverDiscoveryClient.ENDPOINTS_PROPERTY, "127.0.0.1:9090");
        values.put(WeaverDiscoveryClient.RPC_TIMEOUT_PROPERTY, "0");
        try {
            client.configure(settings(values));
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("must be positive"));
        } finally {
            client.close();
        }
    }

    /** 转发端点转换：过滤 disabled 与 UNHEALTHY，映射 host/port/zone 并排序。 */
    @Test
    public void mapsAndFiltersSnapshotInstances() {
        ServiceKey serviceKey = ServiceKey.newBuilder()
                .setNamespace("default").setGroup("default").setServiceName("kaer-server").build();
        InstanceView healthyB = view(serviceKey, "10.0.0.2", 9080, true, HealthStatus.HEALTHY, "sh");
        InstanceView healthyA = view(serviceKey, "10.0.0.1", 9080, true, HealthStatus.HEALTHY, "bj");
        InstanceView disabled = view(serviceKey, "10.0.0.3", 9080, false, HealthStatus.HEALTHY, "bj");
        InstanceView unhealthy = view(serviceKey, "10.0.0.4", 9080, true, HealthStatus.UNHEALTHY, "bj");

        List<DiscoveredEndpoint> endpoints = WeaverDiscoveryClient.toDiscoveredEndpoints(
                Arrays.asList(healthyB, disabled, unhealthy, healthyA));
        assertEquals(2, endpoints.size());
        assertEquals("10.0.0.1", endpoints.get(0).address().getHostString());
        assertEquals(9080, endpoints.get(0).address().getPort());
        assertEquals("bj", endpoints.get(0).zone());
        assertEquals("10.0.0.2", endpoints.get(1).address().getHostString());
        assertEquals("sh", endpoints.get(1).zone());

        // cluster 为实例属性：指定过滤条件时只返回该 cluster 的实例。
        InstanceView blue = healthyA.toBuilder().setCluster("blue").build();
        InstanceView green = healthyB.toBuilder().setCluster("green").build();
        List<DiscoveredEndpoint> filtered = WeaverDiscoveryClient.toDiscoveredEndpoints(
                Arrays.asList(blue, green), "blue");
        assertEquals(1, filtered.size());
        assertEquals("10.0.0.1", filtered.get(0).address().getHostString());
    }

    /** 未配置 lookup 必须 fail-fast，且 close 后幂等。 */
    @Test
    public void lookupBeforeConfigureFailsAndCloseIsIdempotent() throws Exception {
        WeaverDiscoveryClient client = new WeaverDiscoveryClient();
        try {
            client.lookup("kaer-server");
            fail("expected IllegalStateException");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("not configured"));
        }
        client.close();
        client.close();
    }

    private static InstanceView view(ServiceKey serviceKey, String host, int port, boolean enabled,
                                     HealthStatus health, String zone) {
        return InstanceView.newBuilder()
                .setKey(InstanceKey.newBuilder().setServiceKey(serviceKey).setHost(host).setPort(port))
                .setEnabled(enabled)
                .setHealth(health)
                .setZone(zone)
                .build();
    }

    private static EndpointProviderSettings settings(final Map<String, String> values) {
        return new EndpointProviderSettings() {
            @Override
            public String get(String key) {
                return values.get(key);
            }
        };
    }
}
