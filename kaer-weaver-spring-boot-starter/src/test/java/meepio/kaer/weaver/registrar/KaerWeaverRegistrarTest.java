package meepio.kaer.weaver.registrar;

import com.meepio.middleware.weaver.proto.InstanceRegistration;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** KaerWeaverRegistrar 单元测试：必填配置校验与注册载荷构造。 */
public class KaerWeaverRegistrarTest {

    /** 缺少 endpoints 时构造阶段 fail-fast。 */
    @Test
    public void rejectsEmptyEndpoints() {
        KaerWeaverProperties props = new KaerWeaverProperties();
        props.setEnabled(true);
        try {
            new KaerWeaverRegistrar(props, "127.0.0.1", 9080, "bj");
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("kaer.weaver.endpoints"));
        }
    }

    /** 默认值：service=kaer-server、namespace/cluster=default、host/port/zone 回退 kaer gRPC 与 local-zone。 */
    @Test
    public void buildsDefaultRegistration() {
        KaerWeaverProperties props = new KaerWeaverProperties();
        props.setEndpoints(Arrays.asList("127.0.0.1:9090"));
        props.setMetadata(new HashMap<String, String>());
        props.getMetadata().put("role", "distributor");
        InstanceRegistration registration = KaerWeaverRegistrar.buildRegistration(props, "127.0.0.1", 9080, " bj ");
        assertEquals("default", registration.getServiceKey().getNamespace());
        assertEquals("default", registration.getServiceKey().getGroup());
        assertEquals("kaer-server", registration.getServiceKey().getServiceName());
        assertEquals("default", registration.getCluster());
        assertEquals("127.0.0.1", registration.getHost());
        assertEquals(9080, registration.getPort());
        assertEquals("bj", registration.getZone());
        assertEquals("grpc", registration.getProtocol());
        assertEquals("distributor", registration.getMetadataMap().get("role"));
    }

    /** 显式 kaer.weaver.host/port/service/namespace/cluster 覆盖默认值。 */
    @Test
    public void explicitPropertiesOverrideDefaults() {
        KaerWeaverProperties props = new KaerWeaverProperties();
        props.setEndpoints(Arrays.asList("127.0.0.1:9090"));
        props.setNamespace("prod");
        props.setGroup("gray");
        props.setCluster("sh");
        props.setService("kaer-distributor");
        props.setHost("10.0.0.5");
        props.setPort(19080);
        props.setZone("sh");
        InstanceRegistration registration = KaerWeaverRegistrar.buildRegistration(props, "0.0.0.0", 9080, "bj");
        assertEquals("prod", registration.getServiceKey().getNamespace());
        assertEquals("gray", registration.getServiceKey().getGroup());
        assertEquals("sh", registration.getCluster());
        assertEquals("kaer-distributor", registration.getServiceKey().getServiceName());
        assertEquals("10.0.0.5", registration.getHost());
        assertEquals(19080, registration.getPort());
        assertEquals("sh", registration.getZone());
    }

    /** 端口非法（0 或超范围）时注册载荷构造失败。 */
    @Test
    public void rejectsInvalidPort() {
        KaerWeaverProperties props = new KaerWeaverProperties();
        props.setEndpoints(Arrays.asList("127.0.0.1:9090"));
        try {
            KaerWeaverRegistrar.buildRegistration(props, "127.0.0.1", 0, "");
            fail("expected IllegalStateException");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("port"));
        }
    }
}
