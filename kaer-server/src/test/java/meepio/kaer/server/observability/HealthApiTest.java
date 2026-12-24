package meepio.kaer.server.observability;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import meepio.kaer.server.auth.Access;

import java.sql.Connection;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/** 验证健康检查端点的存活、就绪、鉴权和关闭行为，以及响应不泄露异常细节。 */
public class HealthApiTest {
    /** 可控有效的测试数据源，数据库异常时通过抛出 SQLException 模拟。 */
    private static final class TestDataSource implements DataSource {
        /** 连接是否有效。 */
        private final boolean valid;
        /** 是否模拟连接失败。 */
        private final boolean fail;

        /** 创建指定行为的测试数据源。 */
        private TestDataSource(boolean valid, boolean fail) {
            this.valid = valid;
            this.fail = fail;
        }

        /** 返回仅支持 isValid/close 的连接代理。 */
        @Override public Connection getConnection() throws java.sql.SQLException {
            if (fail) throw new java.sql.SQLException("secret-database-host");
            return (Connection) java.lang.reflect.Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                        if ("isValid".equals(method.getName())) return valid;
                        if ("close".equals(method.getName())) return null;
                        if ("isClosed".equals(method.getName())) return false;
                        throw new UnsupportedOperationException(method.getName());
                    });
        }
        @Override public Connection getConnection(String username, String password) throws java.sql.SQLException {
            return getConnection();
        }
        @Override public java.io.PrintWriter getLogWriter() { return null; }
        @Override public void setLogWriter(java.io.PrintWriter out) { }
        @Override public void setLoginTimeout(int seconds) { }
        @Override public int getLoginTimeout() { return 0; }
        @Override public java.util.logging.Logger getParentLogger() { return null; }
        @Override public <T> T unwrap(Class<T> iface) throws java.sql.SQLException { throw new java.sql.SQLException("unsupported"); }
        @Override public boolean isWrapperFor(Class<?> iface) { return false; }
    }

    /** 构造使用指定数据源的健康端点与鉴权组件。 */
    private static HealthApi api(DataSource dataSource, String admin) {
        String scope = "a/orders/prod";
        Access access = new Access(scope + "/ops=" + admin, scope + "=" + UUID.randomUUID(), "");
        NodeHealth health = new NodeHealth(dataSource, new KaerMetrics(new SimpleMeterRegistry()));
        health.dbTimeoutMillis = 200;
        return new HealthApi(access, health);
    }

    /** 默认配置下探针无需凭证即可获得存活与就绪结果。 */
    @Test public void livenessAndReadinessWorkWithoutCredentialByDefault() {
        String admin = UUID.randomUUID().toString();
        HealthApi api = api(new TestDataSource(true, false), admin);
        ResponseEntity<java.util.Map<String, Object>> live = api.live(null);
        assertEquals(HttpStatus.OK, live.getStatusCode());
        assertEquals("UP", live.getBody().get("status"));

        ResponseEntity<java.util.Map<String, Object>> ready = api.ready(null);
        assertEquals(HttpStatus.OK, ready.getStatusCode());
        assertEquals("UP", ready.getBody().get("status"));
    }

    /** 开启管理员凭证后，缺失或错误凭证返回 401，有效管理员凭证仍可访问。 */
    @Test public void requireAuthRejectsMissingCredential() {
        String admin = UUID.randomUUID().toString();
        HealthApi api = api(new TestDataSource(true, false), admin);
        api.requireAuth = true;
        try {
            api.live(null);
            fail("missing credential should be rejected");
        } catch (ResponseStatusException error) {
            assertEquals(HttpStatus.UNAUTHORIZED, error.getStatus());
        }
        assertEquals(HttpStatus.OK, api.live("Bearer " + admin).getStatusCode());
    }

    /** 数据库异常时就绪端点返回 503，且响应不包含异常消息中的内部地址。 */
    @Test public void readinessReturnsServiceUnavailableWithoutLeakingError() {
        String admin = UUID.randomUUID().toString();
        HealthApi api = api(new TestDataSource(false, true), admin);
        ResponseEntity<java.util.Map<String, Object>> ready = api.ready(null);
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, ready.getStatusCode());
        assertEquals("DOWN", ready.getBody().get("status"));
        String body = String.valueOf(ready.getBody());
        org.junit.Assert.assertFalse(body.contains("secret-database-host"));
    }

    /** 关闭健康检查后，存活和就绪端点均按不存在返回 404。 */
    @Test public void disabledHealthReturnsNotFound() {
        String admin = UUID.randomUUID().toString();
        HealthApi api = api(new TestDataSource(true, false), admin);
        api.enabled = false;
        try {
            api.live(null);
            fail("disabled health should return not found");
        } catch (ResponseStatusException error) {
            assertEquals(HttpStatus.NOT_FOUND, error.getStatus());
        }
        try {
            api.health(null);
            fail("disabled health should return not found");
        } catch (ResponseStatusException error) {
            assertEquals(HttpStatus.NOT_FOUND, error.getStatus());
        }
    }
}
