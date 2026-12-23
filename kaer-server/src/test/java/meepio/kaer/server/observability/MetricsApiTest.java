package meepio.kaer.server.observability;

import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import meepio.kaer.server.auth.Access;

import java.util.UUID;
import org.junit.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.Assert.*;

/** 验证 Prometheus 指标端点的文本输出、管理员鉴权和关闭开关。 */
public class MetricsApiTest {
    /** 使用指定管理员凭证抓取指标时应返回 Prometheus 文本格式和实际计数。 */
    @Test public void scrapeReturnsPrometheusTextForAdmin() {
        String admin = UUID.randomUUID().toString();
        String client = UUID.randomUUID().toString();
        String scope = "a/orders/prod";
        Access access = new Access(scope + "/ops=" + admin, scope + "=" + client, "");
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new KaerMetrics(registry).targetSent();
        MetricsApi api = new MetricsApi(access, registry);
        ResponseEntity<String> response = api.scrape("Bearer " + admin);
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertTrue(response.getHeaders().getContentType().toString().startsWith("text/plain"));
        assertTrue(response.getBody().contains("kaer_distribution_targets_sent_total 1.0"));
        assertTrue(response.getBody().contains("kaer_distribution_active_watches"));
        try {
            api.scrape(null);
            fail("missing admin credential should fail");
        } catch (ResponseStatusException error) {
            assertEquals(HttpStatus.UNAUTHORIZED, error.getStatus());
        }
    }

    /** 关闭采集开关后请求返回 404，不暴露内部指标。 */
    @Test public void disabledMetricsReturnNotFound() {
        String admin = UUID.randomUUID().toString();
        String scope = "a/orders/prod";
        Access access = new Access(scope + "/ops=" + admin, scope + "=" + UUID.randomUUID(), "");
        MetricsApi api = new MetricsApi(access, new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
        api.enabled = false;
        try {
            api.scrape("Bearer " + admin);
            fail("disabled metrics should fail");
        } catch (ResponseStatusException error) {
            assertEquals(HttpStatus.NOT_FOUND, error.getStatus());
        }
    }
}
