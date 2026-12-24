package meepio.kaer.server.observability;

import io.micrometer.prometheus.PrometheusMeterRegistry;

import javax.sql.DataSource;
import org.junit.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;
import static org.junit.Assert.assertTrue;

/** 验证可观测性配置能够真实创建指标注册表、绑定 JVM 指标和 HikariCP 连接池指标。 */
public class ObservabilityIntegrationTest {
    /** 最小测试应用，只加载自动配置和可观测性配置，不启动 Web 端口和分发服务。 */
    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(ObservabilityConfiguration.class)
    static class ObservabilityTestApp {
    }

    /** 启动最小上下文并抓取指标文本，确认角色标签、JVM 进程指标和连接池指标均已注册。 */
    @Test public void bindsRuntimeRoleAndHikariMetrics() throws Exception {
        String url = "jdbc:h2:mem:kaer_obs_" + java.util.UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(ObservabilityTestApp.class)
                .web(WebApplicationType.NONE)
                .run(
                        "--kaer.node.role=distributor",
                        "--spring.datasource.url=" + url,
                        "--spring.datasource.username=sa",
                        "--spring.datasource.password=",
                        "--spring.datasource.driver-class-name=org.h2.Driver")) {
            // 获取一次连接触发 HikariCP 连接池真正启动，连接池指标才会创建。
            DataSource dataSource = context.getBean(DataSource.class);
            try (java.sql.Connection ignored = dataSource.getConnection()) {
                // 触达连接池即可。
            }

            PrometheusMeterRegistry registry = context.getBean(PrometheusMeterRegistry.class);
            String scrape = registry.scrape();
            assertTrue("role tag should be attached to metrics",
                    scrape.contains("kaer_role=\"distributor\""));
            assertTrue("JVM memory metrics should be registered",
                    scrape.contains("jvm_memory_used_bytes"));
            assertTrue("process uptime metrics should be registered",
                    scrape.contains("process_uptime_seconds"));
            assertTrue("HikariCP metrics should be registered",
                    scrape.contains("hikaricp_connections"));
        }
    }
}
