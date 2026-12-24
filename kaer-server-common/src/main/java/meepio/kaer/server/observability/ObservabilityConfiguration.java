package meepio.kaer.server.observability;

import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 服务端可观测性基础配置。
 *
 * <p>项目一期不依赖 Actuator，这里显式创建 Prometheus 注册表，
 * 由 {@code /internal/metrics} 以标准 Prometheus 文本格式暴露指标。
 * 同时绑定 JVM/进程运行时指标和 HikariCP 连接池指标，并为节点角色附加
 * 低基数标签 {@code kaer_role}，便于 Prometheus 告警和 Grafana 面板按角色过滤。</p>
 */
@Configuration
public class ObservabilityConfiguration {
    /**
     * 创建本节点的 Prometheus 指标注册表。
     *
     * <p>若后续引入 Actuator 或其它注册表，已有 MeterRegistry 时会自动退让，避免重复注册。
     * {@code kaer.node.role} 为空时不附加角色标签，兼容未显式配置角色的已有部署和测试。</p>
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(PrometheusMeterRegistry.class)
    public PrometheusMeterRegistry kaerPrometheusMeterRegistry(
            @Value("${kaer.node.role:}") String nodeRole) {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        String role = nodeRole == null ? "" : nodeRole.trim();
        if (!role.isEmpty()) {
            registry.config().commonTags("kaer_role", role);
        }
        return registry;
    }

    /** 绑定 JVM、线程、GC、CPU 和进程运行时长等运行时指标，并在关闭时解除监听器。 */
    @Bean(destroyMethod = "close")
    public KaerRuntimeMetrics kaerRuntimeMetrics(PrometheusMeterRegistry registry) {
        KaerRuntimeMetrics metrics = new KaerRuntimeMetrics();
        metrics.bindTo(registry);
        return metrics;
    }

    /** 注册连接池指标后置处理器，为 Spring Boot 自动创建的 HikariDataSource 注入指标注册表。 */
    @Bean
    public static BeanPostProcessor kaerHikariMetricsPostProcessor(
            ObjectProvider<PrometheusMeterRegistry> registries) {
        return new HikariMetricsPostProcessor(registries);
    }
}
