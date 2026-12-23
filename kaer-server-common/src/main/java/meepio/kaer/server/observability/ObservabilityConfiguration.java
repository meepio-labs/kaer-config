package meepio.kaer.server.observability;

import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 服务端可观测性基础配置。
 *
 * <p>项目一期不依赖 Actuator，这里显式创建 Prometheus 注册表，
 * 由 {@code /internal/metrics} 以标准 Prometheus 文本格式暴露指标。</p>
 */
@Configuration
public class ObservabilityConfiguration {
    /**
     * 创建本节点的 Prometheus 指标注册表。
     * 若后续引入 Actuator 或其它注册表，已有 MeterRegistry 时会自动退让，避免重复注册。
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(PrometheusMeterRegistry.class)
    public PrometheusMeterRegistry kaerPrometheusMeterRegistry() {
        return new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    }
}
