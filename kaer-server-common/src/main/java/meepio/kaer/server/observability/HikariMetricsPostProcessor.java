package meepio.kaer.server.observability;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;

/**
 * 为 Spring Boot 自动创建的 HikariCP 连接池接入 Micrometer 指标。
 *
 * <p>项目不依赖 Actuator，Spring Boot 不会自动把连接池绑定到指标注册表。这里在连接池 Bean
 * 初始化完成后注入本节点的 MeterRegistry，HikariCP 会通过自身的 MicrometerMetricsTrackerFactory
 * 暴露 active、idle、pending、acquire、usage 和 timeout 等标准指标。若外部已经配置注册表则保持原样，
 * 避免重复注册。</p>
 */
final class HikariMetricsPostProcessor implements BeanPostProcessor {
    /** 延迟获取指标注册表，避免 BeanPostProcessor 早期实例化触发不必要的依赖初始化。 */
    private final ObjectProvider<PrometheusMeterRegistry> registries;

    /** 保存延迟解析的指标注册表提供器。 */
    HikariMetricsPostProcessor(ObjectProvider<PrometheusMeterRegistry> registries) {
        this.registries = registries;
    }

    /** 在 HikariDataSource 初始化完成后注入指标注册表；其他 Bean 原样返回。 */
    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (!(bean instanceof HikariDataSource)) return bean;
        HikariDataSource dataSource = (HikariDataSource) bean;
        // 外部框架已经绑定过注册表时保持既有绑定，HikariCP 也只允许设置一次。
        if (dataSource.getMetricRegistry() != null) return bean;
        PrometheusMeterRegistry registry = registries.getIfAvailable();
        if (registry == null) return bean;
        try {
            dataSource.setMetricRegistry(registry);
        } catch (IllegalStateException ignored) {
            // 连接池已被其它组件提前绑定指标注册表时，保持原绑定不中断启动。
        }
        return bean;
    }
}
