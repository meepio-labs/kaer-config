package meepio.kaer.weaver.registrar;

import com.meepio.middleware.weaver.sdk.WeaverClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Kaer 自动注册 Weaver 的 Spring Boot 自动配置。
 *
 * <p>仅当 {@code kaer.weaver.enabled=true} 时生效；默认关闭，不影响现有 Kaer 部署。
 * 通过 {@code META-INF/spring.factories} 在 Spring Boot 2.x 应用（kaer-distributor / kaer-server）中自动装配。</p>
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass({WeaverClient.class, SmartLifecycle.class})
@ConditionalOnProperty(prefix = "kaer.weaver", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(KaerWeaverProperties.class)
public class KaerWeaverRegistrarAutoConfiguration {

    /**
     * 创建 Kaer→Weaver 注册生命周期组件。
     *
     * @param properties 注册配置
     * @param grpcHost   Kaer gRPC 监听主机（配置缺失时回退 127.0.0.1）
     * @param grpcPort   Kaer gRPC 监听端口（配置缺失时回退 9080）
     * @param localZone  Kaer 本地机房（kaer.local-zone）
     * @return 注册组件 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public KaerWeaverRegistrar kaerWeaverRegistrar(KaerWeaverProperties properties,
                                                   @Value("${kaer.grpc.host:127.0.0.1}") String grpcHost,
                                                   @Value("${kaer.grpc.port:9080}") int grpcPort,
                                                   @Value("${kaer.local-zone:}") String localZone) {
        return new KaerWeaverRegistrar(properties, grpcHost, grpcPort, localZone);
    }
}
