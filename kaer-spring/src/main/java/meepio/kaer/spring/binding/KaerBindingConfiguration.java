package meepio.kaer.spring.binding;

import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Role;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;

/** Spring 绑定配置入口，注册基础设施 Bean，使三个处理器共享同一张绑定表。 */
@Configuration(proxyBeanMethods = false)
public class KaerBindingConfiguration {
    /** 扫描业务 Bean 的监听方法，并交给 Kaer 监听表分发。 */
    @Bean
    public static SpringKaerListeners kaerListeners(org.springframework.beans.factory.config.ConfigurableListableBeanFactory beans) {
        return new SpringKaerListeners(beans);
    }

    /** 提供当前上下文的绑定表，刷新桥通过类型查找此 Bean。 */
    @Bean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    public static BindingRegistry kaerBindingRegistry(ConfigurableEnvironment environment) {
        return new BindingRegistry(environment.getConversionService());
    }

    /** 注册普通 Kaer 属性的初始绑定与动态刷新处理器。 */
    @Bean
    public static KaerValueProcessor kaerValueProcessor(BindingRegistry registry, ConfigurableEnvironment environment) {
        return new KaerValueProcessor(registry, environment);
    }

    /** 注册 JSON 属性的类型感知处理器。 */
    @Bean
    public static KaerJsonValueProcessor kaerJsonValueProcessor(BindingRegistry registry, ConfigurableEnvironment environment) {
        return new KaerJsonValueProcessor(registry, environment);
    }

    /** 注册 Spring 占位符字段的动态刷新支持。 */
    @Bean
    public static SpringValueProcessor springValueProcessor(BindingRegistry registry, ConfigurableEnvironment environment) {
        return new SpringValueProcessor(registry, environment);
    }
}
