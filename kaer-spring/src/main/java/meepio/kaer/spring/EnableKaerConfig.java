package meepio.kaer.spring;

import meepio.kaer.spring.binding.KaerBindingConfiguration;
import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.context.annotation.Import;

/** 在普通 Spring 配置类上启用 Kaer。连接参数及订阅集从该上下文的 Environment 获取。 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Import({KaerSpringBootstrap.class, KaerBindingConfiguration.class})
public @interface EnableKaerConfig {
}
