package meepio.kaer.spring.binding;

import meepio.kaer.core.annotation.KaerJsonValue;
import meepio.kaer.core.annotation.KaerValue;
import meepio.kaer.spring.KaerSpringSources;
import java.lang.reflect.Modifier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.beans.PropertyValues;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.InstantiationAwareBeanPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

/** 为 Spring 自带 @Value 的可写实例字段增加热刷新，初次占位符注入仍由 Spring 执行。 */
final class SpringValueProcessor implements InstantiationAwareBeanPostProcessor {
    /** 只登记整个表达式为单个简单占位符的字段，第一组是键，第二组为可选默认值。 */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^:{}#$]+)(?::([^{}]*))?}");
    /** 与专属注解共享的变更键分发入口。 */
    private final BindingRegistry registry;
    /** 热刷新时从合并环境读取，使本地与 Kaer 的优先级在重读时仍然生效。 */
    private final ConfigurableEnvironment environment;

    /** 接入当前应用的属性环境和绑定表。 */
    SpringValueProcessor(BindingRegistry registry, ConfigurableEnvironment environment) {
        this.registry = registry;
        this.environment = environment;
    }

    /** 排除静态、final 及已用 Kaer 专属注解的字段；匹配占位符后登记重读函数。 */
    @Override
    public PropertyValues postProcessProperties(PropertyValues properties, Object bean, String name) {
        ReflectionUtils.doWithFields(ClassUtils.getUserClass(bean), field -> {
            Matcher match = PLACEHOLDER.matcher(field.getAnnotation(Value.class).value());
            if (match.matches()) {
                String key = match.group(1);
                Matcher scoped = KaerSpringSources.qualifiedName(key);
                if (scoped.matches()) {
                    registry.watchSpringField(bean, field, scoped.group(1), scoped.group(2),
                            match.group(2), () -> environment.getProperty(key));
                } else {
                    // 任一已导入数据集的同名键发生增删改，均需要重新解析 Spring 当前的胜出值。
                    registry.watchSpringField(bean, field, null, key, match.group(2), () -> environment.getProperty(key));
                }
            }
        }, field -> field.isAnnotationPresent(Value.class) && !Modifier.isStatic(field.getModifiers())
                && !Modifier.isFinal(field.getModifiers()) && !field.isAnnotationPresent(KaerValue.class)
                && !field.isAnnotationPresent(KaerJsonValue.class));
        return properties;
    }
}
