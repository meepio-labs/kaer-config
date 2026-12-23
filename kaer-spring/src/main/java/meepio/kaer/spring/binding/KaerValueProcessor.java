package meepio.kaer.spring.binding;

import meepio.kaer.core.annotation.KaerValue;
import java.lang.reflect.AccessibleObject;
import org.springframework.core.env.ConfigurableEnvironment;

/** 处理 @KaerValue，在明确指定的集内取值，并使用 Spring 类型转换写入业务成员。 */
final class KaerValueProcessor extends KaerAnnotationProcessor<KaerValue> {
    /** 选择普通 Kaer 值注解作为扫描条件。 */
    KaerValueProcessor(BindingRegistry registry, ConfigurableEnvironment environment) {
        super(KaerValue.class, registry, environment);
    }

    /** 将注解属性与普通文本转换器一起登记，首次注入与动态刷新沿用相同规则。 */
    @Override
    void register(Object bean, AccessibleObject member, KaerValue annotation) {
        bind(bean, member, annotation.dataSetId(), annotation.key(), annotation.defaultValue(),
                registry::convertText);
    }
}
