package meepio.kaer.spring.binding;

import meepio.kaer.core.annotation.KaerJsonValue;
import meepio.kaer.client.KaerJson;
import java.lang.reflect.AccessibleObject;
import org.springframework.core.env.ConfigurableEnvironment;

/** 专门处理 @KaerJsonValue，整段 JSON 作为一个配置值绑定到目标对象。 */
final class KaerJsonValueProcessor extends KaerAnnotationProcessor<KaerJsonValue> {
    /** 选择 JSON 注解作为共享扫描器的匹配条件。 */
    KaerJsonValueProcessor(BindingRegistry registry, ConfigurableEnvironment environment) {
        super(KaerJsonValue.class, registry, environment);
    }

    /** 取成员声明的完整 Type 交给 Jackson，支持 List 等带泛型参数的目标。 */
    @Override
    void register(Object bean, AccessibleObject member, KaerJsonValue annotation) {
        bind(bean, member, annotation.dataSetId(), annotation.key(), annotation.defaultValue(),
                (raw, type) -> KaerJson.read(raw, type.getResolvableType().getType()));
    }
}
