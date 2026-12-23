package meepio.kaer.spring.binding;

import meepio.kaer.core.annotation.KaerJsonValue;
import meepio.kaer.core.annotation.KaerValue;
import meepio.kaer.client.KaerConfig;
import java.lang.annotation.Annotation;
import java.lang.reflect.AccessibleObject;
import org.springframework.beans.PropertyValues;
import org.springframework.beans.factory.config.InstantiationAwareBeanPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.PropertySource;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

/** 两个 Kaer 专属注解共用的 Bean 后处理器，负责扫描成员、排除重复方法，并定位指定集的属性源。 */
abstract class KaerAnnotationProcessor<A extends Annotation> implements InstantiationAwareBeanPostProcessor {
    /** 当前子类负责的注解类型，决定本次扫描选取哪些成员。 */
    private final Class<A> annotation;
    /** 登记首次注入以及后续变化需要重写的成员。 */
    final BindingRegistry registry;
    /** 按源名称定位配置集，防止不同集的同名键互相覆盖。 */
    private final ConfigurableEnvironment environment;

    /** 将注解选择、绑定登记和环境查询关联到同一个 Spring 上下文。 */
    KaerAnnotationProcessor(Class<A> annotation, BindingRegistry registry, ConfigurableEnvironment environment) {
        this.annotation = annotation;
        this.registry = registry;
        this.environment = environment;
    }

    /** 扫描用户类及继承成员；桥接、合成或已被覆盖的方法无需重复注册。 */
    @Override
    public PropertyValues postProcessProperties(PropertyValues properties, Object bean, String name) {
        Class<?> type = ClassUtils.getUserClass(bean);
        ReflectionUtils.doWithFields(type, field -> register(bean, field, field.getAnnotation(annotation)),
                field -> field.isAnnotationPresent(annotation));
        ReflectionUtils.doWithMethods(type, method -> register(bean, method, method.getAnnotation(annotation)),
                method -> method.isAnnotationPresent(annotation) && !method.isBridge() && !method.isSynthetic()
                        && ClassUtils.getMostSpecificMethod(method, type).equals(method));
        return properties;
    }

    /** 子类从注解读取 dataSetId、key 和默认值，并为该成员选择适当的解码方式。 */
    abstract void register(Object bean, AccessibleObject member, A annotation);

    /** 拒绝同一成员叠加两种 Kaer 值注解；每次读取都明确定位 kaer: 加配置集名称的属性源。 */
    final void bind(Object bean, AccessibleObject member, String dataSetId, String key, String fallback, BindingRegistry.Decoder decoder) {
        if (member.isAnnotationPresent(KaerValue.class) && member.isAnnotationPresent(KaerJsonValue.class)) {
            throw new IllegalArgumentException("Conflicting Kaer annotations on " + member);
        }
        registry.bindKaerMember(bean, member, dataSetId, key, fallback, () -> {
            PropertySource<?> source = environment.getPropertySources().get("kaer:" + dataSetId);
            if (source == null || !(source.getSource() instanceof KaerConfig)) {
                throw new IllegalStateException("Missing Kaer import for " + dataSetId);
            }
            return ((KaerConfig) source.getSource()).getString(key, null);
        }, decoder);
    }
}
