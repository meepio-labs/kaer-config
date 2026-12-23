package meepio.kaer.spring.binding;

import meepio.kaer.core.annotation.KaerListener;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import meepio.kaer.core.listener.KaerListenerRegistry;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Map;
import org.springframework.aop.framework.autoproxy.AutoProxyUtils;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.ReflectionUtils;

/** Spring 负责发现业务方法并解析代理对象，配置变更由 Kaer 自己分发。 */
public final class SpringKaerListeners implements SmartInitializingSingleton, org.springframework.context.ApplicationContextAware {
    private org.springframework.context.ApplicationContext source;

    @Override
    public void setApplicationContext(org.springframework.context.ApplicationContext context) {
        this.source = context;
    }
    private final ConfigurableListableBeanFactory beans;
    private final KaerListenerRegistry listeners = new KaerListenerRegistry();

    SpringKaerListeners(ConfigurableListableBeanFactory beans) {
        this.beans = beans;
    }

    /** 单例初始化后读取方法元数据，收到匹配的事件时才取得实际 Bean（包括代理）。 */
    @Override
    public void afterSingletonsInstantiated() {
        for (String name : beans.getBeanNamesForType(Object.class, true, false)) {
            if (name.startsWith("scopedTarget.")) continue;
            Class<?> type = AutoProxyUtils.determineTargetClass(beans, name);
            if (type == null) continue;
            Map<Method, KaerListener> methods = MethodIntrospector.selectMethods(type,
                    (MethodIntrospector.MetadataLookup<KaerListener>) method ->
                            AnnotatedElementUtils.findMergedAnnotation(method, KaerListener.class));
            methods.forEach((method, annotation) -> register(name, method, annotation));
        }
    }

    /** 按注解声明的数据集和配置键注册回调，并根据方法参数适配事件类型。 */
    private void register(String name, Method method, KaerListener annotation) {
        String dataSetId = annotation.dataSetId();
        org.springframework.core.env.PropertySource<?> imported = ((org.springframework.core.env.ConfigurableEnvironment)
                source.getEnvironment()).getPropertySources().get("kaer:" + dataSetId);
        if (imported == null || !(imported.getSource() instanceof meepio.kaer.client.KaerConfig))
            throw new IllegalArgumentException("Missing Kaer import for dataSetId '" + dataSetId + "' on " + method);
        Class<?>[] args = method.getParameterTypes();
        if (Modifier.isStatic(method.getModifiers()) || args.length > 1
                || (args.length == 1 && args[0] != KaerConfigChangedEvent.class)) {
            throw new IllegalArgumentException("Invalid @KaerListener method: " + method);
        }
        listeners.register(dataSetId, annotation.keys(), event -> {
            Object bean = beans.getBean(name);
            Method invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
            ReflectionUtils.makeAccessible(invocable);
            if (args.length == 0) ReflectionUtils.invokeMethod(invocable, bean);
            else ReflectionUtils.invokeMethod(invocable, bean, event);
        });
    }

    /** 先由桥更新字段，再向本上下文发现的业务方法发送同一批变更键。 */
    public void publish(KaerConfigChangedEvent event) {
        listeners.publish(event);
    }
}
