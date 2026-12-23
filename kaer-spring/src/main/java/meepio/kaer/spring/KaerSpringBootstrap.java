package meepio.kaer.spring;

import meepio.kaer.client.DirectEndpoints;
import meepio.kaer.client.EndpointLoadBalancers;
import meepio.kaer.client.KaerClient;
import java.nio.file.Paths;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanInitializationException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.core.PriorityOrdered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import java.util.LinkedHashSet;
import java.util.Set;

/** 普通 Spring 的启动适配器。在业务 Bean 实例化前准备配置，并随当前上下文销毁所持有的资源。 */
final class KaerSpringBootstrap implements BeanFactoryPostProcessor, ApplicationContextAware, PriorityOrdered, DisposableBean {
    private ConfigurableApplicationContext context;
    private KaerClient client;
    /** 仅清理由本适配器添加的属性源，避免误删同名的外部配置。 */
    private KaerSpringSources sources;

    @Override
    public void setApplicationContext(ApplicationContext context) {
        if (!(context instanceof ConfigurableApplicationContext))
            throw new BeanInitializationException("Kaer requires a ConfigurableApplicationContext");
        this.context = (ConfigurableApplicationContext) context;
    }

    /** 让后续按一般顺序执行的占位符处理器能看到已加载的远端属性。 */
    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory factory) throws BeansException {
        ConfigurableEnvironment env = context.getEnvironment();
        Set<String> ids = new LinkedHashSet<>();
        String[] required = readIds(env, "kaer.data-set-ids", ids);
        String[] optional = readIds(env, "kaer.optional-data-set-ids", ids);
        if (ids.isEmpty()) throw new BeanInitializationException("Configure kaer.data-set-ids or kaer.optional-data-set-ids");
        long timeout = env.getProperty("kaer.startup-timeout-ms", Long.class, 5000L);
        long cacheAge = env.getProperty("kaer.cache-max-age-ms", Long.class, 0L);
        if (timeout <= 0 || cacheAge < 0)
            throw new BeanInitializationException("kaer.startup-timeout-ms must be positive and kaer.cache-max-age-ms non-negative");
        String precedence = env.getProperty("kaer.property-precedence", "local-first");
        if (!"local-first".equals(precedence) && !"kaer-first".equals(precedence))
            throw new BeanInitializationException("Expected local-first or kaer-first for kaer.property-precedence");
        try {
            client = new KaerClient(new DirectEndpoints(env.getRequiredProperty("kaer.endpoints"), env.getProperty("kaer.local-zone", "")),
                    env.getRequiredProperty("kaer.token"), env.getRequiredProperty("kaer.instance"),
                    env.getProperty("kaer.tls", Boolean.class, true),
                    Paths.get(env.getProperty("kaer.cache-dir", ".kaer-cache")),
                    EndpointLoadBalancers.named(env.getProperty("kaer.load-balancer","random")),
                    env.getProperty("kaer.cache-scope", ""));
            sources = new KaerSpringSources(client, required, optional);
            MutablePropertySources properties = env.getPropertySources();
            for (PropertySource<?> source : sources.getPropertySources()) {
                if (properties.contains(source.getName()))
                    throw new IllegalArgumentException("Kaer property source already registered: " + source.getName());
            }

            // 优先模式将远端源插在系统环境之后；逐次移动锚点，保留多个配置集的声明顺序。
            String anchor = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME;
            if (!properties.contains(anchor)) anchor = StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME;
            for (PropertySource<?> source : sources.getPropertySources()) {
                if ("kaer-first".equals(precedence)) {
                    if (properties.contains(anchor)) properties.addAfter(anchor, source);
                    else properties.addFirst(source);
                    anchor = source.getName();
                } else {
                    properties.addLast(source);
                }
            }
            sources.start(timeout, cacheAge);
            sources.attach(context);
        } catch (Exception failure) {
            destroy();
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new BeanInitializationException("Could not start Kaer in Spring context", failure);
        }
    }

    /** 保留声明顺序，拒绝含空项、非法名称以及跨列表重复的配置。 */
    private static String[] readIds(ConfigurableEnvironment env, String name, Set<String> seen) {
        String raw = env.getProperty(name);
        if (raw == null) return new String[0];
        String[] ids = raw.split(",", -1);
        for (int i = 0; i < ids.length; i++) {
            String id = ids[i].trim();
            if (!id.matches("[a-zA-Z0-9_.-]{1,128}"))
                throw new BeanInitializationException("Invalid data set ID in " + name + " at position " + (i + 1));
            if (!seen.add(id)) throw new BeanInitializationException("Duplicate data set ID in " + name + ": " + id);
            ids[i] = id;
        }
        return ids;
    }

    /** 正常关闭或后续 Bean 初始化失败时释放连接及属性源；启动过程自身失败也调用此路径。 */
    @Override
    public void destroy() {
        if (sources == null) {
            if (client != null) client.close();
            return;
        }
        sources.close();
        MutablePropertySources properties = context.getEnvironment().getPropertySources();
        for (PropertySource<?> source : sources.getPropertySources()) {
            if (properties.get(source.getName()) == source) properties.remove(source.getName());
        }
    }
}
