package meepio.kaer.client;

import java.lang.reflect.InvocationTargetException;
import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * 端点提供器加载入口。
 *
 * <p>默认构造直连实现，保持一期行为不变。配置 {@value #PROVIDER_PROPERTY} 后按类名加载独立的
 * 发现插件工厂，使 kaer-client 本身不依赖任何注册中心客户端。</p>
 */
public final class EndpointProviders {
    private static final Logger LOG = Logger.getLogger(EndpointProviders.class.getName());

    /** 指定端点发现插件工厂类名的部署配置项。 */
    public static final String PROVIDER_PROPERTY = "kaer.discovery.provider";

    private EndpointProviders() {}

    /**
     * 根据当前部署配置创建端点提供器。
     *
     * <p>未配置发现插件时读取 {@code kaer.endpoints} 与 {@code kaer.local-zone} 创建
     * {@link DirectEndpoints}。配置插件后反射创建 {@link EndpointProviderFactory} 并调用其
     * {@code create} 方法。工厂自身抛出的配置错误会原样向上传递，便于定位缺失项。</p>
     */
    public static EndpointProvider create(EndpointProviderSettings settings) {
        Objects.requireNonNull(settings, "settings");
        String className = trimToNull(settings.get(PROVIDER_PROPERTY));
        if (className == null) {
            String endpoints = trimToNull(settings.get("kaer.endpoints"));
            if (endpoints == null)
                throw new IllegalArgumentException("Missing kaer.endpoints or " + PROVIDER_PROPERTY);
            String localZone = settings.get("kaer.local-zone");
            return new DirectEndpoints(endpoints, localZone == null ? "" : localZone);
        }
        return createProvider(className, settings);
    }

    /** 关闭发现插件创建的资源。仅处理实现 AutoCloseable 的实例，关闭异常只记录日志。 */
    public static void close(EndpointProvider provider) {
        if (!(provider instanceof AutoCloseable)) return;
        try {
            ((AutoCloseable) provider).close();
        } catch (Exception failure) {
            LOG.log(Level.WARNING, "Failed to close Kaer endpoint provider", failure);
        }
    }

    /** 反射实例化插件工厂；工厂自身返回的异常直接传播，反射阶段失败统一包装并带上配置项名。 */
    private static EndpointProvider createProvider(String className, EndpointProviderSettings settings) {
        try {
            Class<?> type = loadClass(className);
            if (!EndpointProviderFactory.class.isAssignableFrom(type))
                throw new IllegalArgumentException(className + " must implement " + EndpointProviderFactory.class.getName());
            EndpointProviderFactory factory = (EndpointProviderFactory) type.getDeclaredConstructor().newInstance();
            EndpointProvider provider = factory.create(settings);
            if (provider == null)
                throw new IllegalArgumentException(className + " returned null EndpointProvider");
            return provider;
        } catch (InvocationTargetException failure) {
            Throwable cause = failure.getCause() == null ? failure : failure.getCause();
            if (cause instanceof RuntimeException) throw (RuntimeException) cause;
            throw new IllegalArgumentException("Could not create " + PROVIDER_PROPERTY + ": " + className, cause);
        } catch (ReflectiveOperationException | LinkageError failure) {
            throw new IllegalArgumentException("Could not create " + PROVIDER_PROPERTY + ": " + className, failure);
        }
    }

    /** 优先使用线程上下文类加载器，兼容 Spring Boot 等由容器加载插件的场景。 */
    private static Class<?> loadClass(String className) throws ClassNotFoundException {
        ClassLoader context = Thread.currentThread().getContextClassLoader();
        if (context != null) {
            try {
                return Class.forName(className, true, context);
            } catch (ClassNotFoundException ignored) {
                // 当前线程没有插件类时，回退到 kaer-client 所在的类加载器。
            }
        }
        return Class.forName(className);
    }

    private static String trimToNull(String value) {
        if (value == null) return null;
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
