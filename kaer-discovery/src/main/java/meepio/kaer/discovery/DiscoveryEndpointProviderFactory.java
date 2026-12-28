package meepio.kaer.discovery;

import java.lang.reflect.InvocationTargetException;
import meepio.kaer.client.DirectEndpoints;
import meepio.kaer.client.EndpointProvider;
import meepio.kaer.client.EndpointProviderFactory;
import meepio.kaer.client.EndpointProviderSettings;

/**
 * 读取部署配置并创建 {@link DiscoveryEndpointProvider} 的工厂。
 *
 * <p>在部署配置中设置 {@code kaer.discovery.provider=meepio.kaer.discovery.DiscoveryEndpointProviderFactory}
 * 后生效。工厂通过反射加载 {@code kaer.discovery.client} 指定的注册中心适配客户端，因此
 * kaer-client 不需要依赖具体注册中心 SDK。配置了 {@code kaer.endpoints} 时，它作为注册中心
 * 首次不可用或返回空列表时的静态降级地址。</p>
 */
public final class DiscoveryEndpointProviderFactory implements EndpointProviderFactory {
    /** 必填：注册中心适配客户端实现类的全限定名，要求 public 无参构造器。 */
    static final String CLIENT_PROPERTY = "kaer.discovery.client";
    /** 可选：要查询的服务名，默认 kaer-server。 */
    static final String SERVICE_PROPERTY = "kaer.discovery.service";
    /** 可选：后台刷新间隔毫秒，默认 30000，最小 1000。 */
    static final String REFRESH_PROPERTY = "kaer.discovery.refresh-ms";
    /** 可选：启动时等待首次刷新完成的毫秒数，默认 3000，最小 1。 */
    static final String INIT_TIMEOUT_PROPERTY = "kaer.discovery.init-timeout-ms";
    /** 默认查询的服务名，与 Kaer 服务端 gRPC 服务名称保持一致。 */
    static final String DEFAULT_SERVICE = "kaer-server";
    /** 默认后台刷新间隔，30 秒。 */
    static final long DEFAULT_REFRESH_MILLIS = 30000L;
    /** 默认首次刷新等待时间，3 秒。 */
    static final long DEFAULT_INIT_TIMEOUT_MILLIS = 3000L;

    /** 反射实例化要求 public 无参构造器，这里显式声明以明确契约。 */
    public DiscoveryEndpointProviderFactory() {
    }

    /** 根据部署配置创建并启动发现提供器；启动失败时释放已创建的客户端，避免线程泄漏。 */
    @Override
    public EndpointProvider create(EndpointProviderSettings settings) {
        String className = trimToNull(settings.get(CLIENT_PROPERTY));
        if (className == null)
            throw new IllegalArgumentException("Missing " + CLIENT_PROPERTY);
        String serviceName = trimToNull(settings.get(SERVICE_PROPERTY));
        if (serviceName == null)
            serviceName = DEFAULT_SERVICE;
        long refreshMillis = positive(settings, REFRESH_PROPERTY, DEFAULT_REFRESH_MILLIS, 1000L);
        long initTimeoutMillis = positive(settings, INIT_TIMEOUT_PROPERTY, DEFAULT_INIT_TIMEOUT_MILLIS, 1L);
        String localZone = trimToNull(settings.get("kaer.local-zone"));
        if (localZone == null)
            localZone = "";
        String endpoints = trimToNull(settings.get("kaer.endpoints"));
        EndpointProvider fallback = endpoints == null ? null : new DirectEndpoints(endpoints, localZone);

        DiscoveryClient client = createClient(className);
        try {
            client.configure(settings);
        } catch (RuntimeException failure) {
            client.close();
            throw new IllegalArgumentException(
                    "Could not configure " + CLIENT_PROPERTY + ": " + failure.getMessage(), failure);
        }
        DiscoveryEndpointProvider provider = new DiscoveryEndpointProvider(
                client, serviceName, localZone, refreshMillis, fallback);
        try {
            provider.start(initTimeoutMillis);
            return provider;
        } catch (RuntimeException failure) {
            provider.close();
            throw new IllegalArgumentException(
                    "Could not start Kaer discovery provider: " + failure.getMessage(), failure);
        }
    }

    /** 读取并校验数值配置，未配置时返回默认值，非法值报告具体配置项和最小值。 */
    private static long positive(EndpointProviderSettings settings, String name, long defaultValue, long minimum) {
        String raw = trimToNull(settings.get(name));
        if (raw == null)
            return defaultValue;
        long value;
        try {
            value = Long.parseLong(raw);
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(name + " must be an integer >= " + minimum);
        }
        if (value < minimum)
            throw new IllegalArgumentException(name + " must be an integer >= " + minimum);
        return value;
    }

    /** 反射加载注册中心适配客户端，优先使用线程上下文类加载器以兼容容器环境。 */
    private static DiscoveryClient createClient(String className) {
        try {
            Class<?> type = loadClass(className);
            if (!DiscoveryClient.class.isAssignableFrom(type))
                throw new IllegalArgumentException(className + " must implement " + DiscoveryClient.class.getName());
            return (DiscoveryClient) type.getConstructor().newInstance();
        } catch (InvocationTargetException failure) {
            Throwable cause = failure.getCause() == null ? failure : failure.getCause();
            if (cause instanceof RuntimeException)
                throw (RuntimeException) cause;
            throw new IllegalArgumentException("Could not create " + CLIENT_PROPERTY + ": " + className, cause);
        } catch (ReflectiveOperationException | LinkageError failure) {
            throw new IllegalArgumentException("Could not create " + CLIENT_PROPERTY + ": " + className, failure);
        }
    }

    /** 优先使用线程上下文类加载器，找不到时回退到当前类加载器。 */
    private static Class<?> loadClass(String className) throws ClassNotFoundException {
        ClassLoader context = Thread.currentThread().getContextClassLoader();
        if (context != null) {
            try {
                return Class.forName(className, true, context);
            } catch (ClassNotFoundException ignored) {
                // 当前线程没有插件类时，回退到 kaer-discovery 所在的类加载器。
            }
        }
        return Class.forName(className);
    }

    private static String trimToNull(String value) {
        if (value == null)
            return null;
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
