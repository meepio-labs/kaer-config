package meepio.kaer.discovery;

import meepio.kaer.client.EndpointProviderSettings;

import java.util.List;

/**
 * 注册中心客户端适配接口。
 *
 * <p>Kaer 不绑定具体的注册中心实现。后续自研注册中心或其他注册中心接入时，只需提供本接口的
 * 实现类（public 无参构造器），并在部署配置中设置 {@code kaer.discovery.client} 为该类的全限定名。
 * 实现类只需要负责查询和释放资源，缓存、后台刷新、机房优先和失败降级由
 * {@link DiscoveryEndpointProvider} 统一完成。</p>
 */
@FunctionalInterface
public interface DiscoveryClient extends AutoCloseable {
    /**
     * 在工厂通过反射创建实例后注入部署配置。
     *
     * <p>缺少配置注入时，插件无法读取 {@code kaer.discovery.*} 下的自定义配置（例如 Weaver 地址）；
     * 默认空实现保持旧版适配器二进制兼容。</p>
     *
     * @param settings 部署配置只读入口，不能为空
     */
    default void configure(EndpointProviderSettings settings) {
    }

    /**
     * 查询指定服务的当前节点列表。
     *
     * <p>该方法在后台刷新线程中调用，可以执行网络请求；返回空列表或抛出异常表示本次刷新失败，
     * 已有快照会继续保留。实现应避免永久阻塞，确保 {@link #close()} 能释放底层资源。</p>
     */
    List<DiscoveredEndpoint> lookup(String serviceName) throws Exception;

    /** 释放注册中心客户端资源；未持有资源的实现可以保持默认空实现。 */
    @Override
    default void close() {
    }
}
