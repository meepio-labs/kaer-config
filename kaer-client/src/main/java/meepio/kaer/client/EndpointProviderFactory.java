package meepio.kaer.client;

/**
 * 注册中心等外部发现插件实现的工厂。
 *
 * <p>在部署配置中设置 {@code kaer.discovery.provider} 为本接口实现类的全限定名后，
 * Spring 适配层、Spring Boot Starter 和普通 Java 快捷启动器会通过反射创建它。
 * 实现类必须提供 public 无参构造器，便于在 Spring Bean 实例化之前加载。</p>
 */
public interface EndpointProviderFactory {
    /** 根据当前部署配置创建端点提供器；实现应避免在创建阶段进行不可取消的长耗时网络调用。 */
    EndpointProvider create(EndpointProviderSettings settings);
}
