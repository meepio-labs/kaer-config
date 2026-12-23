package meepio.kaer.client;

/** 端点发现插件读取部署配置的只读入口，隔离普通 Java、Spring 和 Spring Boot 的配置来源差异。 */
public interface EndpointProviderSettings {
    /** 返回配置值；未配置时返回 null。 */
    String get(String key);

    /** 返回配置值；未配置时使用调用方默认值。 */
    default String get(String key, String defaultValue) {
        String value = get(key);
        return value == null ? defaultValue : value;
    }
}
