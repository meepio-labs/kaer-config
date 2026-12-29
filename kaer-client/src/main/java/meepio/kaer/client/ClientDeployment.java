package meepio.kaer.client;

import java.nio.file.Paths;
import java.util.Locale;

/** 普通 Java 快捷接入使用的部署参数，属性名与 Spring 适配层保持一致。 */
final class ClientDeployment {
    private ClientDeployment() {}

    /** JVM -Dkaer.* 优先于 KAER_* 环境变量；凭据兼容本机调试所用的 KAER_CLIENT_SECRET。 */
    private static String setting(String name, String fallback) {
        String value = System.getProperty("kaer." + name);
        if (value == null) {
            value = System.getenv("KAER_" + name.replace('-', '_').toUpperCase(Locale.ROOT));
        }
        if (value == null) value = fallback;
        if (value == null || (value.trim().isEmpty() && !"local-zone".equals(name) && !"cache-scope".equals(name))) {
            throw new IllegalArgumentException("Missing kaer." + name);
        }
        return value;
    }

    static long millis(String name, long defaultValue, long minimum) {
        String value = setting(name, Long.toString(defaultValue));
        try {
            long millis = Long.parseLong(value);
            if (millis >= minimum) return millis;
        } catch (NumberFormatException ignored) {
            // 与负值统一报告具体配置项和合法范围。
        }
        throw new IllegalArgumentException("kaer." + name + " must be an integer >= " + minimum);
    }

    /** 读取整型策略参数并校验上下界，溢出或非法输入统一报告具体属性名。 */
    static int integer(String name, int defaultValue, int minimum) {
        long value = millis(name, defaultValue, minimum);
        if (value > Integer.MAX_VALUE)
            throw new IllegalArgumentException("kaer." + name + " must be an integer >= " + minimum);
        return (int) value;
    }

    /** 只接受 true/false 的开关配置，缺失时使用默认值。 */
    static boolean bool(String name, boolean defaultValue) {
        String value = setting(name, Boolean.toString(defaultValue));
        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value))
            throw new IllegalArgumentException("kaer." + name + " must be true or false");
        return Boolean.parseBoolean(value);
    }

    static KaerClient createClient() {
        String tls = setting("tls", "true");
        if (!"true".equalsIgnoreCase(tls) && !"false".equalsIgnoreCase(tls)) {
            throw new IllegalArgumentException("kaer.tls must be true or false");
        }
        // 先校验补偿策略再创建发现插件，避免配置错误时留下未关闭的资源。
        boolean notifyRetryEnabled = bool("notify-retry-enabled", true);
        long notifyRetryBase = millis("notify-retry-base-ms", 2000, 1);
        long notifyRetryMax = millis("notify-retry-max-ms", 60000, 1);
        int notifyRetryAttempts = integer("notify-retry-max-attempts", 5, 1);
        boolean notifyRetrySlowEnabled = bool("notify-retry-slow-enabled", true);
        long notifyRetrySlow = millis("notify-retry-slow-ms", 60000, 1);
        if (notifyRetryMax < notifyRetryBase)
            throw new IllegalArgumentException("kaer.notify-retry-max-ms must be >= kaer.notify-retry-base-ms");
        EndpointProvider provider = EndpointProviders.create(new EndpointProviderSettings() {
            /** 先读 JVM 系统属性，再读 KAER_* 环境变量，和其余部署参数保持一致。 */
            @Override public String get(String key) {
                String value = System.getProperty(key);
                if (value != null) return value;
                String name = key.startsWith("kaer.") ? key.substring("kaer.".length()) : key;
                return System.getenv("KAER_" + name.replace('-', '_').replace('.', '_').toUpperCase(Locale.ROOT));
            }
        });
        try {
            return new KaerClient(provider,
                    setting("token", System.getenv("KAER_CLIENT_SECRET")), setting("instance", null),
                    Boolean.parseBoolean(tls), Paths.get(setting("cache-dir", ".kaer-cache")),
                    EndpointLoadBalancers.named(setting("load-balancer", "random")), setting("cache-scope", ""))
                    .notifyRetryPolicy(notifyRetryEnabled, notifyRetryBase, notifyRetryMax, notifyRetryAttempts)
                    .notifyRetrySlowPolicy(notifyRetrySlowEnabled, notifyRetrySlow);
        } catch (RuntimeException failure) {
            EndpointProviders.close(provider);
            throw failure;
        }
    }
}
