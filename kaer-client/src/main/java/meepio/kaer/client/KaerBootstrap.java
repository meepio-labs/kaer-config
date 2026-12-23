package meepio.kaer.client;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Objects;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

/** 应用级生命周期入口。同一次启动的所有数据集共用地址选择、认证连接、缓存与心跳。 */
public final class KaerBootstrap implements AutoCloseable {
    private final KaerClient client;

    private KaerBootstrap(KaerClient client) {
        this.client = client;
    }

    /** 通过应用代码显式传入部署参数，适用于已有统一启动器的原生 Java 服务。 */
    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private EndpointProvider endpoints;
        private String token, instance;
        private String cacheScope = "";
        private boolean tls = true;
        private Path cacheDir = Paths.get(".kaer-cache");
        private long timeout = 5000, cacheAge;
        private final Collection<String> required = new ArrayList<>(), optional = new ArrayList<>();

        private Builder() {}
        public Builder endpointProvider(EndpointProvider value) { endpoints = Objects.requireNonNull(value); return this; }
        public Builder token(String value) { token = Objects.requireNonNull(value); return this; }
        public Builder instance(String value) { instance = Objects.requireNonNull(value); return this; }
        public Builder tls(boolean value) { tls = value; return this; }
        public Builder cacheDir(Path value) { cacheDir = Objects.requireNonNull(value); return this; }
        /** 同一应用跨环境、集群或灰度身份复用客户端凭证时，用不同 scope 隔离离线读写。 */
        public Builder cacheScope(String value) { cacheScope = Objects.requireNonNull(value); return this; }
        public Builder required(String... ids) { required.addAll(Arrays.asList(ids)); return this; }
        public Builder optional(String... ids) { optional.addAll(Arrays.asList(ids)); return this; }

        public Builder startTimeout(Duration value) {
            if (value.toMillis() < 1) throw new IllegalArgumentException("startTimeout must be at least 1 ms");
            timeout = value.toMillis();
            return this;
        }

        /** Duration.ZERO 关闭离线恢复。正数必须至少为 1 ms。 */
        public Builder maxCacheAge(Duration value) {
            if (value.isNegative() || (!value.isZero() && value.toMillis() == 0))
                throw new IllegalArgumentException("maxCacheAge must be zero or at least 1 ms");
            cacheAge = value.toMillis();
            return this;
        }

        public KaerBootstrap buildAndStart() throws Exception {
            if (endpoints == null || token == null || token.trim().isEmpty() || instance == null)
                throw new IllegalArgumentException("endpointProvider, token and instance are required");
            return subscribeAndStart(new KaerClient(endpoints, token, instance, tls, cacheDir,
                    EndpointLoadBalancers.random(), cacheScope),
                    required, optional, timeout, cacheAge);
        }
    }

    /** 从 JVM 或环境读取部署参数，等待全部必需数据集完成首次安装。 */
    public static KaerBootstrap start(String... required) throws Exception {
        return start(Arrays.asList(required), Collections.emptyList());
    }

    /** 可选数据集通过同一条连接在后台装入。 */
    public static KaerBootstrap start(Collection<String> required, Collection<String> optional) throws Exception {
        long timeout = ClientDeployment.millis("startup-timeout-ms", 5000, 1);
        long cacheAge = ClientDeployment.millis("cache-max-age-ms", 0, 0);
        return subscribeAndStart(ClientDeployment.createClient(), required, optional, timeout, cacheAge);
    }

    private static KaerBootstrap subscribeAndStart(KaerClient client, Collection<String> required,
            Collection<String> optional, long timeout, long cacheAge) throws Exception {
        try {
            required.forEach(client::subscribe);
            optional.forEach(client::subscribeOptional);
        } catch (RuntimeException failure) {
            client.close();
            throw failure;
        }
        return start(client, timeout, cacheAge);
    }

    /** 接管已登记订阅的客户端。Spring 与自定义快照应用器共用这一入口。 */
    public static KaerBootstrap start(KaerClient client, long timeoutMillis, long cacheAgeMillis) throws Exception {
        try {
            client.start(timeoutMillis, cacheAgeMillis);
            return new KaerBootstrap(client);
        } catch (Exception failure) {
            client.close();
            throw failure;
        }
    }

    public KaerConfig getConfig(String dataSetId) {
        return client.getConfig(dataSetId);
    }

    @Override public void close() {
        client.close();
    }
}
