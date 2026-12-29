package meepio.kaer.client;

import meepio.kaer.core.listener.ConfigChangeListener;
import java.util.Collections;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Objects;

/** 单个已订阅配置集的实时读取入口，可由多个业务线程共享。 */
public final class KaerConfig {
    private final KaerClient client;
    private final String dataSetId;

    private final boolean optional;

    KaerConfig(KaerClient client, String dataSetId, boolean optional) {
        this.client = client;
        this.optional = optional;
        this.dataSetId = dataSetId;
    }

    /** 缺键、可选集尚未装入或配置集已撤销时返回默认值。必需集尚未装入时抛 IllegalStateException；空串原样返回。 */
    public String getString(String key, String defaultValue) {
        Objects.requireNonNull(key, "key");
        return snapshot().getOrDefault(key, defaultValue);
    }

    /** 配置尚未装入时抛 IllegalStateException；已撤销或已装入但缺键时返回 Optional.empty()。 */
    public Optional<String> find(String key) {
        Objects.requireNonNull(key, "key");
        Map<String,String> current = client.current(dataSetId);
        if (current == null) throw new IllegalStateException("Configuration has not loaded: " + dataSetId);
        return Optional.ofNullable(current.get(key));
    }

    /** 宽松查询，未装入或缺键均返回 empty；空串仍为 present。 */
    public Optional<String> findIfLoaded(String key) {
        Objects.requireNonNull(key, "key");
        Map<String,String> current = client.current(dataSetId);
        return current == null ? Optional.empty() : Optional.ofNullable(current.get(key));
    }

    /** 未装入或已撤销时抛 IllegalStateException，已装入但缺键时抛 NoSuchElementException。 */
    public String getRequired(String key) {
        if (client.isRevoked(dataSetId)) {
            throw new IllegalStateException("Configuration has been revoked: " + dataSetId);
        }
        return find(key).orElseThrow(() -> new NoSuchElementException(dataSetId + "/" + key));
    }

    public String getOrDefault(String key, String fallback) {
        return getString(key, fallback);
    }

    /** 读取当前运行状态。启动后仍可能断连、拉取失败或有监听器待补偿。 */
    public ConfigHealth health() { return client.health(dataSetId); }

    /** 当前配置集是否已被服务端撤销；撤销后快照为空且不再有可用配置正文。 */
    public boolean isRevoked() { return client.isRevoked(dataSetId); }

    /** 立即补偿一次。任务到达本集队尾时，每个仍失败的接收者各重试一次最近的失败调用。
     * 默认在通知失败后按指数退避自动补偿；该方法可立即触发并重置自动补偿计数。
     * 同一个事件可能再次进入业务代码，监听器应支持幂等。补偿不会安装快照或增加内容版本。 */
    public void retryNotifications() { client.retryNotifications(dataSetId); }

    /** 异步交付注册时已有的键值（previous 为 null），随后按序交付该键的净变化。 */
    public void onChange(String key, KeyChangeListener listener) {
        client.listen(dataSetId, key, listener);
    }

    /** 异步交付注册时的非空快照，或尚未加载时首次装入的非空快照（isInitial）。首次装入为空时跳过基线，后续交付净变化。 */
    public void onChange(ConfigChangeListener listener) {
        client.listen(dataSetId, listener);
    }

    /** 获取整集不可变视图；可选集尚未装入或配置集已撤销时返回空 Map。可用 health().hasSnapshot() 检查是否持有正文。 */
    public Map<String, String> snapshot() {
        Map<String, String> current = client.current(dataSetId);
        if (current == null) {
            if (optional) return Collections.emptyMap();
            throw new IllegalStateException("Configuration has not loaded: " + dataSetId);
        }
        return current;
    }
}
