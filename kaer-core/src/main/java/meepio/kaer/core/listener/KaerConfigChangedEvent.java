package meepio.kaer.core.listener;

import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.Collections;
import java.util.Set;


/** 绑定刷新尝试完成后交给业务监听方法的事件，携带两份快照之间新增、修改或删除的键。 */
public final class KaerConfigChangedEvent implements java.io.Serializable {
    private static final long serialVersionUID = 2L;
    private final Map<String, ConfigChange> changes;
    /** 触发本次刷新的配置集名称。 */
    private final String dataSetId;
    private final boolean initial;

    /** 首次装入或注册时的基线，已有的键按新增交付。 */
    public static KaerConfigChangedEvent baseline(String dataSetId, Map<String,String> snapshot) {
        Map<String,ConfigChange> changes = new TreeMap<>();
        snapshot.forEach((key, value) -> changes.put(key, new ConfigChange(null, value)));
        return new KaerConfigChangedEvent(dataSetId, changes, true);
    }

    public boolean isInitial() { return initial; }

    /** 冻结逐键差异，用于 SDK 初次分发或上下文就绪时合并投递。 */
    public static KaerConfigChangedEvent fromChanges(String dataSetId, Map<String, ConfigChange> changes) {
        return new KaerConfigChangedEvent(dataSetId, changes, false);
    }

    private KaerConfigChangedEvent(String dataSetId, Map<String, ConfigChange> changes, boolean initial) {
        this.dataSetId = dataSetId;
        this.initial = initial;
        this.changes = Collections.unmodifiableMap(new TreeMap<>(changes));
    }

    /** 从本机上一份与当前快照提取差异，只在事件中保留发生变化的条目。 */
    public static KaerConfigChangedEvent between(String dataSetId, Map<String, String> previous, Map<String, String> current) {
        Map<String, ConfigChange> changes = new TreeMap<>();
        current.forEach((key, value) -> {
            String oldValue = previous.get(key);
            if (!Objects.equals(oldValue, value)) changes.put(key, new ConfigChange(oldValue, value));
        });
        previous.forEach((key, value) -> {
            if (!current.containsKey(key)) changes.put(key, new ConfigChange(value, null));
        });
        return fromChanges(dataSetId, changes);
    }

    /** 返回本次配置集的全部变更。所有监听方法共享这个只读映射。 */
    public Map<String, ConfigChange> getChanges() { return changes; }

    /** 返回指定键的差异；该键未发生变化时返回 null。 */
    public ConfigChange getChange(String key) { return changes.get(key); }

    /** 返回发生变更的配置集。 */
    public String getDataSetId() { return dataSetId; }

    /** 返回本次事件的全部变更键，包括触发监听器过滤条件以外的其他变更键。 */
    public Set<String> getKeys() { return changes.keySet(); }
}
