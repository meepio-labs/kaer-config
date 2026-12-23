package meepio.kaer.spring;

import meepio.kaer.core.listener.ConfigChange;
import java.util.Map;
import java.util.Set;
import org.springframework.context.ApplicationEvent;

/** 绑定刷新尝试完成后发布的 Spring 事件，携带两份快照之间新增、修改或删除的键。 */
public final class KaerConfigChangedEvent extends ApplicationEvent {
    private final meepio.kaer.core.listener.KaerConfigChangedEvent event;

    public KaerConfigChangedEvent(Object source, meepio.kaer.core.listener.KaerConfigChangedEvent event) {
        super(source);
        this.event = event;
    }

    public String getDataSetId() { return event.getDataSetId(); }

    public Set<String> getKeys() { return event.getKeys(); }
    public Map<String, ConfigChange> getChanges() { return event.getChanges(); }
    public ConfigChange getChange(String key) { return event.getChange(key); }
}
