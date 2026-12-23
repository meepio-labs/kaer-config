package meepio.kaer.core.listener;

import java.io.Serializable;
import java.util.Objects;

/** 一个配置键在两份 SDK 快照中的原文。null 表示缺键，空字符串是有效值。 */
public final class ConfigChange implements Serializable {
    private static final long serialVersionUID = 1L;
    public enum Type { ADDED, MODIFIED, DELETED }
    private final String oldValue;
    private final String newValue;

    public ConfigChange(String oldValue, String newValue) {
        if (Objects.equals(oldValue, newValue)) throw new IllegalArgumentException("Expected different values");
        this.oldValue = oldValue;
        this.newValue = newValue;
    }

    public String getOldValue() { return oldValue; }
    public String getNewValue() { return newValue; }

    public Type getType() {
        if (oldValue == null) return Type.ADDED;
        if (newValue == null) return Type.DELETED;
        return Type.MODIFIED;
    }
}
