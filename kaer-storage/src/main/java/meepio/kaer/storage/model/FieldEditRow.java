package meepio.kaer.storage.model;

/** 同一键的编辑历史。空的前值表示新增，空的后值表示删除。 */
public class FieldEditRow {
    public String id, key, beforeJson, afterJson;
    public long baseVersion;
}
