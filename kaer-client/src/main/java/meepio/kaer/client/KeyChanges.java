package meepio.kaer.client;

/** 单键观察者收到的快照差异，描述一次 SDK 配置切换前后的文本值。 */
public final class KeyChanges {
    /** key 为订阅键；previous 在新增时为空，current 在删除时为空，空字符串仍是有效配置值。 */
    public final String key, previous, current;
    /** 新增、修改和删除三种事件，根据前后值是否存在判定。 */
    public enum Type { ADDED, MODIFIED, DELETED }
    /** 本次差异的类型，供业务监听器选择处理分支。 */
    public final Type type;
    /** 由 SDK 在前后文本不同时构造，调用方可同时取得旧值和新值。 */
    KeyChanges(String key,String previous,String current) {
        this.key=key; this.previous=previous; this.current=current;
        this.type=previous==null?Type.ADDED:current==null?Type.DELETED:Type.MODIFIED;
    }
}
