package meepio.kaer.server.event;

/**
 * 跨分发节点传播的变更事件。
 *
 * <p>事件只携带工作空间、配置集和来源信息，用于让对端节点提前失效计划缓存并唤醒已有订阅；
 * 对端不会依赖事件正文落库，重复、乱序或丢失均由数据库 {@code target_change} 增量轮询和全量核对兜底。</p>
 */
public class DistributionChangeEvent {
    /** 配置集所属工作空间。 */
    public String scope;
    /** 发生变更的配置集；{@code "*"} 表示工作空间级站点角色或代次变化。 */
    public String dataSetId;
    /** 仅用于排障展示的发布修订号，接收方不依赖该字段去重。 */
    public long revision;
    /** 发布事件的节点标识。 */
    public String source;
    /** 事件生成时间，单位为毫秒。 */
    public long emittedAt;

    /** 供 Jackson 反序列化使用。 */
    public DistributionChangeEvent() { }

    /** 创建一条待广播的变更事件。 */
    public DistributionChangeEvent(String scope, String dataSetId, long revision, String source, long emittedAt) {
        this.scope = scope;
        this.dataSetId = dataSetId;
        this.revision = revision;
        this.source = source;
        this.emittedAt = emittedAt;
    }
}
