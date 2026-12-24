package meepio.kaer.server.event;

/**
 * 跨分发节点变更事件的确认响应。
 *
 * <p>发送方只有收到 {@code accepted=true} 且事件标识匹配的响应，才认为本次投递成功；
 * 接收方重复收到同一事件时返回 {@code duplicate=true}，调用方不应再次唤醒本机订阅。</p>
 */
public class DistributionEventAck {
    /** 接收方是否已接受该事件；重复事件同样视为已接受。 */
    public boolean accepted;
    /** 本次事件是否为重复投递。 */
    public boolean duplicate;
    /** 被确认的事件唯一标识；旧版请求可能为空。 */
    public String eventId;

    /** 供 Jackson 反序列化使用。 */
    public DistributionEventAck() { }

    /** 创建确认响应。 */
    public DistributionEventAck(boolean accepted, boolean duplicate, String eventId) {
        this.accepted = accepted;
        this.duplicate = duplicate;
        this.eventId = eventId;
    }
}
