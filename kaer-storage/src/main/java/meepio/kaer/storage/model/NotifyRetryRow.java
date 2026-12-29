package meepio.kaer.storage.model;

/** 管理后台手动触发的通知重推请求；一行对应一个在线启动会话。MyBatis 通过字段名绑定参数。 */
public final class NotifyRetryRow {
    public String id, scope, dataSetId, instance, boot, clientIp, token;
    public String status = "PENDING";
    public String requestedBy = "";
    public long requestedAt;
    public String deliveredBy = "";
    public long deliveredAt;
}
