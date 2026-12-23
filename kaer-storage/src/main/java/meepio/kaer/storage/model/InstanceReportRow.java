package meepio.kaer.storage.model;

/** 同一启动会话关于一个数据集的完整报告。MyBatis 通过字段名绑定参数。 */
public final class InstanceReportRow {
    public String scope, dataSetId, instance, boot, clientIp;
    public long revision, fetched, applied, sequence;
    public String error = "";
    public long notified, notifyFailedVersion;
    public String notifyError = "", loadState = "";
    /** 旧客户端没有上报此字段时写入 NULL。 */
    public Boolean notificationPending;
}
