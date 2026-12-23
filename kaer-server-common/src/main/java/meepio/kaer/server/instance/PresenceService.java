package meepio.kaer.server.instance;

import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.server.instance.ReportRetention;
import meepio.kaer.storage.mapper.SiteRoleMapper;
import meepio.kaer.storage.model.SiteRole;

import meepio.kaer.protocol.Wire;
import meepio.kaer.storage.mapper.InstanceMapper;
import meepio.kaer.storage.model.InstanceReportRow;
import meepio.kaer.storage.mapper.PresenceMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** 以数据库时间计算在线窗口。同一配置集的多个会话共享同一 IP 行，任一会话持续有效上报即可续期。 */
@Service
public class PresenceService {
    /** 接收实例报告并写入状态表，用于暴露上报接收、写入、重复和旧代次指标。 */
    private final KaerMetrics metrics;
    private final meepio.kaer.storage.mapper.SiteRoleMapper roles;
    private final InstanceMapper sessions;
    private final PresenceMapper ips;
    private final ReportRetention retention;
    public PresenceService(InstanceMapper sessions,PresenceMapper ips,ReportRetention retention,
                           meepio.kaer.storage.mapper.SiteRoleMapper roles, KaerMetrics metrics) {
        this.roles=roles;
        this.sessions=sessions; this.ips=ips; this.retention=retention;
        this.metrics=metrics;
    }

    @Transactional
    public void report(String scope,String ip,Wire.ClientReport report) {
        metrics.reportReceived();
        boolean known=ip!=null && !ip.isEmpty();
        // 按配置集固定加锁顺序，避免两个多订阅报告以相反顺序写入相同的 IP 行。
        java.util.List<Wire.Subscription> subscriptions = new java.util.ArrayList<>(report.getSubscriptionsList());
        subscriptions.sort(java.util.Comparator.comparing(Wire.Subscription::getDataSetId));
        meepio.kaer.storage.model.SiteRole site=roles.get(scope);
        long generation=site==null ? 0 : site.generation;
        for (Wire.Subscription sub:subscriptions) {
            // 旧代次的版本号可能已被新主重新分配，等待 SDK 提交新代次 ACK。
            if (sub.getGeneration()!=generation) {
                metrics.reportStaleGeneration();
                continue;
            }
            Long last=sessions.lastSequence(scope,sub.getDataSetId(),report.getInstance(),report.getBoot());
            if (last!=null && last>=report.getSequence()) {
                metrics.reportDuplicate();
                continue;
            }
            InstanceReportRow row = new InstanceReportRow();
            row.scope = scope;
            row.dataSetId = sub.getDataSetId();
            row.instance = report.getInstance();
            row.boot = report.getBoot();
            row.clientIp = ip;
            row.sequence = report.getSequence();
            row.revision = sub.getRevision();
            row.fetched = sub.getFetched();
            row.applied = sub.getApplied();
            row.error = sub.getError();
            row.notified = sub.getNotifiedVersion();
            row.notifyFailedVersion = sub.getNotifyFailedVersion();
            row.notifyError = sub.getNotifyError();
            row.loadState = sub.getLoadState();
            row.notificationPending = sub.hasNotificationPending() ? sub.getNotificationPending() : null;
            sessions.report(row);
            metrics.reportAccepted();
            if (known) touchSubscription(scope, sub.getDataSetId(), ip, sub.getApplied());
        }
    }

    private void touchSubscription(String scope, String dataSetId, String ip, long applied) {
        // 热路径：地址已在线、未删除且在活跃窗口内时，一次条件更新即可续期并刷新最后生效版本。
        if (ips.touchOnline(scope, dataSetId, ip, applied, retention.activeSeconds()) > 0) return;
        // 首次上报、离线恢复、过期后重连或删除后恢复需要完整状态转换并记录 ONLINE 事件日志。
        ips.ensure(scope,dataSetId,ip);
        int state=ips.lockState(scope,dataSetId,ip,retention.activeSeconds());
        if (state==2) expire(scope,dataSetId,ip);
        if (state!=1) ips.log(scope,dataSetId,ip,"ONLINE","REPORT");
        ips.touch(scope,dataSetId,ip,applied);
    }

    /** 删除与事件写入同一事务。若心跳已恢复在线，条件更新失败，由控制台重新读取状态。 */
    @Transactional
    public boolean deleteOffline(String scope, String dataSetId, String ip) {
        if (ips.markDeleted(scope, dataSetId, ip) == 0) return false;
        ips.log(scope, dataSetId, ip, "DELETED", "ADMIN_DELETE");
        return true;
    }

    /** 条件更新成功的节点负责写下线日志，其他扫描节点无需重复记录。 */
    @Transactional
    public void expire(String scope,String dataSetId,String ip) {
        if (ips.expire(scope,dataSetId,ip,retention.activeSeconds())>0) ips.log(scope,dataSetId,ip,"OFFLINE","TIMEOUT");
    }
}
