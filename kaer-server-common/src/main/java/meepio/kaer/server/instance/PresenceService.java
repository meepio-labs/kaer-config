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
        // 按配置集固定加锁顺序，避免两个多订阅报告以相反顺序写入相同的 IP 行。
        java.util.List<Wire.Subscription> subscriptions = new java.util.ArrayList<>(report.getSubscriptionsList());
        subscriptions.sort(java.util.Comparator.comparing(Wire.Subscription::getDataSetId));
        meepio.kaer.storage.model.SiteRole site=roles.get(scope);
        long generation=site==null ? 0 : site.generation;
        java.util.List<Touch> touches = new java.util.ArrayList<>();
        for (Wire.Subscription sub:subscriptions) {
            Touch touch = accept(scope, ip, report, sub, generation);
            if (touch != null) touches.add(touch);
        }
        touchAll(touches);
    }

    /**
     * 在一个短事务内批量刷新节点聚合的稳态心跳。
     *
     * <p>同一批报告按 scope、配置集、实例、启动号和 IP 全局排序后再写入，与单份报告事务保持一致的加锁顺序，
     * 避免批量刷库与即时状态上报互相死锁。站点代次按 scope 在批内复用一次查询。</p>
     */
    @Transactional
    public void reportBatch(java.util.List<IncomingReport> reports) {
        if (reports == null || reports.isEmpty()) return;
        java.util.Map<String, meepio.kaer.storage.model.SiteRole> sites = new java.util.HashMap<>();
        java.util.List<BatchItem> items = new java.util.ArrayList<>();
        for (IncomingReport incoming : reports) {
            if (incoming == null || incoming.report == null) continue;
            metrics.reportReceived();
            meepio.kaer.storage.model.SiteRole site;
            if (sites.containsKey(incoming.scope)) {
                site = sites.get(incoming.scope);
            } else {
                site = roles.get(incoming.scope);
                sites.put(incoming.scope, site);
            }
            long generation = site == null ? 0 : site.generation;
            for (Wire.Subscription sub : incoming.report.getSubscriptionsList()) {
                items.add(new BatchItem(incoming.scope, incoming.clientIp, incoming.report, sub, generation));
            }
        }
        items.sort(PresenceService::compareBatchItems);
        java.util.List<Touch> touches = new java.util.ArrayList<>();
        for (BatchItem item : items) {
            Touch touch = accept(item.scope, item.clientIp, item.report, item.subscription, item.generation);
            if (touch != null) touches.add(touch);
        }
        touchAll(touches);
    }

    /**
     * 处理单个订阅状态，供即时上报和批量刷库共用。
     *
     * <p>本方法只更新 instance_report 行并把地址续期动作返回给事务尾部统一执行。
     * 所有上报与下线事务都先按固定顺序更新实例行，再更新 subscription_ip 行，
     * 避免多实例共享 IP 时出现跨表锁顺序反转。</p>
     */
    private Touch accept(String scope, String ip, Wire.ClientReport report, Wire.Subscription sub, long generation) {
        // 旧代次的版本号可能已被新主重新分配，等待 SDK 提交新代次 ACK。
        if (sub.getGeneration()!=generation) {
            metrics.reportStaleGeneration();
            return null;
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
        // 稳态心跳的状态字段通常完全未变化：单条条件 UPDATE 即可刷新 seen 与 seq，避免行锁查询和整行 upsert。
        // 只有状态变化、会话首次建立或序号过期时，才回退到原有完整流程完成 upsert 或重复判定。
        if (sessions.heartbeat(row) > 0) {
            metrics.reportHeartbeat();
        } else {
            Long last=sessions.lastSequence(scope,sub.getDataSetId(),report.getInstance(),report.getBoot());
            if (last!=null && last>=report.getSequence()) {
                metrics.reportDuplicate();
                return null;
            }
            sessions.report(row);
            metrics.reportStateChanged();
        }
        metrics.reportAccepted();
        if (ip == null || ip.isEmpty()) return null;
        return new Touch(scope, sub.getDataSetId(), ip, sub.getApplied());
    }

    /** 在实例行更新完成后按 scope、配置集、IP 和生效版本统一续期地址行。 */
    private void touchAll(java.util.List<Touch> touches) {
        if (touches.isEmpty()) return;
        touches.sort(PresenceService::compareTouches);
        for (Touch touch : touches) {
            touchSubscription(touch.scope, touch.dataSetId, touch.ip, touch.applied);
        }
    }

    /** 地址行固定加锁顺序：共享 IP 上多个实例按生效版本升序更新，最后保留最高生效版本。 */
    private static int compareTouches(Touch left, Touch right) {
        int result = left.scope.compareTo(right.scope);
        if (result != 0) return result;
        result = left.dataSetId.compareTo(right.dataSetId);
        if (result != 0) return result;
        result = left.ip.compareTo(right.ip);
        if (result != 0) return result;
        return Long.compare(left.applied, right.applied);
    }

    /** 按固定顺序比较批量项，确保不同事务以相同顺序获取实例行和地址行锁。 */
    private static int compareBatchItems(BatchItem left, BatchItem right) {
        int result = left.scope.compareTo(right.scope);
        if (result != 0) return result;
        result = left.subscription.getDataSetId().compareTo(right.subscription.getDataSetId());
        if (result != 0) return result;
        result = left.report.getInstance().compareTo(right.report.getInstance());
        if (result != 0) return result;
        result = left.report.getBoot().compareTo(right.report.getBoot());
        if (result != 0) return result;
        String leftIp = left.clientIp == null ? "" : left.clientIp;
        String rightIp = right.clientIp == null ? "" : right.clientIp;
        return leftIp.compareTo(rightIp);
    }

    /** 节点聚合后待批量刷新的单条上报。 */
    public static final class IncomingReport {
        final String scope;
        final String clientIp;
        final Wire.ClientReport report;

        public IncomingReport(String scope, String clientIp, Wire.ClientReport report) {
            this.scope = scope;
            this.clientIp = clientIp;
            this.report = report;
        }
    }

    /** 批量事务内按订阅展开后的工作项，便于统一排序加锁。 */
    private static final class BatchItem {
        final String scope;
        final String clientIp;
        final Wire.ClientReport report;
        final Wire.Subscription subscription;
        final long generation;

        BatchItem(String scope, String clientIp, Wire.ClientReport report,
                  Wire.Subscription subscription, long generation) {
            this.scope = scope;
            this.clientIp = clientIp;
            this.report = report;
            this.subscription = subscription;
            this.generation = generation;
        }
    }

    /** 事务尾部待执行的地址续期动作。 */
    private static final class Touch {
        final String scope;
        final String dataSetId;
        final String ip;
        final long applied;

        Touch(String scope, String dataSetId, String ip, long applied) {
            this.scope = scope;
            this.dataSetId = dataSetId;
            this.ip = ip;
            this.applied = applied;
        }
    }

    private void touchSubscription(String scope, String dataSetId, String ip, long applied) {
        // 同一 IP 上可能运行多个实例，如果每次心跳都续期会争用同一 subscription_ip 行。
        // 这里把续期窗口收敛为活跃窗口的三分之一：生效版本变化立即写入，否则每个窗口最多写一次，
        // 既保留至少两次续期余量，也显著降低共享 IP 场景下的数据库写放大。
        int activeSeconds = retention.activeSeconds();
        int refreshSeconds = Math.max(1, activeSeconds / 3);
        // 热路径：地址已在线、未删除且在活跃窗口内时，一次条件更新即可续期并刷新最后生效版本。
        if (ips.touchOnline(scope, dataSetId, ip, applied, activeSeconds, refreshSeconds) > 0) return;
        // 条件更新返回 0 可能是“刚续期过无需重复写”，也可能是离线、过期或已删除。
        // 先做一次无锁轻量查询区分两种情况，只有确实需要状态转换时才进入加锁流程与写入事件日志。
        Integer fresh = ips.freshOnline(scope, dataSetId, ip, applied, activeSeconds, refreshSeconds);
        if (fresh != null && fresh == 1) {
            metrics.presenceTouchSkipped();
            return;
        }
        // 首次上报、离线恢复、过期后重连或删除后恢复需要完整状态转换并记录 ONLINE 事件日志。
        ips.ensure(scope,dataSetId,ip);
        int state=ips.lockState(scope,dataSetId,ip,retention.activeSeconds());
        if (state==2) expire(scope,dataSetId,ip);
        if (state!=1) ips.log(scope,dataSetId,ip,"ONLINE","REPORT");
        ips.touch(scope,dataSetId,ip,applied);
    }

    /**
     * 处理 Watch 连接关闭后的快速下线。
     *
     * <p>先按关闭连接观察到的序号把对应实例会话标记为不再由连接持有，再在不存在其他活跃连接会话时
     * 把 subscription_ip 从在线切换为离线。序号条件保证旧连接关闭不会覆盖同 boot 重连后已经上报
     * 更高序号的新连接；地址条件更新保证同一 IP 上仍有其他会话或由其他分发节点持有的会话时不会被误下线。</p>
     */
    @Transactional
    public void disconnect(String scope, String clientIp, String instance, String boot, long sequence,
                           java.util.Collection<String> dataSetIds) {
        if (dataSetIds == null || dataSetIds.isEmpty()) return;
        metrics.presenceDisconnectAttempted();
        boolean known = clientIp != null && !clientIp.isEmpty();
        int offline = 0;
        int retained = 0;
        // 与 report 相同的排序顺序更新会话行与地址行，避免多个连接关闭和上报互相死锁。
        java.util.Set<String> sortedDataSets = new java.util.TreeSet<>(dataSetIds);
        for (String dataSetId : sortedDataSets) {
            sessions.markDisconnected(scope, dataSetId, instance, boot, sequence);
        }
        for (String dataSetId : sortedDataSets) {
            if (!known) continue;
            if (ips.expireIfNoActiveSession(scope, dataSetId, clientIp, retention.activeSeconds()) > 0) {
                ips.log(scope, dataSetId, clientIp, "OFFLINE", "DISCONNECT");
                offline++;
            } else if (ips.isOnline(scope, dataSetId, clientIp) > 0) {
                // 同一 IP 仍有其他连接持有该配置集的活跃会话，保留在线状态，等待该会话关闭或超时。
                retained++;
            }
        }
        if (offline > 0) metrics.presenceDisconnectOffline(offline);
        if (retained > 0) metrics.presenceDisconnectSkipped(retained);
    }

    /** 删除与事件写入同一事务。若心跳已恢复在线，条件更新失败，由控制台重新读取状态。 */
    @Transactional
    public boolean deleteOffline(String scope, String dataSetId, String ip) {
        if (ips.markDeleted(scope, dataSetId, ip) == 0) return false;
        ips.log(scope, dataSetId, ip, "DELETED", "ADMIN_DELETE");
        return true;
    }

    /** 条件更新成功的节点负责写下线日志，其他扫描节点无需重复记录。返回是否真正完成了在线到离线的状态转换。 */
    @Transactional
    public boolean expire(String scope,String dataSetId,String ip) {
        if (ips.expire(scope,dataSetId,ip,retention.activeSeconds())<=0) return false;
        ips.log(scope,dataSetId,ip,"OFFLINE","TIMEOUT");
        return true;
    }
}
