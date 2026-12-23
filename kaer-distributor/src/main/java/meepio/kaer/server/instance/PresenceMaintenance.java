package meepio.kaer.server.instance;

import meepio.kaer.storage.mapper.PresenceMapper;
import java.util.Map;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 分发面的实例在线状态维护任务。
 *
 * <p>该任务只存在于配置分发进程，负责两件与数据面连续性直接相关的工作：</p>
 * <ol>
 *   <li>周期扫描超过活跃窗口的实例 IP 行，将状态从在线更新为离线并记录超时日志；</li>
 *   <li>按保留期限分批清理历史实例报告，避免 instance_report 无限增长。</li>
 * </ol>
 *
 * <p>控制面只读取同一份数据库中的状态，不参与定时状态推进。因此即使控制面进程重启或暂时不可用，
 * 实例离线判定和日志记录仍会持续执行。</p>
 */
@Component
public class PresenceMaintenance {
    /** 查询已超时实例 IP 并执行条件离线的数据访问接口。 */
    private final PresenceMapper ips;
    /** 对超时实例执行条件更新并写入离线日志的服务。 */
    private final PresenceService presence;
    /** 提供活跃窗口配置与历史报告清理能力的共享组件。 */
    private final ReportRetention retention;

    /** 注入实例在线状态维护依赖。 */
    public PresenceMaintenance(PresenceMapper ips, PresenceService presence, ReportRetention retention) {
        this.ips = ips;
        this.presence = presence;
        this.retention = retention;
    }

    /**
     * 周期扫描超过活跃窗口的实例，并逐个执行条件离线。
     *
     * <p>数据库条件更新保证只有真正从在线变为离线的节点写入 OFFLINE 日志，
     * 多分发节点并行扫描时不会重复记录。</p>
     */
    @Scheduled(fixedDelayString = "${kaer.instance-scan-ms:5000}")
    public void scanExpired() {
        for (Map<String, String> row : ips.expired(retention.activeSeconds())) {
            presence.expire(row.get("SCOPE"), row.get("NAME"), row.get("IP"));
        }
    }

    /** 周期清理超过保留期限的历史实例报告，单次清理量由持久层限制。 */
    @Scheduled(fixedDelayString = "${kaer.instance-cleanup-delay-ms:60000}", initialDelay = 60000)
    public void cleanExpiredReports() {
        retention.clean();
    }
}
