package meepio.kaer.server.instance;

import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.PresenceMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * 分发面的实例在线状态维护任务。
 *
 * <p>该任务只存在于配置分发进程，负责两件与数据面连续性直接相关的工作：</p>
 * <ol>
 *   <li>周期分批扫描超过活跃窗口的实例 IP 行，将状态从在线更新为离线并记录超时日志；</li>
 *   <li>按保留期限分批清理历史实例报告，避免 instance_report 无限增长。</li>
 * </ol>
 *
 * <p>控制面只读取同一份数据库中的状态，不参与定时状态推进。因此即使控制面进程重启或暂时不可用，
 * 实例离线判定和日志记录仍会持续执行。</p>
 */
@Component
public class PresenceMaintenance {
    /** 扫描失败日志，记录数据库异常以便定位；成功扫描通过事件日志和指标观察。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceMaintenance.class);
    /** 查询已超时实例 IP 并执行条件离线的数据访问接口。 */
    private final PresenceMapper ips;
    /** 对超时实例执行条件更新并写入离线日志的服务。 */
    private final PresenceService presence;
    /** 提供活跃窗口配置与历史报告清理能力的共享组件。 */
    private final ReportRetention retention;
    /** 记录扫描批次、离线转换、积压截断和失败次数指标。 */
    private final KaerMetrics metrics;
    /** 单批查询并处理的过期地址数量上限。 */
    private final int batchSize;
    /** 单轮调度最多执行的批次数，避免积压时一次扫描长时间占用数据库。 */
    private final int maxBatches;

    /** 注入实例在线状态维护依赖，并校验扫描批量配置。 */
    public PresenceMaintenance(PresenceMapper ips, PresenceService presence, ReportRetention retention,
            KaerMetrics metrics,
            @Value("${kaer.instance-scan-batch-size:500}") int batchSize,
            @Value("${kaer.instance-scan-max-batches:10}") int maxBatches) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("kaer.instance-scan-batch-size must be positive");
        }
        if (maxBatches <= 0) {
            throw new IllegalArgumentException("kaer.instance-scan-max-batches must be positive");
        }
        this.ips = ips;
        this.presence = presence;
        this.retention = retention;
        this.metrics = metrics;
        this.batchSize = batchSize;
        this.maxBatches = maxBatches;
    }

    /**
     * 周期分批扫描超过活跃窗口的实例，并逐个执行条件离线。
     *
     * <p>单轮最多执行 maxBatches 个批次，每批最多查询 batchSize 个过期地址；本批不足一批说明已无积压，
     * 提前结束。数据库条件更新保证只有真正从在线变为离线的节点写入 OFFLINE 日志，
     * 多分发节点并行扫描时不会重复记录。达到批次上限仍未清空时记录截断指标，剩余积压留待下一轮处理。</p>
     */
    @Scheduled(fixedDelayString = "${kaer.instance-scan-ms:5000}",
            initialDelayString = "${kaer.instance-scan-initial-delay-ms:0}")
    public void scanExpired() {
        try {
            int offline = 0;
            boolean lastBatchFull = false;
            for (int batch = 0; batch < maxBatches; batch++) {
                List<Map<String, String>> rows = ips.expired(retention.activeSeconds(), batchSize);
                if (rows.isEmpty()) {
                    lastBatchFull = false;
                    break;
                }
                metrics.instanceScanBatch();
                for (Map<String, String> row : rows) {
                    if (presence.expire(row.get("SCOPE"), row.get("NAME"), row.get("IP"))) {
                        offline++;
                    }
                }
                lastBatchFull = rows.size() >= batchSize;
                if (!lastBatchFull) break;
            }
            if (offline > 0) {
                metrics.instanceScanOffline(offline);
            }
            if (lastBatchFull) {
                metrics.instanceScanTruncated();
            }
        } catch (RuntimeException e) {
            metrics.instanceScanFailed();
            LOG.warn("instance expiry scan failed", e);
        }
    }

    /** 周期清理超过保留期限的历史实例报告，单次清理量由持久层限制。 */
    @Scheduled(fixedDelayString = "${kaer.instance-cleanup-delay-ms:60000}", initialDelay = 60000)
    public void cleanExpiredReports() {
        retention.clean();
    }
}
