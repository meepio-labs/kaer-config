package meepio.kaer.server.instance;

import meepio.kaer.server.observability.KaerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 分发面的 Watch 会话目录维护任务。
 *
 * <p>只处理 Watch 连接级目录，不改动实例报告与地址在线的既有判定逻辑。两项任务相互独立：
 * 先把超过活跃窗口仍未刷新的在线会话收敛为 STALE，再分批删除超过保留期的已关闭会话，
 * 覆盖分发节点进程异常退出后残留的在线行。</p>
 */
@Component
public class WatchSessionMaintenance {
    /** 维护日志，记录数据库异常以便定位；正常扫描与清理通过指标观察。 */
    private static final Logger LOG = LoggerFactory.getLogger(WatchSessionMaintenance.class);
    /** Watch 会话目录持久化服务。 */
    private final WatchSessionService sessions;
    /** 会话活跃窗口与保留期限配置。 */
    private final WatchSessionSettings settings;
    /** 记录扫描收敛、清理与失败指标。 */
    private final KaerMetrics metrics;

    public WatchSessionMaintenance(WatchSessionService sessions, WatchSessionSettings settings,
                                   KaerMetrics metrics) {
        this.sessions = sessions;
        this.settings = settings;
        this.metrics = metrics;
    }

    /** 周期把超过活跃窗口的残留在线会话收敛为 STALE。 */
    @Scheduled(fixedDelayString = "${kaer.watch-session.scan-ms:5000}",
            initialDelayString = "${kaer.watch-session.scan-initial-delay-ms:5000}")
    public void scanStale() {
        try {
            int closed = sessions.closeStale(settings.activeSeconds());
            if (closed > 0) {
                metrics.watchSessionStaleClosed(closed);
                LOG.info("marked {} stale watch session(s) offline", closed);
            }
        } catch (RuntimeException e) {
            metrics.watchSessionScanFailed();
            LOG.warn("watch session stale scan failed", e);
        }
    }

    /** 周期分批清理超过保留期限的已关闭 Watch 会话。 */
    @Scheduled(fixedDelayString = "${kaer.watch-session.cleanup-delay-ms:60000}", initialDelay = 60000)
    public void cleanExpired() {
        try {
            int purged = sessions.purgeClosed(settings.retentionDays());
            if (purged > 0) {
                metrics.watchSessionPurged(purged);
                LOG.info("purged {} closed watch session(s)", purged);
            }
        } catch (RuntimeException e) {
            metrics.watchSessionCleanupFailed();
            LOG.warn("watch session cleanup failed", e);
        }
    }
}
