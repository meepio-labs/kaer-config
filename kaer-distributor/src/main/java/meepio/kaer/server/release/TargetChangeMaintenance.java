package meepio.kaer.server.release;

import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.ReleaseMapper;

import javax.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 分发变更游标表的保留期清理任务。
 *
 * <p>target_change 只用于让分发节点增量感知发布变化，历史记录超过保留期后没有继续读取的价值。
 * 清理采用按创建时间分批删除，单批最多 500 条，避免一次删除积压数据形成长事务。
 * 即使清理期间仍有节点游标落后，低频全量核对也会重新对齐数据库当前目标。</p>
 */
@Component
public class TargetChangeMaintenance {
    /** 清理任务日志，记录单轮删除总量和异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(TargetChangeMaintenance.class);
    /** 单批删除上限，与 ReleaseMapper.xml 中的 LIMIT 保持一致。 */
    private static final int BATCH_SIZE = 500;

    /** 读取并删除过期的分发变更游标。 */
    private final ReleaseMapper releases;
    /** 记录清理行数和失败次数指标。 */
    private final KaerMetrics metrics;

    /** 变更游标保留天数，必须大于全量核对间隔，避免定期核对兜底前就删掉仍在使用的增量记录。 */
    @Value("${kaer.distribution.change-retention-days:7}")
    int retentionDays = 7;
    /** 单轮清理最多执行的批次数，控制一次调度占用的数据库时间。 */
    @Value("${kaer.distribution.change-cleanup-batches:10}")
    int maxBatches = 10;
    /** 全量核对间隔毫秒，用于校验保留期配置是否充足。 */
    @Value("${kaer.distribution.reconcile-ms:30000}")
    long reconcileMillis = 30000;

    /** 注入数据访问接口和指标采集器。 */
    public TargetChangeMaintenance(ReleaseMapper releases, KaerMetrics metrics) {
        this.releases = releases;
        this.metrics = metrics;
    }

    /** 启动时校验保留期配置，防止配置成零天或小于核对周期导致游标被过早删除。 */
    @PostConstruct
    public void validate() {
        if (retentionDays <= 0) {
            throw new IllegalArgumentException("kaer.distribution.change-retention-days must be positive");
        }
        if (maxBatches <= 0) {
            throw new IllegalArgumentException("kaer.distribution.change-cleanup-batches must be positive");
        }
        // 保留时间必须明显大于核对周期，至少覆盖一个完整核对间隔再留余量。
        if (retentionDays * 86400000L <= Math.max(1000L, reconcileMillis)) {
            throw new IllegalArgumentException("target_change retention must exceed distribution reconcile interval");
        }
    }

    /** 周期分批清理过期变更游标，单轮最多执行配置的批次数。 */
    @Scheduled(fixedDelayString = "${kaer.distribution.change-cleanup-delay-ms:60000}", initialDelay = 60000)
    public void clean() {
        try {
            int total = 0;
            int batches = Math.max(1, maxBatches);
            for (int batch = 0; batch < batches; batch++) {
                int deleted = releases.purgeChangesBefore(retentionDays);
                if (deleted <= 0) break;
                total += deleted;
                // 本批未达到上限说明已清理干净，不必继续执行后续批次。
                if (deleted < BATCH_SIZE) break;
            }
            if (total > 0) {
                metrics.changesPurged(total);
                LOG.info("purged {} target_change rows older than {} days", total, retentionDays);
            }
        } catch (RuntimeException e) {
            metrics.changePurgeFailed();
            LOG.warn("target_change retention cleanup failed", e);
        }
    }
}
