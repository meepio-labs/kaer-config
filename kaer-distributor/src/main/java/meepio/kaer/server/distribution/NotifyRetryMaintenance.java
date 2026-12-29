package meepio.kaer.server.distribution;

import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.NotifyRetryMapper;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 手动通知重推请求的过期与清理任务。
 *
 * <p>超过有效期仍未被任何持有连接的节点认领的请求标记为 EXPIRED，避免离线实例遗留的请求持续被扫描；
 * 已结束请求超过保留期后分批删除，避免请求表无限增长。</p>
 */
@Component
public class NotifyRetryMaintenance {
    /** 维护日志，记录过期与清理数量及数据库异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(NotifyRetryMaintenance.class);
    /** 重推请求持久化入口。 */
    private final NotifyRetryMapper notifyRetries;
    /** 记录过期请求数量，供监控观察无人消费的重推请求。 */
    private final KaerMetrics metrics;
    /** 重推请求有效期毫秒，与分发轮询读取窗口保持一致。 */
    @Value("${kaer.distribution.notify-retry-ttl-ms:30000}") long ttlMillis = 30000;
    /** 已结束请求保留天数，超过后分批清理。 */
    @Value("${kaer.distribution.notify-retry-retention-days:7}") int retentionDays = 7;
    /** 单轮最多执行的删除批次数，控制一次清理占用的数据库时间。 */
    @Value("${kaer.distribution.notify-retry-cleanup-batches:10}") int maxBatches = 10;

    public NotifyRetryMaintenance(NotifyRetryMapper notifyRetries, KaerMetrics metrics) {
        this.notifyRetries = notifyRetries;
        this.metrics = metrics;
    }

    /** 周期把过期未消费的请求标记为 EXPIRED，并分批清理超过保留期的历史记录。 */
    @Scheduled(fixedDelayString = "${kaer.distribution.notify-retry-cleanup-ms:60000}", initialDelay = 60000)
    public void clean() {
        try {
            long now = System.currentTimeMillis();
            int expired = notifyRetries.expire(now - Math.max(1L, ttlMillis));
            metrics.notifyRetriesExpired(expired);
            long before = now - TimeUnit.DAYS.toMillis(Math.max(1, retentionDays));
            int purged = 0;
            for (int i = 0; i < Math.max(1, maxBatches); i++) {
                int deleted = notifyRetries.purge(before);
                purged += deleted;
                if (deleted < 500) break;
            }
            if (expired > 0 || purged > 0)
                LOG.info("notify retry maintenance expired={} purged={}", expired, purged);
        } catch (RuntimeException e) {
            LOG.warn("notify retry maintenance failed", e);
        }
    }
}
