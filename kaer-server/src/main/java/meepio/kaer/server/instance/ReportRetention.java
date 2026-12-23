package meepio.kaer.server.instance;

import meepio.kaer.storage.mapper.InstanceMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 统一校验活跃窗口与保留期限，数据库接收时间同时用于展示和回收。 */
@Component
public class ReportRetention {
    final int activeSeconds;
    private final int days;
    private final InstanceMapper reports;

    public ReportRetention(InstanceMapper reports,
            @Value("${kaer.instance-active-seconds:30}") int activeSeconds,
            @Value("${kaer.instance-retention-days:30}") int days) {
        if (activeSeconds <= 0 || days <= 0 || days * 86400L <= activeSeconds)
            throw new IllegalArgumentException("instance retention must exceed a positive activity window");
        this.activeSeconds = activeSeconds;
        this.days = days;
        this.reports = reports;
    }

    /** 供控制台与发布前校验读取统一的实例在线判定窗口。 */
    public int activeSeconds() {
        return activeSeconds;
    }

    /** 分批删除，每次调用控制在一个短事务内，积压在后续周期继续处理。 */
    @Scheduled(fixedDelayString = "${kaer.instance-cleanup-delay-ms:60000}", initialDelay = 60000)
    public void clean() {
        reports.purgeExpired(days);
    }
}
