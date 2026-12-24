package meepio.kaer.server.instance;

import meepio.kaer.storage.mapper.InstanceMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 统一校验实例活跃窗口与报告保留期限，数据库接收时间同时用于在线判定和过期回收。
 *
 * <p>本组件只提供配置读取与清理动作，不自行注册定时任务。控制面只读取活跃窗口查询实例列表，
 * 分发面通过 {@code PresenceMaintenance} 定时执行在线超时扫描与过期报告清理，
 * 避免拆成独立进程后出现所有角色同时重复调度的问题。</p>
 */
@Component
public class ReportRetention {
    /** 客户端心跳固定周期为 10 秒；活跃窗口至少保留 30 秒，才能容忍一次完整心跳丢失并留出调度余量。 */
    static final int MIN_ACTIVE_SECONDS = 30;
    /** 允许的实例活跃窗口秒数，超过该窗口未上报即判定离线。 */
    final int activeSeconds;
    /** 实例报告保留天数，超过该期限且不再活跃的记录由清理任务回收。 */
    private final int days;
    /** 执行过期实例报告清理的 MyBatis Mapper。 */
    private final InstanceMapper reports;

    /** 校验活跃窗口不低于心跳安全下限且小于保留期限，避免因心跳抖动误判离线或在线窗口与清理周期冲突。 */
    public ReportRetention(InstanceMapper reports,
            @Value("${kaer.instance-active-seconds:30}") int activeSeconds,
            @Value("${kaer.instance-retention-days:30}") int days) {
        if (activeSeconds < MIN_ACTIVE_SECONDS)
            throw new IllegalArgumentException("kaer.instance-active-seconds must be at least " + MIN_ACTIVE_SECONDS
                    + " seconds to tolerate a missed 10-second heartbeat");
        if (days <= 0 || days * 86400L <= activeSeconds)
            throw new IllegalArgumentException("instance retention must exceed a positive activity window");
        this.activeSeconds = activeSeconds;
        this.days = days;
        this.reports = reports;
    }

    /** 供控制台与发布前校验读取统一的实例在线判定窗口。 */
    public int activeSeconds() {
        return activeSeconds;
    }

    /**
     * 分批删除超出保留期限的实例报告，每次调用控制在一个短事务内。
     *
     * <p>调度由分发面的 {@code PresenceMaintenance} 负责，单次无法清空的积压会在后续周期继续处理。</p>
     */
    public void clean() {
        reports.purgeExpired(days);
    }
}
