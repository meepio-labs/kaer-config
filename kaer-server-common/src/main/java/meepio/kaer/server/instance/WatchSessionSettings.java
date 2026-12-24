package meepio.kaer.server.instance;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Watch 会话目录的活跃窗口与保留策略。
 *
 * <p>客户端心跳固定周期为 10 秒，活跃窗口不得小于 30 秒；目录清理任务负责把进程异常退出后
 * 残留的在线会话收敛为 STALE，并分批回收超过保留期限的已关闭会话。</p>
 */
@Component
public class WatchSessionSettings {
    /** 活跃窗口安全下限，容忍一次完整心跳丢失。 */
    static final int MIN_ACTIVE_SECONDS = 30;
    /** 目录中判定会话仍活跃的最近上报窗口秒数。 */
    private final int activeSeconds;
    /** 已关闭会话目录行的保留天数。 */
    private final int retentionDays;

    public WatchSessionSettings(@Value("${kaer.watch-session.active-seconds:90}") int activeSeconds,
                                @Value("${kaer.watch-session.retention-days:30}") int retentionDays) {
        if (activeSeconds < MIN_ACTIVE_SECONDS) {
            throw new IllegalArgumentException("kaer.watch-session.active-seconds must be at least "
                    + MIN_ACTIVE_SECONDS + " seconds");
        }
        if (retentionDays <= 0 || retentionDays * 86400L <= activeSeconds) {
            throw new IllegalArgumentException("kaer.watch-session.retention-days must exceed the active window");
        }
        this.activeSeconds = activeSeconds;
        this.retentionDays = retentionDays;
    }

    /** 返回会话目录的活跃窗口秒数。 */
    public int activeSeconds() {
        return activeSeconds;
    }

    /** 返回已关闭会话目录行的保留天数。 */
    public int retentionDays() {
        return retentionDays;
    }
}
