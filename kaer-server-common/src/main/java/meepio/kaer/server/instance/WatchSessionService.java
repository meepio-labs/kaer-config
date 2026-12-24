package meepio.kaer.server.instance;

import meepio.kaer.storage.mapper.WatchSessionMapper;
import meepio.kaer.storage.model.WatchSessionTouch;
import org.springframework.stereotype.Service;

import java.util.List;

/** 维护 Watch 连接会话目录，保证连接建立、报告与关闭三个阶段都有独立持久化入口。 */
@Service
public class WatchSessionService {
    /** Watch 会话目录的数据访问接口。 */
    private final WatchSessionMapper sessions;

    public WatchSessionService(WatchSessionMapper sessions) {
        this.sessions = sessions;
    }

    /** 记录连接建立；重复调用保持幂等，不复活已经关闭的会话。 */
    public void open(String sessionId, String scope, String instance, String clientIp, String nodeId) {
        sessions.open(sessionId, scope, instance, clientIp, nodeId);
    }

    /**
     * 记录一次已成功落库的客户端报告，刷新目录的最近活跃时间。
     *
     * <p>首次报告可能先于异步 open 任务执行。此时直接插入在线会话行，保留客户端 boot 和本次上报时间；
     * 晚到的 open 只做无操作插入，不会覆盖已经记录的报告信息。已关闭会话不会被报告重新写成在线。</p>
     */
    public int report(String sessionId, String scope, String instance, String clientIp, String nodeId, String boot) {
        return sessions.touch(sessionId, scope, instance, clientIp, nodeId, normalizeBoot(boot));
    }

    /** 批量刷新稳态心跳涉及的会话，减少逐连接更新语句数量。 */
    public int reportBatch(List<WatchSessionTouch> touches) {
        if (touches == null || touches.isEmpty()) return 0;
        for (WatchSessionTouch touch : touches) touch.boot = normalizeBoot(touch.boot);
        return sessions.touchBatch(touches);
    }

    /** 记录连接关闭；无报告会话也能落关闭行，且首次关闭原因和关闭时间不会被覆盖。 */
    public int close(String sessionId, String scope, String instance, String clientIp, String nodeId,
                     String boot, String reason) {
        String normalized = reason == null ? "" : reason.trim();
        if (normalized.isEmpty()) normalized = "CLOSED";
        if (normalized.length() > 32) normalized = normalized.substring(0, 32);
        return sessions.close(sessionId, scope, instance, clientIp, nodeId, normalizeBoot(boot), normalized);
    }

    /** 把超过活跃窗口仍标记在线的会话收敛为 STALE，处理进程异常退出后残留的连接行。 */
    public int closeStale(int activeSeconds) {
        return sessions.closeStale(activeSeconds);
    }

    /** 分批清理超过保留期限的已关闭会话。 */
    public int purgeClosed(int days) {
        return sessions.purgeClosed(days);
    }

    private static String normalizeBoot(String boot) {
        return boot == null ? "" : boot;
    }
}
