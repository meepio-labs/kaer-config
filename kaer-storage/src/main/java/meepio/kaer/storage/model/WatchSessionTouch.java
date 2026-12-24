package meepio.kaer.storage.model;

/** 批量刷新 Watch 会话最近上报时间时使用的轻量参数。 */
public class WatchSessionTouch {
    /** 当前进程内唯一标识一条 Watch 流的会话号。 */
    public String sessionId;
    /** 客户端本次启动标识，用于把会话目录和 instance_report 关联起来。 */
    public String boot;

    public WatchSessionTouch(String sessionId, String boot) {
        this.sessionId = sessionId;
        this.boot = boot == null ? "" : boot;
    }
}
