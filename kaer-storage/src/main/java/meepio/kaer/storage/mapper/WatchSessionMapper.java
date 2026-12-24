package meepio.kaer.storage.mapper;

import meepio.kaer.storage.model.WatchSessionTouch;
import org.apache.ibatis.annotations.Param;

import java.util.List;
import java.util.Map;

/** 管理分发节点上的 Watch 连接会话目录。 */
public interface WatchSessionMapper {
    /** 记录新建立的 Watch 会话；会话已存在时保持原有状态，不把已关闭会话重新写成在线。 */
    void open(@Param("sessionId") String sessionId, @Param("scope") String scope,
              @Param("instance") String instance, @Param("clientIp") String clientIp,
              @Param("nodeId") String nodeId);

    /**
     * 刷新单条会话最近一次有效上报时间与客户端启动标识。
     *
     * <p>会话尚未写入时创建在线行，覆盖首次报告先于异步 open 落库的并发窗口；
     * 会话已关闭时不做更新，避免晚到报告把离线会话复活。</p>
     */
    int touch(@Param("sessionId") String sessionId, @Param("scope") String scope,
              @Param("instance") String instance, @Param("clientIp") String clientIp,
              @Param("nodeId") String nodeId, @Param("boot") String boot);

    /** 在一个语句内批量刷新稳态心跳涉及的会话，降低大规模连接下的写放大。 */
    int touchBatch(@Param("touches") List<WatchSessionTouch> touches);

    /**
     * 标记会话关闭；会话不存在时直接插入关闭记录，首次关闭时间和原因不会被后续关闭覆盖。
     *
     * <p>关闭操作不覆盖已有报告字段，便于保留离线会话现场。</p>
     */
    int close(@Param("sessionId") String sessionId, @Param("scope") String scope,
              @Param("instance") String instance, @Param("clientIp") String clientIp,
              @Param("nodeId") String nodeId, @Param("boot") String boot, @Param("reason") String reason);

    /** 分页查询当前工作空间下的会话目录，可按配置集、实例、节点和在线状态过滤。 */
    List<Map<String, Object>> list(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("instance") String instance, @Param("nodeId") String nodeId,
            @Param("activeOnly") boolean activeOnly, @Param("activeSeconds") int activeSeconds,
            @Param("limit") int limit, @Param("offset") long offset);

    /** 把超过活跃窗口仍未上报且仍标记在线的会话收敛为 STALE 离线，覆盖进程异常退出留下的残留行。 */
    int closeStale(@Param("activeSeconds") int activeSeconds);

    /** 分批清理超过保留期限的已关闭会话。 */
    int purgeClosed(@Param("days") int days);
}
