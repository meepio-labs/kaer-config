package meepio.kaer.storage.mapper;

import org.apache.ibatis.annotations.Param;
import java.util.List;
import java.util.Map;

/** 按工作空间、配置集和来源 IP 汇总心跳，日志在相同事务内追加。 */
public interface PresenceMapper {
    void ensure(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip);
    int lockState(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("seconds") int seconds);
    /**
     * 在线且未删除、仍在活跃窗口内的地址直接续期并更新最后生效版本。
     *
     * <p>条件更新命中时无需再加锁查询和追加事件日志；返回 0 表示需要回退到完整状态转换流程。</p>
     */
    int touchOnline(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip,
            @Param("applied") long applied, @Param("seconds") int seconds);
    void touch(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("applied") long applied);
    int expire(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("seconds") int seconds);
    /** Only an offline address may be hidden. The conditional update serializes with heartbeats. */
    int markDeleted(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip);
    void log(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("type") String type, @Param("reason") String reason);
    List<Map<String,String>> expired(@Param("seconds") int seconds);
    long countVisibleAddresses(@Param("scope") String scope, @Param("dataSetId") String dataSetId);
    List<Map<String,Object>> addresses(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("deleted") boolean deleted, @Param("offset") long offset, @Param("limit") int limit);
    List<Map<String,Object>> connectionEvents(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip,
            @Param("before") Long before, @Param("limit") int limit);
    List<Map<String,Object>> events(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("offset") long offset);
}
