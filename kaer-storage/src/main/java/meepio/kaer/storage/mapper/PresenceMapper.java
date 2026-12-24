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
     * <p>为避免同一 IP 上多个实例的高频心跳反复写同一行，只有当生效版本变化或距上次续期超过
     * refreshSeconds 时才真正更新 seen；返回 0 表示需要进一步判断是“仍新鲜”还是需要完整状态转换。</p>
     */
    int touchOnline(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip,
            @Param("applied") long applied, @Param("seconds") int seconds, @Param("refreshSeconds") int refreshSeconds);
    /**
     * 判断地址是否仍在线、生效版本一致且处于续期节流窗口内。
     *
     * <p>返回 1 表示本次心跳无需重复写 subscription_ip；返回 0 或 null 表示需要执行完整状态转换。</p>
     */
    Integer freshOnline(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip,
            @Param("applied") long applied, @Param("seconds") int seconds, @Param("refreshSeconds") int refreshSeconds);
    void touch(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("applied") long applied);
    int expire(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("seconds") int seconds);
    /**
     * 仅当同一 IP 下不存在仍在活跃窗口内、由有效连接持有的实例会话时，才把地址从在线置为离线。
     *
     * <p>条件更新与实例上报事务互斥，跨分发节点并发关闭连接时也只有最后一个会话关闭的节点会完成状态转换。</p>
     */
    int expireIfNoActiveSession(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("ip") String ip, @Param("seconds") int seconds);
    /** 查询地址当前是否仍为在线状态，用于区分快速下线时的保留在线与其他情况。 */
    int isOnline(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip);
    /** Only an offline address may be hidden. The conditional update serializes with heartbeats. */
    int markDeleted(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip);
    void log(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip, @Param("type") String type, @Param("reason") String reason);
    /** 按最旧 seen 顺序查询超出活跃窗口的在线地址，单次最多返回 limit 行。 */
    List<Map<String,String>> expired(@Param("seconds") int seconds, @Param("limit") int limit);
    long countVisibleAddresses(@Param("scope") String scope, @Param("dataSetId") String dataSetId);
    List<Map<String,Object>> addresses(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("deleted") boolean deleted, @Param("offset") long offset, @Param("limit") int limit);
    List<Map<String,Object>> connectionEvents(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("ip") String ip,
            @Param("before") Long before, @Param("limit") int limit);
    List<Map<String,Object>> events(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("offset") long offset);
}
