package meepio.kaer.storage.mapper;

import meepio.kaer.storage.model.InstanceReportRow;

import java.util.List;
import java.util.Map;
import org.apache.ibatis.annotations.Param;

/** 管理实例上报数据，按配置集、实例和客户端启动标识分别保存。 */
public interface InstanceMapper {
    /** 按数据库时间筛选有效窗口内的会话，依最后上报时间倒序排列。 */
    List<Map<String, Object>> activeReports(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("windowSeconds") int windowSeconds);

    /** 批量汇总当前页每个 IP 的活跃会话，历史启动会话不参与版本比较。 */
    List<Map<String,Object>> activeVersions(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("ips") List<String> ips, @Param("windowSeconds") int windowSeconds);

    List<Map<String,Object>> sessionsAtIp(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("ip") String ip, @Param("windowSeconds") int windowSeconds, @Param("offset") long offset);

    /** 当前配置集在线会话的去重地址。 */
    List<String> onlineIps(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("windowSeconds") int windowSeconds);

    /** 查询指定 IP 下在线且存在通知失败记录的会话，供管理后台手动重推使用。 */
    List<Map<String, Object>> activeNotifyFailures(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("ip") String ip, @Param("windowSeconds") int windowSeconds,
            @Param("instance") String instance, @Param("boot") String boot);

    /** 按页读取已超时的启动会话，避免一次加载全部历史。 */
    List<Map<String, Object>> offlineReports(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("windowSeconds") int windowSeconds, @Param("offset") long offset);

    /** 每批最多删除 500 条过期报告，降低清理事务对实时上报的影响。 */
    int purgeExpired(@Param("days") int days);

    Long lastSequence(@Param("scope") String scope,@Param("dataSetId") String dataSetId,@Param("instance") String instance,@Param("boot") String boot);

    /**
     * 心跳快路径：仅当会话已存在、序号前进且业务状态未变化时刷新 seen 与 seq。
     *
     * <p>稳态心跳只需要续期和推进序号，返回 0 表示会话不存在、序号过期或状态发生变化，
     * 由调用方回退到 {@link #report(InstanceReportRow)} 完成完整 upsert 或重复报告判定。</p>
     */
    int heartbeat(InstanceReportRow report);

    /** 同一 boot 下仅接受更大 sequence，旧包和重复包无法覆盖新报告；新 boot 单独建行。 */
    void report(InstanceReportRow report);

    /**
     * 将同一会话当前仍由连接持有的行标记为已断开。
     *
     * <p>只有存储序号不大于关闭连接观察到的序号时才更新，避免旧连接关闭时把同 boot 重连后
     * 已上报更高序号的新连接误标记为断开。</p>
     */
    int markDisconnected(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("instance") String instance, @Param("boot") String boot, @Param("sequence") long sequence);
}
