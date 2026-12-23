package meepio.kaer.storage.mapper;

import meepio.kaer.storage.model.FieldEditRow;
import meepio.kaer.storage.model.ReleasePlan;
import meepio.kaer.storage.model.SnapshotRow;
import meepio.kaer.storage.model.TargetPlanRow;
import meepio.kaer.storage.model.TargetRow;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.apache.ibatis.annotations.Param;

/** 发布状态机的数据访问接口，scope 和 name 共同界定计划及内容版本的归属。 */
public interface ReleaseMapper {
    void saveDelivery(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("plan") ReleasePlan plan,
                      @Param("state") String state, @Param("proof") String proof);
    void freezeIps(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("plan") ReleasePlan plan);
    String proof(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("revision") long revision);
    List<Map<String,Object>> pending(@Param("scope") String scope);
    int confirm(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("revision") long revision,
                @Param("proof") String proof, @Param("replica") String replica);

    /** 配置集尚不存在时创建全零版本的初始计划，已存在则保留原状态。 */
    void createDataSet(@Param("scope") String scope, @Param("dataSetId") String dataSetId);
    void ensureDataSet(@Param("scope") String scope, @Param("dataSetId") String dataSetId);

    /** 以行锁读取计划，在同一发布事务中串行处理该配置集的并发命令。 */
    ReleasePlan lockPlan(@Param("scope") String scope, @Param("dataSetId") String dataSetId);

    /** 按请求号查找原发布结果及指纹，用于幂等判断。 */
    Map<String, Object> publication(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("requestId") String requestId);

    /** 读取特定内容版本的完整字节和字段格式。 */
    SnapshotRow snapshot(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("version") long version);

    /** 追加一个不可变内容版本，保存原始字节、摘要和可选的格式映射。 */
    void insertSnapshot(@Param("scope") String scope,
            @Param("dataSetId") String dataSetId,
            @Param("version") long version,
            @Param("digest") String digest,
            @Param("content") byte[] content,
            @Param("formats") String formats);

    /** 写回计划状态、灰度比例及已推进的修订。 */
    void updatePlan(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("plan") ReleasePlan plan);

    /** 保存操作原因、命令指纹和结果修订，供审计与请求重试。 */
    void recordPublication(@Param("scope") String scope,
            @Param("dataSetId") String dataSetId,
            @Param("requestId") String requestId,
            @Param("fingerprint") String fingerprint,
            @Param("revision") long revision,
            @Param("version") long version,
            @Param("action") String action,
            @Param("reason") String reason,
            @Param("operator") String operator);

    /** 追加一条分发变更游标，供各节点增量刷新已连接的订阅。 */
    void appendChange(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
                      @Param("revision") long revision);

    /**
     * 读取游标之后、指定上界之内且属于本节点订阅范围的最多 500 条变更，按自增 ID 升序。
     *
     * <p>把工作空间集合下推到数据库，避免每个分发节点每秒扫描与自己无关的变更行；
     * 上界由调用方从 latestChangeId 取得，用于在确认区间内没有更多匹配行后安全推进游标。</p>
     */
    List<Map<String, Object>> changesBetween(@Param("after") long after,
                                             @Param("upTo") long upTo,
                                             @Param("scopes") Collection<String> scopes);

    /** 返回当前最大变更 ID，节点启动时用它作为增量起点。 */
    long latestChangeId();

    /** 按创建时间分批删除超出保留期的分发变更游标，单批最多 500 条。 */
    int purgeChangesBefore(@Param("days") int days);

    /** 追加供副本重放的原始命令，与计划更新在同一事务提交。 */
    void appendEvent(@Param("scope") String scope,
            @Param("dataSetId") String dataSetId,
            @Param("revision") long revision,
            @Param("payload") String payload);

    /** 取 after 之后最多八条事件，按修订递增返回。 */
    List<String> events(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("after") long after);

    /** 按固定桶号选择稳定或候选快照，并一起查询计划修订和内容摘要。 */
    TargetRow target(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("bucket") int bucket, @Param("ip") String ip);

    /**
     * 一次查询读取当前生效的交付计划或配置集计划，并携带稳定、候选两份快照摘要和站点代次。
     * 分发节点按配置集缓存该结果，再在内存中为每个实例计算目标版本。
     */
    TargetPlanRow targetPlan(@Param("scope") String scope, @Param("dataSetId") String dataSetId);

    /** 读取某次跨机房交付计划冻结的灰度 IP，避免二次读取可变配置计划。 */
    List<String> deliveryIps(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
                             @Param("revision") long revision);

    void addGrayIp(@Param("scope") String scope,@Param("dataSetId") String dataSetId,@Param("version") long version,@Param("ip") String ip);
    List<String> grayIps(@Param("scope") String scope,@Param("dataSetId") String dataSetId,@Param("version") long version);

    List<FieldEditRow> pendingEdits(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("owner") String owner);
    void appendEdit(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
                    @Param("owner") String owner, @Param("row") FieldEditRow row, @Param("active") boolean active);
    void closeEdit(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("owner") String owner, @Param("id") String id);

    /** 返回授权范围内的配置集及其当前计划。 */
    List<Map<String, Object>> listDataSets(@Param("scope") String scope);

    /** 按修订倒序查询某集的发布、回滚与灰度操作。 */
    List<Map<String, Object>> historyPage(@Param("scope") String scope, @Param("dataSetId") String dataSetId,
            @Param("revision") long revision, @Param("size") int size, @Param("offset") long offset);

    long countHistory(@Param("scope") String scope, @Param("dataSetId") String dataSetId, @Param("revision") long revision);

    List<Map<String, Object>> history(@Param("scope") String scope, @Param("dataSetId") String dataSetId);
}
