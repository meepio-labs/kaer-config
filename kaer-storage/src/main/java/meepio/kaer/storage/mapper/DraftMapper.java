package meepio.kaer.storage.mapper;

import meepio.kaer.storage.model.DraftRow;

import java.util.List;
import org.apache.ibatis.annotations.Param;

/** 草稿的 MyBatis 映射，查询和状态更新均携带 scope。 */
public interface DraftMapper {
    /** 保存待审命令及提交者摘要，初始状态为 SUBMITTED。 */
    void insert(@Param("id") String id,
            @Param("scope") String scope,
            @Param("dataSetId") String dataSetId,
            @Param("owner") String owner,
            @Param("command") String command);

    /** 按范围列出草稿，列表投影只返回控制台所需字段。 */
    List<DraftRow> list(@Param("scope") String scope);

    /** 在审批事务内锁定指定草稿并读取命令及提交人。 */
    DraftRow lock(@Param("scope") String scope, @Param("id") String id);

    /** 仅将待审草稿切换到 RELEASED 并保存审核人摘要。 */
    void release(@Param("scope") String scope, @Param("id") String id, @Param("reviewer") String reviewer);
}
