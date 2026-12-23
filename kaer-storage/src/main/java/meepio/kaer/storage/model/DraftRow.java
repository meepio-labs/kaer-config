package meepio.kaer.storage.model;

/** 草稿查询投影，列表与加锁查询只填充各自所需字段。 */
public class DraftRow {
    /** 草稿 UUID，也是命令执行时的请求幂等键。 */
    public String id;
    /** 草稿所属配置集。 */
    public String dataSetId;
    /** 待审 SUBMITTED 或已执行 RELEASED。 */
    public String state;
    /** 提交者凭证的摘要，供审批时比较身份。 */
    public String owner;
    /** 创建时保存的发布命令 JSON。 */
    public String command;
}
