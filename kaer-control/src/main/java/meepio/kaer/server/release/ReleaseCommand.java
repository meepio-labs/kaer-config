package meepio.kaer.server.release;

import meepio.kaer.server.draft.ConfigField;

/** 管理员提交的发布命令，也用作机房复制日志的载荷。 */
@com.fasterxml.jackson.annotation.JsonIgnoreProperties(ignoreUnknown = true)
public class ReleaseCommand {
    /** action 为操作类型，requestId 用于幂等，reason 用于审计，content 为完整 Properties 文本。 */
    public String action, requestId, reason, content;
    /** 结构化字段列表，发布时与 content 二选一；为空时从命令 JSON 省略。 */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public java.util.List<ConfigField> fields;
    /** 本批发布所选的不可变字段快照标识，旧版全量命令可省略。 */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public java.util.List<String> editIds;
    /** expectedRevision 指提交者看到的计划修订，sourceVersion 指回滚要复制的历史快照版本。 */
    public long expectedRevision, sourceVersion;
    /** 指定地址时按 gRPC 对端 IP 灰度。省略字段可保持旧命令指纹兼容。 */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public java.util.List<String> grayIps;
    /** 按项回滚时明确选择的配置键，缺省时保留旧命令的幂等指纹。 */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public java.util.List<String> rollbackKeys;
    /** 灰度覆盖百分比，首次发布和回滚要求全量覆盖。 */
    public int percentage = 100;
}
