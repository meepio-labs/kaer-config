package meepio.kaer.server;

/** 企业流程系统的审批校验扩展。拒绝或外部状态未知时抛出异常阻止本地执行。 */
public interface ApprovalWorkflow {
    void verifyApproval(String scope, String draftId, String reviewer);
}
