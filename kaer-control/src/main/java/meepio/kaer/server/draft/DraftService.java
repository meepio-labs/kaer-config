package meepio.kaer.server.draft;

import meepio.kaer.server.ApprovalWorkflow;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.site.SiteControl;
import meepio.kaer.server.support.RequestValidation;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.ReleasePlan;

import com.fasterxml.jackson.databind.ObjectMapper;
import meepio.kaer.storage.mapper.DraftMapper;
import meepio.kaer.storage.model.DraftRow;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/** 草稿服务，负责保存待审核命令以及在同一事务内完成独立审核和发布。 */
@Service
public class DraftService {
    private final SiteControl sites;
    /** 草稿存储与审批行锁入口。 */
    private final FieldEdits edits;
    private final meepio.kaer.storage.mapper.ReleaseMapper releases;
    private final DraftMapper drafts;
    /** 执行草稿中保存的原始命令。 */
    private final ReleaseService releaseService;
    /** 将命令存为 JSON，在审批时还原。 */
    private final ObjectMapper json;

    private final org.springframework.beans.factory.ObjectProvider<ApprovalWorkflow> workflows;

    /** 接入事务内使用的草稿、发布和编解码组件。 */
    public DraftService(DraftMapper drafts, ReleaseService releaseService, ObjectMapper json, org.springframework.beans.factory.ObjectProvider<ApprovalWorkflow> workflows, FieldEdits edits, meepio.kaer.storage.mapper.ReleaseMapper releases, SiteControl sites) {
        this.sites=sites;
        this.edits=edits; this.releases=releases;
        this.workflows = workflows;
        this.drafts = drafts;
        this.releaseService = releaseService;
        this.json = json;
    }

    /** 预检发布字段，以新草稿 ID 作为命令幂等键，返回已保存草稿的标识。 */
    @Transactional(rollbackFor=Exception.class)
    public Map<String,String> create(String scope, String dataSetId, String owner, ReleaseCommand command) throws Exception {
        sites.requireWriter(scope);
        RequestValidation.name(dataSetId);
        if ("publish".equals(command.action)) ConfigField.encode(command, json);
        // 撤销命令在进入审批前就拒绝夹带发布正文或灰度参数，避免到批准执行时才发现非法草稿。
        if ("revoke".equals(command.action)) ReleaseService.validateRevokeCommand(command);
        releaseService.requireOnlineIps(scope,dataSetId,command.grayIps);
        if (command.editIds!=null) {
            meepio.kaer.storage.model.ReleasePlan plan=releases.lockPlan(scope,dataSetId);
            if (plan==null || plan.revision!=command.expectedRevision)
                throw new ResponseStatusException(HttpStatus.CONFLICT,"请刷新配置列表");
            edits.verify(scope,dataSetId,owner,plan,command);
        }
        String id = UUID.randomUUID().toString();
        command.requestId = id;
        drafts.insert(id, scope, dataSetId, owner, json.writeValueAsString(command));
        return Collections.singletonMap("id", id);
    }

    /** 按范围返回草稿及其命令供审核人核对。 */
    public List<Map<String,Object>> list(String scope, String actor) {
        List<Map<String,Object>> result = new ArrayList<>();
        for (DraftRow draft : drafts.list(scope)) {
            Map<String,Object> row = new LinkedHashMap<>();
            row.put("id", draft.id);
            row.put("submittedByMe", actor.equals(draft.owner));
            row.put("dataSetId", draft.dataSetId);
            row.put("state", draft.state);
            row.put("command", draft.command);
            result.add(row);
        }
        return result;
    }

    /** 锁定草稿，拒绝同一凭证自审，发布成功后更新草稿状态；中途异常一同回滚。 */
    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> approve(String scope, String id, String reviewer) throws Exception {
        return approve(scope,id,reviewer,null);
    }

    /** 审批并执行草稿，operator 是批准人的审计展示名，写入最终发布记录。 */
    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> approve(String scope, String id, String reviewer, String operator) throws Exception {
        sites.requireWriter(scope);
        DraftRow draft = drafts.lock(scope, id);
        if (draft == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        if (reviewer.equals(draft.owner)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "该审批单由当前身份提交，请由同一工作空间的另一位管理员批准");
        }
        for (ApprovalWorkflow workflow : workflows) workflow.verifyApproval(scope,id,reviewer);
        Map<String,Object> result = releaseService.change(scope, draft.dataSetId, json.readValue(draft.command, ReleaseCommand.class),draft.owner,operator);
        drafts.release(scope, id, reviewer);
        return result;
    }
}
