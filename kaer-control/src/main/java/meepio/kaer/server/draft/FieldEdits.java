package meepio.kaer.server.draft;

import meepio.kaer.server.draft.ConfigField;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.site.SiteControl;
import meepio.kaer.server.support.RequestValidation;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.FieldEditRow;
import meepio.kaer.storage.model.ReleasePlan;

import com.fasterxml.jackson.databind.ObjectMapper;
import meepio.kaer.storage.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/** 在配置集计划锁内保存字段快照。发布时从最新已发布内容合并选中项，避免夹带其他编辑。 */
@Service
public class FieldEdits {
    private final SiteControl sites;
    private final ReleaseMapper mapper;
    private final ObjectMapper json;
    public FieldEdits(ReleaseMapper mapper,ObjectMapper json, SiteControl sites) {
        this.sites=sites; this.mapper=mapper; this.json=json; }

    public static class Edit {
        public String key, previousId;
        public ConfigField after;
        public long revision;
    }

    private Map<String,ConfigField> snapshot(String scope,String dataSetId,long version) throws Exception {
        Map<String,ConfigField> fields=new TreeMap<>();
        if (version>0) for (ConfigField f : ConfigField.decode(mapper.snapshot(scope,dataSetId,version))) fields.put(f.key,f);
        return fields;
    }

    private static void requireCurrent(boolean ok) {
        if (!ok) throw new ResponseStatusException(HttpStatus.CONFLICT,"配置或编辑快照已变化，请刷新后重新核对");
    }

    @Transactional(rollbackFor=Exception.class)
    public void save(String scope,String dataSetId,String owner,Edit edit) throws Exception {
        sites.requireWriter(scope);
        RequestValidation.name(dataSetId);
        RequestValidation.check(edit.key!=null && !edit.key.trim().isEmpty(),"配置键不能为空");
        if (edit.after!=null) {
            RequestValidation.check(edit.key.equals(edit.after.key),"配置键不匹配");
            ReleaseCommand test=new ReleaseCommand();
            test.fields=Collections.singletonList(edit.after);
            ConfigField.encode(test,json);
        }
        if (edit.revision==0) mapper.ensureDataSet(scope,dataSetId);
        ReleasePlan plan=mapper.lockPlan(scope,dataSetId);
        requireCurrent(plan!=null && plan.revision==edit.revision);
        FieldEditRow previous=null;
        for (FieldEditRow row:mapper.pendingEdits(scope,dataSetId,owner)) if (row.key.equals(edit.key)) previous=row;
        requireCurrent(Objects.equals(edit.previousId,previous==null ? null : previous.id));
        ConfigField published=snapshot(scope,dataSetId,plan.latest).get(edit.key);
        FieldEditRow next=new FieldEditRow();
        next.id=UUID.randomUUID().toString();
        next.key=edit.key;
        next.baseVersion=plan.latest;
        next.beforeJson=previous==null ? encode(published) : previous.afterJson;
        next.afterJson=encode(edit.after);
        if (previous!=null) mapper.closeEdit(scope,dataSetId,owner,previous.id);
        mapper.appendEdit(scope,dataSetId,owner,next,!Objects.equals(encode(published),next.afterJson));
    }

    private String encode(ConfigField field) throws Exception {
        return field==null ? null : json.writeValueAsString(field);
    }

    /** 命令保留完整内容以便跨机房重放，主库验证这份内容精确等于所选快照的合并结果。 */
    public void verify(String scope,String dataSetId,String owner,ReleasePlan plan,ReleaseCommand cmd) throws Exception {
        if (cmd.editIds==null) return;
        RequestValidation.check("publish".equals(cmd.action) && cmd.fields!=null && !cmd.editIds.isEmpty(),"请选择待发布的变更");
        Set<String> remaining=new HashSet<>(cmd.editIds);
        RequestValidation.check(remaining.size()==cmd.editIds.size(),"重复的编辑快照");
        Map<String,ConfigField> expected=snapshot(scope,dataSetId,plan.latest);
        Map<Long,Map<String,ConfigField>> bases=new HashMap<>();
        for (FieldEditRow row:mapper.pendingEdits(scope,dataSetId,owner)) {
            if (!remaining.remove(row.id)) continue;
            if (row.baseVersion!=plan.latest) {
                if (!bases.containsKey(row.baseVersion)) bases.put(row.baseVersion,snapshot(scope,dataSetId,row.baseVersion));
                requireCurrent(Objects.equals(encode(expected.get(row.key)),encode(bases.get(row.baseVersion).get(row.key))));
            }
            if (row.afterJson==null) expected.remove(row.key);
            else expected.put(row.key,json.readValue(row.afterJson,ConfigField.class));
        }
        requireCurrent(remaining.isEmpty());
        Map<String,ConfigField> supplied=new TreeMap<>();
        for (ConfigField field:cmd.fields) {
            RequestValidation.check(field!=null && field.key!=null,"invalid field");
            supplied.put(field.key,field);
        }
        requireCurrent(json.valueToTree(expected).equals(json.valueToTree(supplied)));
    }
}
