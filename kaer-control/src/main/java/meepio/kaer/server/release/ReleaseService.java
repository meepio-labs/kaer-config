package meepio.kaer.server.release;

import meepio.kaer.server.draft.ConfigField;
import meepio.kaer.server.draft.FieldEdits;
import meepio.kaer.server.event.DistributionEventSync;
import meepio.kaer.server.instance.ReportRetention;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.site.SiteControl;
import meepio.kaer.server.support.RequestValidation;
import meepio.kaer.storage.mapper.InstanceMapper;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.ReleasePlan;
import meepio.kaer.storage.model.SnapshotRow;

import com.google.common.net.InetAddresses;
import com.fasterxml.jackson.databind.ObjectMapper;
import meepio.kaer.protocol.Rpc;
import static meepio.kaer.server.support.RequestValidation.check;
import java.nio.charset.StandardCharsets;
import java.util.*;
import meepio.kaer.storage.*;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** 发布状态机入口。控制台直发、审批执行和副本重放均经过同一事务，保证快照、计划、发布记录与复制事件一致提交。 */
@Service
public class ReleaseService {
    private final SiteControl sites;
    @org.springframework.beans.factory.annotation.Value("${kaer.release.local-only:false}")
    private boolean localOnly;

    /** 指纹绑定每次命令、发布时间线及 C 实际写出的快照。相同修订号不能跨分支确认。 */
    private String freeze(String scope, String dataSetId, ReleasePlan plan, String state, String prior, String command) throws Exception {
        List<Object> material = new ArrayList<>(Arrays.asList(scope, dataSetId, prior, command, plan));
        for (long version : new long[]{plan.stable, plan.candidate}) {
            if (version == 0) continue;
            SnapshotRow snapshot = snapshots.snapshot(scope, dataSetId, version);
            material.add(Rpc.digest(snapshot.content));
            material.add(snapshot.formats);
        }
        if (plan.candidate > 0 && plan.percentage == 0)
            material.add(releases.grayIps(scope,dataSetId,plan.candidate));
        String proof = Rpc.digest(json.writeValueAsBytes(material));
        releases.saveDelivery(scope,dataSetId,plan,state,proof);
        if (plan.candidate > 0 && plan.percentage == 0) releases.freezeIps(scope,dataSetId,plan);
        return proof;
    }

    /** 持久化配置集计划、不可变快照和命令记录。 */
    private final ReleaseMapper releases;
    /** 回滚时读取要复用的历史快照及字段格式。 */
    private final SnapshotService snapshots;
    /** 编码命令以生成幂等指纹和可供副本重放的载荷。 */
    private final ObjectMapper json;
    private final FieldEdits edits;
    private final InstanceMapper instances;
    private final ReportRetention retention;
    /** 事务提交后广播跨节点分发事件，提前唤醒其它分发节点上的订阅。 */
    private final DistributionEventSync events;
    /** 使用事务内共享的数据访问组件和命令编解码器。 */
    public ReleaseService(ReleaseMapper releases, SnapshotService snapshots, ObjectMapper json,
                          InstanceMapper instances, ReportRetention retention, FieldEdits edits,
                          SiteControl sites, DistributionEventSync events) {
        this.sites=sites;
        this.edits = edits;
        this.instances = instances;
        this.retention = retention;
        this.releases = releases;
        this.snapshots = snapshots;
        this.json = json;
        this.events = events;
    }

    /** 把过期计划、重复使用请求号等状态冲突映射为 HTTP 409。 */
    private static void conflict(String message) {
        throw new ResponseStatusException(HttpStatus.CONFLICT, message);
    }

    /** 校验撤销命令只能携带目标配置集和原因，不能夹带发布正文、灰度范围或历史来源。 */
    public static void validateRevokeCommand(ReleaseCommand cmd) {
        check(cmd.percentage == 100, "revoke targets all instances");
        check(cmd.grayIps == null || cmd.grayIps.isEmpty(), "revoke does not accept gray IPs");
        check(cmd.rollbackKeys == null || cmd.rollbackKeys.isEmpty(), "revoke does not accept rollback keys");
        check(cmd.fields == null || cmd.fields.isEmpty(), "revoke does not accept configuration fields");
        check(cmd.editIds == null || cmd.editIds.isEmpty(), "revoke does not accept field edits");
        check(cmd.content == null || cmd.content.isEmpty(), "revoke does not accept content");
        check(cmd.sourceVersion == 0, "revoke does not accept source version");
    }

    /** 在 scope 与配置集维度串行执行一条命令。expectedRevision 校验计划基础，requestId 与指纹识别重试；成功返回原始或新建的发布记录。 */
    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> change(String scope, String dataSetId, ReleaseCommand cmd) throws Exception {
        return change(scope,dataSetId,cmd,null,null);
    }

    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> change(String scope,String dataSetId,ReleaseCommand cmd,String owner) throws Exception {
        return change(scope,dataSetId,cmd,owner,null);
    }

    /**
     * 执行管理端发布命令。owner 用于字段编辑归属校验，operator 是写入发布记录的审计展示名。
     * 两者分开传递，避免把可变的展示名当成权限身份。
     */
    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> change(String scope,String dataSetId,ReleaseCommand cmd,String owner,String operator) throws Exception {
        sites.requireWriter(scope);
        return apply(scope,dataSetId,cmd,true,owner,operator);
    }

    /** 重放主机房已接纳的命令，使用原灰度目标，避免依赖副本机房的会话。 */
    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> replay(String scope, String dataSetId, ReleaseCommand cmd) throws Exception {
        return replay(scope,dataSetId,cmd,null);
    }

    /** 重放并保留主机房事件中的操作者展示名，保证跨机房审计一致。 */
    @Transactional(rollbackFor = Exception.class)
    public Map<String,Object> replay(String scope, String dataSetId, ReleaseCommand cmd, String operator) throws Exception {
        sites.requireReplay(scope);
        return apply(scope,dataSetId,cmd,false,null,operator);
    }

    public Set<String> requireOnlineIps(String scope, String dataSetId, List<String> addresses) {
        if (addresses == null) return Collections.emptySet();
        Set<String> online = new HashSet<>();
        for (String ip : instances.onlineIps(scope,dataSetId,retention.activeSeconds()))
            if (InetAddresses.isInetAddress(ip)) online.add(InetAddresses.forString(ip).getHostAddress());
        for (String ip : addresses) {
            check(ip != null && InetAddresses.isInetAddress(ip),"invalid gray IP address");
            if (!online.contains(InetAddresses.forString(ip).getHostAddress()))
                conflict("所选 IP 已离线，请刷新在线 IP 列表");
        }
        return online;
    }

    /** 在当前快照上只还原勾选的键。历史中缺少该键表示删除，空字符串则是有效值。 */
    private SnapshotRow restoreKeys(String scope,String dataSetId,ReleasePlan plan,ReleaseCommand cmd) throws Exception {
        check(cmd.sourceVersion > 0 && cmd.sourceVersion < plan.latest,"请选择早于当前版本的快照");
        check(cmd.rollbackKeys != null && !cmd.rollbackKeys.isEmpty(),"请勾选要回滚的配置项");
        Map<String,ConfigField> current = new TreeMap<>(), historical = new HashMap<>();
        for (ConfigField field : ConfigField.decode(snapshots.snapshot(scope,dataSetId,plan.latest))) current.put(field.key,field);
        for (ConfigField field : ConfigField.decode(snapshots.snapshot(scope,dataSetId,cmd.sourceVersion))) historical.put(field.key,field);
        Set<String> seen = new HashSet<>();
        for (String key : cmd.rollbackKeys) {
            check(key != null && seen.add(key),"配置键无效或重复");
            ConfigField before = current.get(key), after = historical.get(key);
            check(before != after && (before == null || after == null || before.format != after.format
                    || !before.value.equals(after.value)),"配置项没有可回滚的差异：" + key);
            if (after == null) current.remove(key);
            else current.put(key,after);
        }
        ReleaseCommand merged = new ReleaseCommand();
        merged.fields = new ArrayList<>(current.values());
        return ConfigField.encode(merged,json);
    }

    /** 规范化审计展示名，超长截断，空值保持空字符串以兼容旧事件。 */
    private static String auditOperator(String operator) {
        if (operator == null) return "";
        String trimmed = operator.trim();
        return trimmed.length() > 64 ? trimmed.substring(0, 64) : trimmed;
    }

    private Map<String,Object> apply(String scope,String dataSetId,ReleaseCommand cmd,boolean checkOnline,String owner,String operator) throws Exception {
        RequestValidation.name(dataSetId);
        RequestValidation.name(cmd.requestId);
        check(cmd.reason != null && !cmd.reason.trim().isEmpty() && cmd.reason.length() <= 512, "reason required");
        check(cmd.action != null, "unknown action");
        boolean revoke = "revoke".equals(cmd.action);
        if (revoke) {
            validateRevokeCommand(cmd);
        } else {
            check(cmd.percentage >= 1 && cmd.percentage <= 100, "invalid rollout");
        }
        // 摘要覆盖序列化后的整条命令，同一个请求号携带不同内容时必须拒绝。
        String fingerprint = Rpc.digest(json.writeValueAsBytes(cmd));
        if (cmd.expectedRevision == 0) {
            releases.ensureDataSet(scope, dataSetId);
        }
        // 锁定该配置集的计划行，再查历史请求与修订，防止并发写者各自推进同一修订。
        ReleasePlan plan = releases.lockPlan(scope, dataSetId);
        if (plan == null) conflict("configuration set missing");
        // 幂等判断放在校验 expectedRevision 之前，已提交请求重试时仍能取回第一次的结果。
        Map<String,Object> previous = releases.publication(scope, dataSetId, cmd.requestId);
        if (previous != null) {
            if (!fingerprint.equals(previous.get("FINGERPRINT"))) conflict("request id reused");
            return previous;
        }
        if (plan.revision != cmd.expectedRevision) conflict("stale plan revision " + plan.revision);
        String prior = releases.proof(scope,dataSetId,plan.revision);
        // 升级前已经可见的计划在第一条新命令前固定下来，等待 C 时仍可读取。
        if (prior == null && plan.revision > 0)
            prior = freeze(scope,dataSetId,plan,"LEGACY",null,null);
        if (checkOnline && cmd.editIds!=null) {
            edits.verify(scope,dataSetId,owner,plan,cmd);
            for (String id:cmd.editIds) releases.closeEdit(scope,dataSetId,owner,id);
        }
        Set<String> addresses = new TreeSet<>();
        boolean promoteByIp = false;
        if (cmd.grayIps != null && !revoke) {
            check(("publish".equals(cmd.action) || "expand".equals(cmd.action)) && cmd.percentage == 100,
                    "choose either IP or percentage gray release");
            check(!cmd.grayIps.isEmpty() && cmd.grayIps.size() <= 256,"provide 1 to 256 gray IP addresses");
            for (String literal : cmd.grayIps) {
                check(literal != null && com.google.common.net.InetAddresses.isInetAddress(literal),"invalid gray IP address");
                addresses.add(com.google.common.net.InetAddresses.forString(literal).getHostAddress());
            }
            if (checkOnline) {
                Set<String> online = requireOnlineIps(scope,dataSetId,cmd.grayIps);
                Set<String> covered = new HashSet<>(addresses);
                if ("expand".equals(cmd.action)) {
                    check(plan.percentage == 0,"current gray release uses percentage");
                    covered.addAll(releases.grayIps(scope,dataSetId,plan.candidate));
                }
                // 只在执行命令时判断覆盖范围，普通心跳或实例下线不会主动推进发布。
                promoteByIp = !online.isEmpty() && covered.containsAll(online);
                if (promoteByIp) addresses.clear();
            }
        }
        switch (cmd.action) {
            case "rollbackKeys":
                if (plan.revoked) conflict("configuration set is revoked; publish or roll back first");
                SnapshotRow restored = restoreKeys(scope,dataSetId,plan,cmd);
                // 灰度期间只替换候选快照，沿用暂停状态、分桶比例和 IP 名单。
                if (plan.candidate != 0 && plan.percentage == 0)
                    addresses.addAll(releases.grayIps(scope,dataSetId,plan.candidate));
                plan.latest++;
                releases.insertSnapshot(scope,dataSetId,plan.latest,Rpc.digest(restored.content),restored.content,restored.formats);
                plan.candidate = plan.latest;
                break;
            case "publish":
            case "rollback":
                // 发布使用新内容；回滚复制指定历史内容到新版本，因此内容版本号仍向前推进。
                SnapshotRow snapshot;
                if ("publish".equals(cmd.action)) {
                    if (plan.candidate != 0) conflict("finish or roll back the active rollout");
                    snapshot = ConfigField.encode(cmd, json);
                } else {
                    snapshot = snapshots.snapshot(scope, dataSetId, cmd.sourceVersion);
                    check(cmd.percentage == 100,"rollback targets all instances");
                }
                plan.percentage = addresses.isEmpty() ? cmd.percentage : 0;
                check(plan.stable != 0 || plan.percentage == 100, "first release must be stable");
                plan.latest++;
                releases.insertSnapshot(scope,dataSetId,plan.latest,Rpc.digest(snapshot.content),snapshot.content,snapshot.formats);
                plan.candidate = plan.latest;
                plan.paused = false;
                plan.revoked = false;
                break;
            // 扩量只调整灰度覆盖范围，会产生新计划修订，但复用已有候选快照。
            case "expand":
                if (plan.candidate == 0 || plan.paused) conflict("no active gray release");
                if (!addresses.isEmpty()) {
                    check(plan.percentage == 0,"current gray release uses percentage");
                    addresses.removeAll(releases.grayIps(scope,dataSetId,plan.candidate));
                    check(!addresses.isEmpty(),"no new gray IP addresses");
                } else {
                    check(plan.percentage != 0 || cmd.percentage == 100,"IP gray release requires additional IPs or full release");
                    if (cmd.percentage <= plan.percentage) conflict("cannot expand");
                    plan.percentage = cmd.percentage;
                }
                break;
            case "pause":
            case "resume":
                if (plan.candidate == 0 || plan.paused == cmd.action.equals("pause")) conflict("invalid plan state");
                plan.paused = cmd.action.equals("pause");
                break;
            // 撤销是配置集级操作：不生成快照、不推进 latest，清空稳定与灰度版本并写入墓碑。
            case "revoke":
                if (plan.revoked) conflict("configuration set already revoked");
                plan.stable = 0;
                plan.candidate = 0;
                plan.percentage = 100;
                plan.paused = false;
                plan.revoked = true;
                break;
            default: throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"unknown action");
        }
        // 全量覆盖后候选晋升为稳定版本，下一次灰度从这个稳定版本开始。
        if (plan.percentage == 100 && plan.candidate != 0) { plan.stable = plan.candidate; plan.candidate = 0; }
        for (String ip : addresses) releases.addGrayIp(scope,dataSetId,plan.candidate,ip);
        // 暂停与恢复只控制后续扩量，不改变 TargetPlan.target() 为实例计算出的有效版本。
        // 仍推进 revision 和审计事件，但不追加 target_change，避免无内容变化的计划调整唤醒全部分发节点。
        boolean changesTarget = !"pause".equals(cmd.action) && !"resume".equals(cmd.action);
        plan.revision++;
        releases.updatePlan(scope, dataSetId, plan);
        // 撤销记录使用版本 0 表达“当前无内容版本”，避免把最后一次发布版本误认为撤销产物。
        long publicationVersion = "revoke".equals(cmd.action) ? 0 : plan.latest;
        releases.recordPublication(scope, dataSetId, cmd.requestId, fingerprint, plan.revision, publicationVersion, cmd.action, cmd.reason, auditOperator(operator));
        // 与计划更新在同一事务追加分发游标，各服务端节点据此增量通知在线订阅。
        if (changesTarget) {
            releases.appendChange(scope, dataSetId, plan.revision);
            // 提交后提前唤醒本机与其它分发节点；事件丢失或重复由数据库轮询兜底。
            events.publishAfterCommit(scope, dataSetId, plan.revision);
        }
        // 副本读取此命令重新执行状态机；事件与主机房计划更新共享事务。
        // 全覆盖已晋升为全量发布。副本直接重放全量命令，不依赖当地在线实例。
        // 原请求保持不变，使主节点的幂等指纹仍然覆盖管理员提交的 IP 列表。
        com.fasterxml.jackson.databind.node.ObjectNode event = json.valueToTree(cmd);
        if (promoteByIp) event.remove("grayIps");
        // 操作者随复制事件传递，旧版本事件没有该字段时保持为空。
        if (!auditOperator(operator).isEmpty()) event.put("operator", auditOperator(operator));
        String payload = json.writeValueAsString(event);
        releases.appendEvent(scope, dataSetId, plan.revision, payload);
        // 重读规范化事件，使自动全量晋升和 C 重放具有相同命令表示。
        String commandHash = Rpc.digest(json.writeValueAsBytes(json.treeToValue(event,ReleaseCommand.class)));
        String state = checkOnline ? (localOnly ? "LOCAL" : "PENDING") : "REPLICATED";
        freeze(scope,dataSetId,plan,state,prior,commandHash);
        return releases.publication(scope, dataSetId, cmd.requestId);
    }

}
