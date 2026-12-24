package meepio.kaer.server.site;

import meepio.kaer.server.site.Replication;
import meepio.kaer.server.event.DistributionEventSync;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.mapper.SiteRoleMapper;
import meepio.kaer.storage.model.SiteRole;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import meepio.kaer.storage.*;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** 工作空间的站点写权限。发布、审批、编辑、复制重放和切换在同一数据库中协调。 */
@Service
public class SiteControl {
    private final SiteRoleMapper roles;
    private final ReleaseMapper releases;
    private final ObjectMapper json;
    private final DistributionEventSync events;
    private final String upstream, replicaScope, managedScope, permitPath;

    SiteControl(SiteRoleMapper roles, ReleaseMapper releases, ObjectMapper json,
            DistributionEventSync events,
            @Value("${kaer.replica.upstream:}") String upstream, @Value("${kaer.replica.scope:}") String replicaScope,
            @Value("${kaer.failover.scope:}") String managedScope, @Value("${kaer.failover.permit-file:}") String permitPath) {
        this.roles=roles; this.releases=releases; this.json=json; this.events=events; this.upstream=upstream;
        this.replicaScope=replicaScope; this.managedScope=managedScope; this.permitPath=permitPath;
    }

    private static void require(boolean ok,String message) {
        if (!ok) throw new ResponseStatusException(HttpStatus.CONFLICT,message);
    }

    private SiteRole initializeAndLock(String scope) {
        SiteRole row = new SiteRole();
        row.scope=scope;
        row.role=upstream.isEmpty() ? "PRIMARY" : "REPLICA";
        row.targetId=UUID.randomUUID().toString();
        try {
            roles.ensure(row);
        } catch (DuplicateKeyException conflict) {
            // 两个事务可能同时首次访问同一工作空间。使用胜出事务的角色和 targetId。
            SiteRole existing = roles.lock(scope);
            if (existing == null) throw conflict;
            return existing;
        }
        return roles.lock(scope);
    }

    SiteRole state(String scope) {
        SiteRole row=roles.get(scope);
        return row == null ? initializeAndLock(scope) : row;
    }

    /** 必须先锁角色再锁配置计划；锁持续到调用方事务提交。 */
    private SiteRole locked(String scope) {
        if (roles.get(scope)==null) return initializeAndLock(scope);
        return roles.lock(scope);
    }

    @Transactional(propagation=Propagation.MANDATORY)
    public void requireWriter(String scope) {
        require("PRIMARY".equals(locked(scope).role),"当前工作空间已封写或为只读副本");
    }

    @Transactional(propagation=Propagation.MANDATORY)
    public void requireReplay(String scope) {
        require(scope.equals(replicaScope) && "REPLICA".equals(locked(scope).role),"副本已停止重放");
    }

    Map<String,Long> heads(String scope) {
        Map<String,Long> result=new TreeMap<>();
        for (Map<String,Object> row:releases.listDataSets(scope))
            result.put((String)row.get("NAME"),((Number)row.get("REVISION")).longValue());
        return result;
    }

    /** 已确认的上游索引按数据库持久化，机房失联或进程重启后仍可核对观测时间。 */
    @Transactional
    public void observe(String scope,Replication.Index remote) throws IOException {
        SiteRole row=locked(scope);
        require("REPLICA".equals(row.role) && row.generation == remote.generation,
                "上游发布代次已改变，请从新主库重建副本");
        row.observedHeads=json.writeValueAsString(remote.heads);
        row.observedAt=System.currentTimeMillis();
        roles.observe(row);
    }

    public static class View {
        public String scope,role,targetId,reference;
        public boolean enabled;
        public long generation,observedAt,changedAt;
        public Map<String,Long> local,observed;
    }

    private View view(SiteRole row) throws IOException {
        View v=new View();
        v.scope=row.scope; v.role=row.role; v.targetId=row.targetId; v.generation=row.generation;
        v.enabled=row.scope.equals(managedScope); v.reference=row.reference; v.changedAt=row.changedAt;
        v.local=heads(row.scope); v.observedAt=row.observedAt;
        if (row.observedHeads!=null)
            v.observed=json.readValue(row.observedHeads,new TypeReference<Map<String,Long>>(){});
        return v;
    }

    @Transactional
    public View status(String scope) throws IOException { return view(state(scope)); }

    public static class Decision {
        public View reviewed;
        public String reference;
        public boolean acceptPossibleLoss;
    }

    /** 部署侧隔离凭据绑定唯一目标数据库和发布代次，只能由控制台以外的运维流程安装。 */
    public static class Permit {
        public String scope,targetId,reference;
        public long generation;
    }

    @Transactional(rollbackFor=Exception.class,isolation=Isolation.READ_COMMITTED)
    public View transition(String scope,String action,String actor,Decision decision) throws IOException {
        require(scope.equals(managedScope),"该工作空间未启用人工切换");
        SiteRole row=locked(scope);
        View current=view(row);
        View prior=decision.reviewed;
        require(prior!=null && scope.equals(prior.scope) && row.targetId.equals(prior.targetId)
                && row.role.equals(prior.role) && row.generation==prior.generation
                && current.local.equals(prior.local) && Objects.equals(current.observed,prior.observed),
                "角色或修订已变化，请刷新后重新核对");
        require(decision.reference!=null && !decision.reference.trim().isEmpty() && decision.reference.length()<=256,
                "请填写隔离工单或操作记录编号");
        if ("fence".equals(action)) {
            require("PRIMARY".equals(row.role),"仅主站可封写");
            row.role="FENCED";
        } else {
            require("promote".equals(action) && "REPLICA".equals(row.role) && scope.equals(replicaScope),
                    "仅当前工作空间的副本可接管");
            require(current.observed!=null && decision.acceptPossibleLoss,"请核对本地修订并确认接受遗漏上游发布的风险");
            require(!permitPath.isEmpty() && Files.isRegularFile(Paths.get(permitPath)),"运维尚未安装旧主隔离许可");
            Permit permit=json.readValue(Paths.get(permitPath).toFile(),Permit.class);
            require(scope.equals(permit.scope) && row.targetId.equals(permit.targetId)
                    && decision.reference.equals(permit.reference) && permit.generation==row.generation+1,
                    "隔离许可与目标库、代次或工单不匹配");
            row.generation=permit.generation;
            row.role="PRIMARY";
        }
        row.actor=actor; row.reference=decision.reference; row.changedAt=System.currentTimeMillis();
        roles.transition(row);
        // 站点角色或代次变化会改变发给客户端的目标 generation，通知本机所有在线连接重新计算。
        releases.appendChange(scope,"*",row.generation);
        events.publishAfterCommit(scope, "*", row.generation);
        Map<String,Object> event=new LinkedHashMap<>();
        event.put("before",current); event.put("after",row.role); event.put("generation",row.generation);
        event.put("reference",row.reference); event.put("actor",actor); event.put("at",row.changedAt);
        event.put("acceptPossibleLoss",decision.acceptPossibleLoss);
        roles.audit(UUID.randomUUID().toString(),scope,json.writeValueAsString(event));
        return view(row);
    }
}
