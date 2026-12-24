package meepio.kaer.server.site;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.event.DistributionEventSync;
import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.site.SiteControl;
import meepio.kaer.server.support.RequestValidation;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import meepio.kaer.storage.mapper.ReleaseMapper;
import java.util.concurrent.*;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import javax.annotation.PreDestroy;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.server.ResponseStatusException;

/** 主节点提供按集排序的已提交命令；副本轮询并在本地按相同次序执行。 */
@RestController
@RequestMapping("/internal/replication")
public class Replication {
    private final SiteControl sites;
    /** 解析复制专用凭证的授权范围。 */
    private final Access access;
    /** 重放时复用主机房的发布事务。 */
    private final ReleaseService releaseService;
    /** 读取计划头部和复制日志。 */
    private final ReleaseMapper releases;
    /** 从日志还原原始发布命令。 */
    private final ObjectMapper json;
    /** 记录复制落后量、重放事件、回执发送和确认数量。 */
    private final KaerMetrics metrics;
    /** 事务提交后广播分发事件，提前唤醒本机与其它分发节点上的订阅。 */
    private final DistributionEventSync events;
    /** 有连接与读取超时的上游 HTTP 客户端。 */
    private final RestTemplate http;
    /** 串行执行本机复制轮询。 */
    private final ScheduledExecutorService worker=Executors.newSingleThreadScheduledExecutor();
    /** 主节点留空，副本配置上游地址。 */
    @Value("${kaer.replica.upstream:}") String upstream;
    /** 预期复制的授权范围，必须与上游索引匹配。 */
    @Value("${kaer.replica.scope:}") String replicaScope;
    /** 从上游取日志时附带的复制凭证。 */
    @Value("${kaer.replica.token:}") String peerToken;
    /** 指定灾备数据库在当前工作空间的持久 UUID，由 C 的机房切换页提供。 */
    @Value("${kaer.replica.required-id:}") String requiredReplicaId;
    /** 配置跨机房请求超时并接入本地重放组件。 */
    public Replication(Access access,ReleaseService releaseService, ReleaseMapper releases, ObjectMapper json,
                       SiteControl sites, KaerMetrics metrics, DistributionEventSync events) {
        this.sites=sites;
        this.releases = releases;
        this.access=access; this.releaseService=releaseService; this.json=json;
        this.metrics=metrics;
        this.events=events;
        SimpleClientHttpRequestFactory factory=new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(2500); factory.setReadTimeout(5000);
        http=new RestTemplate(factory);
    }
    /** 仅主节点向通过认证的复制端提供指定范围的数据。 */
    private String peer(String auth) {
        String scope=access.peer(auth);
        if (scope==null || "REPLICA".equals(sites.state(scope).role)) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
        return scope;
    }
    /** 上游某范围中各集的最新修订，供副本判断落后位置。 */
    public static class Index {
        /** 上游凭证所对应的范围。 */
        public String scope;
        public long generation;
        public String requiredReplicaId;
        public Map<String,Long> pending = new TreeMap<>();
        /** 配置集名称到已提交计划修订的映射。 */
        public Map<String,Long> heads=new TreeMap<>();
    }
    /** 返回凭证所属范围及其各配置集修订。 */
    @GetMapping public Index index(@RequestHeader("Authorization") String auth) {
        Index index=new Index(); index.scope=peer(auth); index.generation=sites.state(index.scope).generation; index.heads=sites.heads(index.scope);
        index.requiredReplicaId=requiredReplicaId;
        if (!requiredReplicaId.isEmpty()) {
            for (Map<String,Object> row : releases.pending(index.scope))
                index.pending.put((String)row.get("NAME"), ((Number)row.get("REVISION")).longValue());
        }
        return index;
    }
    /** 按修订升序返回 after 之后的一批命令。 */
    @GetMapping("/{dataSetId}") public List<String> events(@RequestHeader("Authorization") String auth,
            @PathVariable String dataSetId,@RequestParam long after) { return releases.events(peer(auth),dataSetId,after); }

    public static class Receipt {
        // 跨机房回执的协议字段固定为 set，站点滚动升级时仍使用同一份格式。
        @com.fasterxml.jackson.annotation.JsonProperty("set")
        public String dataSetId;
        public String replica, proof;
        public long generation, revision;
    }

    /** 在主站角色锁内核验回执。过期代次、其他备库以及不同内容均不能推进对外可见计划。 */
    @PostMapping("/receipt")
    @org.springframework.transaction.annotation.Transactional
    public void receipt(@RequestHeader("Authorization") String auth,@RequestBody Receipt receipt) {
        String scope=peer(auth);
        sites.requireWriter(scope);
        if (requiredReplicaId.isEmpty() || !requiredReplicaId.equals(receipt.replica)
                || sites.state(scope).generation != receipt.generation)
            throw new ResponseStatusException(HttpStatus.CONFLICT,"灾备库或发布代次不匹配");
        if (!Objects.equals(releases.proof(scope,receipt.dataSetId,receipt.revision),receipt.proof) || receipt.proof==null)
            throw new ResponseStatusException(HttpStatus.CONFLICT,"灾备修订摘要不匹配");
        releases.confirm(scope,receipt.dataSetId,receipt.revision,receipt.proof,receipt.replica);
        // 待确认交付转为可见后目标版本会变化，追加游标通知本机所有订阅连接。
        releases.appendChange(scope,receipt.dataSetId,receipt.revision);
        events.publishAfterCommit(scope, receipt.dataSetId, receipt.revision);
        metrics.replicationReceiptConfirmed();
    }

    /** 仅副本启动轮询，单轮异常后下轮继续尝试同步。 */
    @EventListener(ApplicationReadyEvent.class) public void start() {
        if (upstream.isEmpty()) return;
        if (replicaScope.isEmpty() || peerToken.isEmpty()) throw new IllegalArgumentException("replication scope/token required");
        worker.scheduleWithFixedDelay(()->{
            try { sync(); } catch (Exception e) { LoggerFactory.getLogger(Replication.class).warn("Replication paused: {}",e.getClass().getSimpleName()); }
        },0,1,TimeUnit.SECONDS);
    }
    /** 携带复制凭证向上游发起查询并解码响应。 */
    private <T> T get(String suffix,Class<T> type) {
        HttpHeaders headers=new HttpHeaders(); headers.setBearerAuth(peerToken);
        return http.exchange(upstream+"/internal/replication"+suffix,HttpMethod.GET,new HttpEntity<Void>(headers),type).getBody();
    }
    /** 按集追赶上游修订。命令的预期修订必须等于本地进度，否则停止本轮，防止跳过中间操作。 */
    void sync() throws Exception {
        if (!"REPLICA".equals(sites.state(replicaScope).role)) {
            // 已封写或提升为主站后不再追赶复制，健康检查不应继续把本节点当作复制中的副本。
            metrics.replicationStopped();
            return;
        }
        // 副本进入或恢复复制跟随状态；仅状态切换时记录宽限起点，避免每轮刷新。
        metrics.replicationStarted();
        long started=System.nanoTime();
        try {
            Index remote=get("",Index.class);
            if (!replicaScope.equals(remote.scope)) throw new IllegalStateException("upstream scope mismatch");
            sites.observe(replicaScope,remote);
            Map<String,Long> local=sites.heads(replicaScope);
            // 记录本轮开始追赶前观测到的最大修订落后量；同步完成后该值自然收敛到零。
            long lag=0;
            for (Map.Entry<String,Long> head:remote.heads.entrySet()) {
                lag=Math.max(lag,head.getValue()-local.getOrDefault(head.getKey(),0L));
            }
            for (Map.Entry<String,Long> head:remote.heads.entrySet()) {
                String dataSetId=head.getKey(); RequestValidation.name(dataSetId);
                // 本地最后成功提交的修订，逐条执行成功后才向前移动。
                long current=local.getOrDefault(dataSetId,0L);
                if (current>=head.getValue()) continue;
                for (String event:get("/"+dataSetId+"?after="+current,String[].class)) {
                    com.fasterxml.jackson.databind.JsonNode payload=json.readTree(event);
                    ReleaseCommand cmd=json.treeToValue(payload,ReleaseCommand.class);
                    if (cmd.expectedRevision!=current) throw new IllegalStateException("revision gap");
                    String operator=payload.hasNonNull("operator") ? payload.get("operator").asText() : null;
                    releaseService.replay(replicaScope,dataSetId,cmd,operator);
                    metrics.replicationEventReplayed();
                    current++;
                }
            }
            String replicaId=sites.state(replicaScope).targetId;
            if (replicaId.equals(remote.requiredReplicaId)) {
                HttpHeaders headers=new HttpHeaders();
                headers.setBearerAuth(peerToken);
                for (Map.Entry<String,Long> entry : remote.pending.entrySet()) {
                    Receipt receipt=new Receipt();
                    receipt.dataSetId=entry.getKey(); receipt.revision=entry.getValue(); receipt.generation=remote.generation;
                    receipt.replica=replicaId;
                    // replay 的事务已提交。即使上一轮 HTTP 回包丢失，也从本地持久记录再次生成回执。
                    receipt.proof=releases.proof(replicaScope,receipt.dataSetId,receipt.revision);
                    if (receipt.proof==null) continue;
                    try {
                        http.postForLocation(upstream+"/internal/replication/receipt",new HttpEntity<>(receipt,headers));
                        metrics.replicationReceiptSent();
                    } catch (RuntimeException e) {
                        metrics.replicationReceiptFailed();
                        throw e;
                    }
                }
            }
            metrics.replicationSyncSucceeded(lag,remote.pending.size(),System.nanoTime()-started);
        } catch (Exception e) {
            metrics.replicationSyncFailed(System.nanoTime()-started);
            throw e;
        }
    }
    /** 停止复制调度器。 */
    @PreDestroy public void stop() {
        metrics.replicationStopped();
        worker.shutdownNow();
    }
}
