package meepio.kaer.server.api;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.event.DistributionEventSync;
import meepio.kaer.server.instance.PresenceService;
import meepio.kaer.server.instance.ReportRetention;
import meepio.kaer.server.site.SiteControl;
import meepio.kaer.server.support.RequestValidation;

import meepio.kaer.storage.mapper.PresenceMapper;
import meepio.kaer.storage.mapper.InstanceMapper;
import meepio.kaer.storage.mapper.NotifyRetryMapper;
import meepio.kaer.storage.model.NotifyRetryRow;
import java.util.*;
import org.springframework.web.bind.annotation.*;

/**
 * 提供控制台按配置集查询实例在线状态、上报会话、上下线日志以及删除离线实例的管理接口。
 *
 * <p>在线超时扫描和过期数据清理由分发面的 {@code PresenceMaintenance} 执行，
 * 控制面只负责读取共享数据库并受理管理员删除请求，从而在控制面重启或不可用时
 * 分发面仍能持续把超时实例更新为离线。</p>
 */
@RestController
@RequestMapping("/api/data-sets/{dataSetId}/subscription-instances")
public class ApplicationInstances {
    /** 查询实例启动会话明细的数据访问接口。 */
    private final InstanceMapper sessions;
    /** 解析管理员凭证并选择当前工作空间。 */
    private final Access access;
    /** 查询与更新实例 IP 在线状态及上下线日志的数据访问接口。 */
    private final PresenceMapper ips;
    /** 处理离线实例逻辑删除并写入删除日志。 */
    private final PresenceService presence;
    /** 提供实例在线判定窗口的共享保留期配置。 */
    private final ReportRetention retention;
    /** 手动重推请求的持久化入口，供分发节点轮询消费。 */
    private final NotifyRetryMapper notifyRetries;
    /** 写操作站点角色校验。 */
    private final SiteControl sites;
    /** 发布/重推事务提交后的跨节点事件广播。 */
    private final DistributionEventSync events;

    public ApplicationInstances(Access access,PresenceMapper ips,PresenceService presence,ReportRetention retention,
                                InstanceMapper sessions,NotifyRetryMapper notifyRetries,SiteControl sites,
                                DistributionEventSync events) {
        this.sessions=sessions; this.access=access; this.ips=ips; this.presence=presence; this.retention=retention;
        this.notifyRetries=notifyRetries; this.sites=sites; this.events=events;
    }

    /** 删除当前已经离线的实例记录；在线实例会返回冲突，避免误删仍在服务的客户端。 */
    @PostMapping("/delete")
    @ResponseStatus(org.springframework.http.HttpStatus.NO_CONTENT)
    public void delete(@PathVariable("dataSetId") String dataSetId, @RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestBody Map<String,String> command) {
        RequestValidation.name(dataSetId);
        String scope = access.adminScope(auth, workspace);
        String ip = command.get("ip");
        RequestValidation.check(ip != null && !ip.trim().isEmpty() && ip.length() <= 64, "invalid IP");
        if (!presence.deleteOffline(scope, dataSetId, ip)) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT, "只能删除当前离线的实例，请刷新列表");
        }
    }

    /**
     * 为指定 IP 下在线且通知失败的会话写入重推请求，事务提交后唤醒分发节点消费。
     *
     * <p>请求按在线启动会话展开并各自生成唯一重推令牌；分发节点只有匹配到本机 Watch 连接时才认领，
     * 离线或没有匹配连接的请求在有效期内未被消费会自动过期。</p>
     */
    @PostMapping("/notify-retry")
    @org.springframework.transaction.annotation.Transactional
    public Map<String,Object> notifyRetry(@PathVariable("dataSetId") String dataSetId,
            @RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestBody Map<String,String> command) {
        RequestValidation.name(dataSetId);
        String scope = access.adminScope(auth, workspace);
        sites.requireWriter(scope);
        String ip = command.get("ip");
        RequestValidation.check(ip != null && !ip.trim().isEmpty() && ip.length() <= 64, "invalid IP");
        ip = ip.trim();
        String instance = optionalName(command.get("instance"), 128, "invalid instance");
        String boot = optionalName(command.get("boot"), 128, "invalid boot");
        List<Map<String,Object>> failures = sessions.activeNotifyFailures(scope, dataSetId, ip,
                retention.activeSeconds(), instance, boot);
        if (failures.isEmpty()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT, "没有通知失败且在线可重推的实例，请刷新列表");
        }
        long now = System.currentTimeMillis();
        String actor = truncate(access.operator(auth, scope), 64);
        List<String> requestIds = new ArrayList<>();
        for (Map<String,Object> row : failures) {
            String reportedIp = row.get("CLIENT_IP") == null ? ip : String.valueOf(row.get("CLIENT_IP"));
            NotifyRetryRow retry = new NotifyRetryRow();
            retry.id = UUID.randomUUID().toString();
            retry.scope = scope;
            retry.dataSetId = dataSetId;
            retry.instance = String.valueOf(row.get("INSTANCE"));
            retry.boot = String.valueOf(row.get("BOOT"));
            retry.clientIp = reportedIp;
            retry.token = UUID.randomUUID().toString();
            retry.status = "PENDING";
            retry.requestedBy = actor;
            retry.requestedAt = now;
            retry.deliveredBy = "";
            retry.deliveredAt = 0L;
            notifyRetries.insert(retry);
            requestIds.add(retry.id);
        }
        // 分发节点每秒扫描待消费请求；事件同步开启时额外提前唤醒对端节点，关闭时仍由轮询收敛。
        events.publishAfterCommit(scope, dataSetId, 0L);
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("requested", requestIds.size());
        result.put("requestIds", requestIds);
        return result;
    }

    /** 可选过滤条件：空白视为未指定，超长直接拒绝。 */
    private static String optionalName(String value, int maxLength, String message) {
        if (value == null) return null;
        String trimmed = value.trim();
        if (trimmed.isEmpty()) return null;
        RequestValidation.check(trimmed.length() <= maxLength, message);
        return trimmed;
    }

    private static String truncate(String value, int maxLength) {
        if (value == null) return "";
        return value.length() <= maxLength ? value : value.substring(0, maxLength);
    }

    /** 以最后一条日志的 ID 向前翻页，新上报不会打乱已经打开的列表。 */
    @GetMapping("/events")
    public Map<String,Object> events(@PathVariable("dataSetId") String dataSetId, @RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestParam String ip, @RequestParam(required=false) Long before) {
        RequestValidation.name(dataSetId);
        String scope = access.adminScope(auth, workspace);
        RequestValidation.check(!ip.trim().isEmpty() && ip.length() <= 64, "invalid IP");
        RequestValidation.check(before == null || before > 0, "invalid cursor");
        int pageSize = 20;
        List<Map<String,Object>> events = ips.connectionEvents(scope, dataSetId, ip, before, pageSize + 1);
        boolean more = events.size() > pageSize;
        Map<String,Object> response = new LinkedHashMap<>();
        response.put("items", more ? events.subList(0, pageSize) : events);
        response.put("hasMore", more);
        return response;
    }

    /** 单个 IP 的启动会话详情，最近上报优先。 */
    @GetMapping("/sessions")
    public Map<String,Object> sessions(@PathVariable("dataSetId") String dataSetId, @RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestParam String ip, @RequestParam(defaultValue="1") int page) {
        RequestValidation.name(dataSetId);
        String scope = access.adminScope(auth, workspace);
        RequestValidation.check(!ip.trim().isEmpty() && ip.length() <= 64 && page > 0, "invalid session query");
        List<Map<String,Object>> rows = sessions.sessionsAtIp(scope,dataSetId,ip,retention.activeSeconds(),(page-1L)*20);
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("hasMore",rows.size()>20);
        result.put("items",rows.subList(0,Math.min(20,rows.size())));
        return result;
    }

    /** 末页实例被删除时，把请求页收回到当前最后一页。 */
    @GetMapping("/page")
    @org.springframework.transaction.annotation.Transactional(readOnly=true)
    public Map<String,Object> page(@PathVariable("dataSetId") String dataSetId, @RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestParam(defaultValue="1") int page, @RequestParam(defaultValue="10") int pageSize) {
        RequestValidation.name(dataSetId);
        String scope = access.adminScope(auth, workspace);
        RequestValidation.check(page > 0, "invalid page");
        RequestValidation.check(Arrays.asList(5,10,20,40,50,100).contains(pageSize), "invalid page size");
        long total = ips.countVisibleAddresses(scope, dataSetId);
        long pages = Math.max(1, (total + pageSize - 1) / pageSize);
        long current = Math.min(page, pages);
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("total", total);
        result.put("pages", pages);
        result.put("page", current);
        List<Map<String,Object>> rows = ips.addresses(scope, dataSetId, false, (current - 1) * pageSize, pageSize);
        Map<String,Map<String,Object>> online = new LinkedHashMap<>();
        for (Map<String,Object> row : rows) {
            if ("ONLINE".equals(row.get("STATUS"))) online.put((String) row.get("IP"), row);
        }
        if (!online.isEmpty()) {
            for (Map<String,Object> versions : sessions.activeVersions(scope,dataSetId,new ArrayList<>(online.keySet()),retention.activeSeconds())) {
                online.get(versions.get("IP")).putAll(versions);
            }
        }
        result.put("items", rows);
        return result;
    }

    @GetMapping
    public List<Map<String,Object>> list(@PathVariable("dataSetId") String dataSetId, @RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestParam(defaultValue="false") boolean history, @RequestParam(defaultValue="false") boolean deleted,@RequestParam(defaultValue="1") int page) {
        RequestValidation.name(dataSetId);
        String scope=access.adminScope(auth,workspace);
        RequestValidation.check(page>0,"invalid page");
        return history ? ips.events(scope, dataSetId,(page-1L)*50) : ips.addresses(scope, dataSetId,deleted,(page-1L)*50,50);
    }
}
