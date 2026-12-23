package meepio.kaer.server.api;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.instance.PresenceService;
import meepio.kaer.server.instance.ReportRetention;
import meepio.kaer.server.support.RequestValidation;

import meepio.kaer.storage.mapper.PresenceMapper;
import meepio.kaer.storage.mapper.InstanceMapper;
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

    public ApplicationInstances(Access access,PresenceMapper ips,PresenceService presence,ReportRetention retention,InstanceMapper sessions) {
        this.sessions=sessions; this.access=access; this.ips=ips; this.presence=presence; this.retention=retention;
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
