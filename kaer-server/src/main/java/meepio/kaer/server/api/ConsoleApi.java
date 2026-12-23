package meepio.kaer.server.api;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.draft.ConfigField;
import meepio.kaer.server.draft.FieldEdits;
import meepio.kaer.server.instance.ReportRetention;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.release.SnapshotService;
import meepio.kaer.server.site.SiteControl;
import meepio.kaer.server.support.RequestValidation;
import meepio.kaer.storage.model.FieldEditRow;

import java.util.*;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.mapper.InstanceMapper;
import java.nio.charset.StandardCharsets;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** 管理后台的配置集接口，提供发布操作、历史、快照及客户端状态查询。 */
@RestController
@RequestMapping("/api/data-sets")
public class ConsoleApi {
    private final SiteControl sites;
    /** 开启时，发布命令需经独立审批。 */
    @org.springframework.beans.factory.annotation.Value("${kaer.approval-required:false}") boolean approvalRequired;
    /** 最近有效上报的时间窗口，默认容许三个 SDK 周期。 */
    private final ReportRetention retention;
    /** 验证管理凭证，派生数据查询范围。 */
    private final Access access;
    private final FieldEdits edits;
    /** 执行直发命令的事务入口。 */
    private final ReleaseService releaseService;
    /** 读取计划列表与发布历史。 */
    private final ReleaseMapper releases;
    /** 读取最近收到的实例状态报告。 */
    private final InstanceMapper instances;
    /** 查询指定内容版本的正文及编辑格式。 */
    private final SnapshotService snapshots;
    /** 接入管理请求所需的读写与授权组件。 */
    public ConsoleApi(ReleaseService releaseService, ReleaseMapper releases, InstanceMapper instances,
                      SnapshotService snapshots, Access access, ReportRetention retention, FieldEdits edits, SiteControl sites) {
        this.sites=sites;
        this.edits=edits;
        this.retention = retention;
        this.releaseService = releaseService;
        this.access = access;
        this.releases = releases;
        this.instances = instances;
        this.snapshots = snapshots;
    }
    @GetMapping("/{dataSetId}/edits")
    public List<meepio.kaer.storage.model.FieldEditRow> pending(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId) {
        return releases.pendingEdits(access.adminScope(token,workspace),dataSetId,Access.actor(token));
    }

    @PostMapping("/{dataSetId}/edits")
    public void saveEdit(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId,
            @RequestBody FieldEdits.Edit edit) throws Exception {
        String scope=access.adminScope(token,workspace);
        edits.save(scope,dataSetId,Access.actor(token),edit);
    }

    @GetMapping("/workspace")
    public Map<String,Object> workspace(@RequestHeader("Authorization") String token) {
        List<String> grants = access.adminScopes(token);
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("scope",grants.get(0));
        result.put("scopes",grants);
        return result;
    }

    @GetMapping("/{dataSetId}/gray-ips/{version}")
    public List<String> grayIps(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId,@PathVariable long version) {
        return releases.grayIps(access.adminScope(token,workspace),dataSetId,version);
    }

    /** 创建当前工作空间的空配置集，第一次发布时才分配快照版本。 */
    @org.springframework.transaction.annotation.Transactional
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public void createDataSet(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @RequestBody Map<String,String> command) {
        String scope = access.adminScope(token,workspace);
        sites.requireWriter(scope);
        String dataSetId = command.getOrDefault("dataSetId", command.get("name"));
        RequestValidation.name(dataSetId);
        try {
            releases.createDataSet(scope,dataSetId);
        } catch (org.springframework.dao.DuplicateKeyException duplicate) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,"当前应用和环境下已存在同名配置集");
        }
    }

    /** 列出当前管理员范围内的配置集和计划。 */
    @GetMapping
    public List<Map<String,Object>> list(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace) {
        List<Map<String,Object>> rows = releases.listDataSets(access.adminScope(token,workspace));
        for (Map<String,Object> row : rows) row.put("dataSetId", row.get("NAME"));
        return rows;
    }
    /** 检查主节点角色及审批策略后将命令提交发布事务。 */
    @PostMapping("/{dataSetId}/commands")
    public org.springframework.http.ResponseEntity<Map<String,Object>> command(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId,
            @RequestBody ReleaseCommand command) throws Exception { String authorizedScope=access.adminScope(token,workspace);
        if (approvalRequired) throw new ResponseStatusException(HttpStatus.CONFLICT,"submit for independent approval");
        Map<String,Object> result=releaseService.change(authorizedScope,dataSetId,command,Access.actor(token),access.operator(token,authorizedScope));
        return org.springframework.http.ResponseEntity.status("PENDING".equals(result.get("DURABILITY")) ? 202 : 200).body(result); }
    /** 查询该集按计划修订倒序排列的发布记录。 */
    @GetMapping("/{dataSetId}/history")
    public List<Map<String,Object>> history(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId) {
        return releases.history(access.adminScope(token,workspace),dataSetId);
    }
    /** 修订上界固定一次浏览的记录范围，并发发布不会改变后续页的偏移量。 */
    @GetMapping("/{dataSetId}/history/page")
    public Map<String,Object> historyPage(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace, @PathVariable String dataSetId,
            @RequestParam long revision, @RequestParam(defaultValue="1") int page,
            @RequestParam(defaultValue="10") int pageSize) {
        String scope = access.adminScope(token,workspace);
        if (revision < 0 || page < 1 || !Arrays.asList(5,10,20,40,50,100).contains(pageSize)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"invalid history pagination");
        }
        long total = releases.countHistory(scope,dataSetId,revision);
        long pages = total == 0 ? 1 : (total - 1) / pageSize + 1;
        long current = Math.min(page,pages);
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("page",current);
        result.put("pages",pages);
        result.put("total",total);
        result.put("items",releases.historyPage(scope,dataSetId,revision,pageSize,(current - 1) * pageSize));
        return result;
    }

    /** 查询该集各实例及其启动会话最近报告的状态。 */
    @GetMapping("/{dataSetId}/online-ips")
    public List<String> onlineIps(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace, @PathVariable String dataSetId) {
        return instances.onlineIps(access.adminScope(token,workspace),dataSetId,retention.activeSeconds());
    }

    @GetMapping("/{dataSetId}/instances")
    public List<Map<String,Object>> instances(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId,
            @RequestParam(defaultValue="online") String status, @RequestParam(defaultValue="1") int page) {
        String authorizedScope = access.adminScope(token,workspace);
        if ("online".equals(status)) return instances.activeReports(authorizedScope,dataSetId,retention.activeSeconds());
        if ("offline".equals(status) && page >= 1)
            return instances.offlineReports(authorizedScope,dataSetId,retention.activeSeconds(),(page-1L)*50);
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"invalid instance status or page");
    }
    /** 按版本还原字段值与编辑格式，供控制台载入。 */
    @GetMapping("/{dataSetId}/versions/{version}/fields")
    public List<ConfigField> fields(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace, @PathVariable String dataSetId,
                                    @PathVariable long version) throws Exception {
        return ConfigField.decode(snapshots.snapshot(access.adminScope(token,workspace), dataSetId, version));
    }

    /** 返回指定版本完整的 UTF-8 Properties 文本。 */
    @GetMapping(value="/{dataSetId}/versions/{version}",produces="text/plain;charset=UTF-8")
    public String version(@RequestHeader("Authorization") String token,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,@PathVariable String dataSetId,@PathVariable long version) {
        return new String(snapshots.content(access.adminScope(token,workspace),dataSetId,version),StandardCharsets.UTF_8);
    }
}
