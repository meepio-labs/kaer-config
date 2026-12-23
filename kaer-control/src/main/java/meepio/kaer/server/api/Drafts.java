package meepio.kaer.server.api;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.draft.DraftService;
import meepio.kaer.server.release.ReleaseCommand;

import meepio.kaer.protocol.Rpc;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** 草稿提交与批准的管理 HTTP 入口，仅主节点接受访问。 */
@RestController
@RequestMapping("/api/drafts")
public class Drafts {
    /** 管理待审批命令的业务服务。 */
    private final DraftService drafts;
    /** 从请求头解析管理员范围。 */
    private final Access access;

    /** 接入草稿服务和授权组件。 */
    public Drafts(DraftService drafts, Access access) {
        this.drafts = drafts;
        this.access = access;
    }
    /** 检查管理凭证与节点角色，再返回授权范围。 */
    private String scope(String auth,String workspace) {
        String scope=access.adminScope(auth,workspace);
        if (scope==null) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
        return scope;
    }

    /** 保存指定配置集的待审命令。 */
    @PostMapping("/{dataSetId}") public Map<String,String> create(@RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace,
            @PathVariable String dataSetId,@RequestBody ReleaseCommand command) throws Exception {
        return drafts.create(scope(auth,workspace), dataSetId, Access.actor(auth), command);
    }

    /** 按授权范围列出草稿。 */
    @GetMapping public List<Map<String,Object>> list(@RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace) {
        return drafts.list(scope(auth,workspace), Access.actor(auth));
    }

    /** 以当前管理员凭证批准并执行指定草稿。 */
    @PostMapping("/{id}/approve")
    public org.springframework.http.ResponseEntity<Map<String,Object>> approve(@RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String workspace, @PathVariable String id) throws Exception {
        String scope = scope(auth,workspace);
        Map<String,Object> result=drafts.approve(scope, id, Access.actor(auth), access.operator(auth,scope));
        return org.springframework.http.ResponseEntity.status("PENDING".equals(result.get("DURABILITY")) ? 202 : 200).body(result);
    }
}
