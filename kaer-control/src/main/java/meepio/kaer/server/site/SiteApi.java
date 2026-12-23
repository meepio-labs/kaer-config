package meepio.kaer.server.site;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.site.SiteControl;

import java.io.IOException;
import org.springframework.web.bind.annotation.*;

/** 所有机房管理操作沿用工作空间授权；接管还需要目标部署的隔离许可。 */
@RestController
@RequestMapping("/api/site")
public class SiteApi {
    private final Access access;
    private final SiteControl control;
    public SiteApi(Access access, SiteControl control) { this.access=access; this.control=control; }

    @GetMapping public SiteControl.View status(@RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String scope) throws IOException {
        return control.status(access.adminScope(auth,scope));
    }

    @PostMapping("/{action:fence|promote}") public SiteControl.View transition(@RequestHeader("Authorization") String auth,
            @RequestHeader(value="X-Kaer-Scope",required=false) String scope,@PathVariable String action,
            @RequestBody SiteControl.Decision decision) throws IOException {
        String authorizedScope = access.adminScope(auth,scope);
        return control.transition(authorizedScope,action,access.operator(auth,authorizedScope),decision);
    }
}
