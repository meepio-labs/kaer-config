package meepio.kaer.server.api;

import meepio.kaer.server.auth.Access;
import meepio.kaer.server.instance.WatchSessionSettings;
import meepio.kaer.server.support.RequestValidation;
import meepio.kaer.storage.mapper.WatchSessionMapper;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 提供控制台按工作空间查询 Watch 连接会话目录的管理接口。 */
@RestController
@RequestMapping("/api/watch-sessions")
public class WatchSessionsApi {
    /** 允许的每页条数白名单。 */
    private static final List<Integer> PAGE_SIZES = Arrays.asList(5, 10, 20, 40, 50, 100);
    /** 实例与节点标识的格式约束，与分发入口和节点配置保持一致。 */
    private static final String IDENTIFIER = "[a-zA-Z0-9_.-]{1,128}";
    /** 节点标识允许额外包含部署平台常用的 ':' 与 '@'。 */
    private static final String NODE_IDENTIFIER = "[a-zA-Z0-9_.:@-]{1,128}";

    /** 解析管理员凭证并选择当前工作空间。 */
    private final Access access;
    /** 查询 Watch 会话目录的数据访问接口。 */
    private final WatchSessionMapper sessions;
    /** 提供会话活跃窗口配置。 */
    private final WatchSessionSettings settings;

    public WatchSessionsApi(Access access, WatchSessionMapper sessions, WatchSessionSettings settings) {
        this.access = access;
        this.sessions = sessions;
        this.settings = settings;
    }

    /** 分页查询会话目录，可按配置集、实例、分发节点和在线状态过滤。 */
    @GetMapping
    public Map<String, Object> list(@RequestHeader("Authorization") String auth,
            @RequestHeader(value = "X-Kaer-Scope", required = false) String workspace,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "10") int pageSize,
            @RequestParam(required = false) String dataSetId,
            @RequestParam(required = false) String instance,
            @RequestParam(required = false) String nodeId,
            @RequestParam(defaultValue = "true") boolean activeOnly) {
        String scope = access.adminScope(auth, workspace);
        RequestValidation.check(page > 0, "invalid page");
        RequestValidation.check(PAGE_SIZES.contains(pageSize), "invalid page size");
        String dataSetFilter = optional(dataSetId);
        if (dataSetFilter != null) RequestValidation.name(dataSetFilter);
        String instanceFilter = optional(instance);
        if (instanceFilter != null) {
            RequestValidation.check(instanceFilter.matches(IDENTIFIER), "invalid instance");
        }
        String nodeFilter = optional(nodeId);
        if (nodeFilter != null) {
            RequestValidation.check(nodeFilter.matches(NODE_IDENTIFIER), "invalid node id");
        }
        long offset = (page - 1L) * pageSize;
        List<Map<String, Object>> rows = sessions.list(scope, dataSetFilter, instanceFilter, nodeFilter,
                activeOnly, settings.activeSeconds(), pageSize + 1, offset);
        boolean hasMore = rows.size() > pageSize;
        List<Map<String, Object>> items = hasMore
                ? rows.subList(0, pageSize) : rows;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("page", page);
        result.put("pageSize", pageSize);
        result.put("activeSeconds", settings.activeSeconds());
        result.put("hasMore", hasMore);
        result.put("items", items);
        return result;
    }

    private static String optional(String value) {
        if (value == null) return null;
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
