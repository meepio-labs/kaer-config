package meepio.kaer.server.observability;

import meepio.kaer.server.auth.Access;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

/**
 * 节点存活与就绪检查端点。
 *
 * <p>{@code /internal/health/live} 仅探测进程存活，{@code /internal/health/ready} 与
 * {@code /internal/health} 探测数据库、分发轮询和副本复制的可用性。默认不要求管理员凭证，
 * 便于容器编排、负载均衡和网关探针直接访问；响应只包含状态与时间差，不携带内部异常和连接信息。
 * 如需与指标端点一致要求管理员凭证，可配置 {@code kaer.health.require-auth=true}。</p>
 */
@RestController
public class HealthApi {
    /** 可选的健康检查端点鉴权组件。 */
    private final Access access;
    /** 执行数据库和后台任务就绪判定的健康检查服务。 */
    private final NodeHealth health;

    /** 是否启用健康检查端点；关闭后访问返回 404。 */
    @Value("${kaer.health.enabled:true}") boolean enabled = true;
    /** 是否要求管理员凭证；默认关闭以适配不携带令牌的探针。 */
    @Value("${kaer.health.require-auth:false}") boolean requireAuth = false;

    /** 注入鉴权组件和健康检查服务。 */
    public HealthApi(Access access, NodeHealth health) {
        this.access = access;
        this.health = health;
    }

    /** 无后缀的聚合端点复用就绪检查，便于探针和历史监控只配置一个地址。 */
    @GetMapping("/internal/health")
    public ResponseEntity<Map<String, Object>> health(
            @RequestHeader(value = "Authorization", required = false) String auth) {
        return readiness(auth);
    }

    /** 存活检查：进程可以响应请求即返回 200，不访问数据库。 */
    @GetMapping("/internal/health/live")
    public ResponseEntity<Map<String, Object>> live(
            @RequestHeader(value = "Authorization", required = false) String auth) {
        authorize(auth);
        return ResponseEntity.ok(health.liveness());
    }

    /** 就绪检查：全部启用的依赖正常返回 200，否则返回 503 并保留分项结果。 */
    @GetMapping("/internal/health/ready")
    public ResponseEntity<Map<String, Object>> ready(
            @RequestHeader(value = "Authorization", required = false) String auth) {
        return readiness(auth);
    }

    /** 执行端点开关和可选鉴权检查后生成就绪响应。 */
    private ResponseEntity<Map<String, Object>> readiness(String auth) {
        authorize(auth);
        Map<String, Object> body = health.readiness();
        boolean up = "UP".equals(body.get("status"));
        return ResponseEntity.status(up ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE).body(body);
    }

    /** 检查端点开关与管理员凭证要求；关闭时按不存在处理。 */
    private void authorize(String auth) {
        if (!enabled) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "health disabled");
        }
        if (requireAuth) {
            access.adminScopes(auth);
        }
    }
}
