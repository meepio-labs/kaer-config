package meepio.kaer.server.observability;

import io.micrometer.prometheus.PrometheusMeterRegistry;
import meepio.kaer.server.auth.Access;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 暴露本节点的 Prometheus 文本指标，供采集器抓取和运维排查分发链路状态。
 *
 * <p>端点不依赖 Actuator，直接读取服务端内置的 {@link PrometheusMeterRegistry}。
 * 默认要求管理员 Bearer 凭证，避免节点内部指标被未授权访问。</p>
 */
@RestController
public class MetricsApi {
    /** Prometheus 文本格式与版本号，遵循标准文本暴露协议。 */
    private static final String PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";

    /** 校验指标抓取请求的管理员凭证。 */
    private final Access access;
    /** 保存当前节点全部 Micrometer 指标的注册表。 */
    private final PrometheusMeterRegistry registry;

    /** 是否启用指标端点；关闭后访问返回 404。 */
    @Value("${kaer.metrics.enabled:true}") boolean enabled = true;
    /** 是否要求管理员凭证；仅在隔离内网或采集器无法携带凭证时关闭。 */
    @Value("${kaer.metrics.require-auth:true}") boolean requireAuth = true;

    /** 注入管理员认证组件和当前节点的指标注册表。 */
    public MetricsApi(Access access, PrometheusMeterRegistry registry) {
        this.access = access;
        this.registry = registry;
    }

    /**
     * 返回 Prometheus 文本格式的当前指标快照。
     *
     * <p>认证复用管理端凭证解析逻辑，任意有效管理员均可抓取节点级指标；
     * 指标本身不携带工作空间、配置集或实例标签，不泄露业务配置内容。</p>
     */
    @GetMapping(value = "/internal/metrics", produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> scrape(
            @RequestHeader(value = "Authorization", required = false) String auth) {
        if (!enabled) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "metrics disabled");
        }
        if (requireAuth) {
            // adminScopes 对缺失或无效凭证抛出 401，由 ApiErrors 统一输出受控错误体。
            access.adminScopes(auth);
        }
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType(PROMETHEUS_CONTENT_TYPE))
                .body(registry.scrape());
    }
}
