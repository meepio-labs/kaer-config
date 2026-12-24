package meepio.kaer.server.distribution;

import meepio.kaer.server.event.DistributionChangeBus;
import meepio.kaer.server.event.DistributionChangeEvent;
import meepio.kaer.server.event.DistributionEventAck;
import meepio.kaer.server.event.DistributionEventSync;
import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.server.support.RequestValidation;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * 跨分发节点变更事件的内部接收端点。
 *
 * <p>仅在 {@code kaer.distribution.event-sync.enabled=true} 时可用，要求携带共享令牌。
 * 收到事件后只校验字段并发布到本机事件总线，不访问数据库、不直接写 gRPC，
 * 重复或乱序事件由接收方的缓存失效、订阅幂等标记和数据库轮询兜底吸收。</p>
 */
@RestController
public class DistributionEventApi {
    /** 事件同步配置与令牌校验。 */
    private final DistributionEventSync sync;
    /** 本机分发事件总线。 */
    private final DistributionChangeBus bus;
    /** 接收事件计数。 */
    private final KaerMetrics metrics;

    /** 注入事件同步、事件总线和指标组件。 */
    public DistributionEventApi(DistributionEventSync sync, DistributionChangeBus bus, KaerMetrics metrics) {
        this.sync = sync;
        this.bus = bus;
        this.metrics = metrics;
    }

    /** 接收对端分发节点推送的变更事件，成功时返回 200 与显式确认；重复事件不再次发布本机总线。 */
    @PostMapping(DistributionEventSync.EVENT_PATH)
    public DistributionEventAck receive(
            @RequestHeader(value = DistributionEventSync.TOKEN_HEADER, required = false) String token,
            @RequestBody(required = false) DistributionChangeEvent event) {
        if (!sync.enabled()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        if (!sync.tokenMatches(token)) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        if (event == null) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "event body required");
        RequestValidation.check(event.scope != null && !event.scope.isEmpty() && event.scope.length() <= 256,
                "invalid scope");
        // 与 target_change 约定一致："*" 表示工作空间级站点角色或代次变化，其余按配置集标识校验。
        if (!"*".equals(event.dataSetId)) RequestValidation.name(event.dataSetId);
        RequestValidation.check(event.revision >= 0, "invalid revision");
        RequestValidation.check(event.source == null || event.source.length() <= 128, "invalid source");
        RequestValidation.check(event.eventId == null || event.eventId.length() <= 128, "invalid eventId");
        metrics.eventSyncReceived();
        boolean duplicate = sync.isDuplicate(event);
        if (duplicate) {
            metrics.eventSyncDuplicate();
        } else {
            bus.publish(event);
        }
        return new DistributionEventAck(true, duplicate, event.eventId);
    }
}
