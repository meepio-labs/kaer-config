package meepio.kaer.server.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * 服务端核心链路的指标采集入口。
 *
 * <p>指标按“分发连接、目标计划缓存、快照拉取、实例上报、跨机房复制”分组，
 * 所有标签保持低基数，不把配置集、实例或客户端 IP 作为标签，避免在线规模放大指标数量。</p>
 */
@Component
public class KaerMetrics {
    /** 当前在线 Watch 连接数。 */
    private final AtomicLong activeWatches = new AtomicLong();
    /** 当前所有在线连接声明的订阅总数。 */
    private final AtomicLong activeSubscriptions = new AtomicLong();
    /** 当前存在待刷新配置集的连接数。 */
    private final AtomicLong pendingWatches = new AtomicLong();
    /** 当前所有连接待发送的目标配置集总数。 */
    private final AtomicLong pendingDataSets = new AtomicLong();
    /** 分发线程池当前排队等待刷新的连接数。 */
    private final AtomicLong dispatchQueue = new AtomicLong();
    /** 因背压暂缓刷新、等待下一轮重新提交的连接数。 */
    private final AtomicLong retryQueue = new AtomicLong();
    /** 全量核对队列中等待处理的配置集订阅键数量。 */
    private final AtomicLong reconcileQueue = new AtomicLong();
    /** 最近一次消费到的 target_change 自增游标。 */
    private final AtomicLong changeCursor = new AtomicLong();
    /** 快照正文缓存当前条目数。 */
    private final AtomicLong snapshotCacheEntries = new AtomicLong();
    /** 快照正文缓存当前占用的正文字节数。 */
    private final AtomicLong snapshotCacheBytes = new AtomicLong();
    /** 最近一次成功轮询时间，单位为秒；长时间不更新表示调度线程异常或阻塞。 */
    private final AtomicLong lastPollTimestamp = new AtomicLong();
    /** 最近一次全量核对时间，单位为秒。 */
    private final AtomicLong lastReconcileTimestamp = new AtomicLong();
    /** 当前缓存的目标计划条目数。 */
    private final AtomicLong planCacheEntries = new AtomicLong();
    /** 最近一次跨机房同步观测到的最大配置集修订落后量。 */
    private final AtomicLong replicationLag = new AtomicLong();
    /** 最近一次跨机房同步观测到的待确认交付计划数量。 */
    private final AtomicLong replicationPendingReceipts = new AtomicLong();
    /** 最近一次副本成功同步时间，单位为秒。 */
    private final AtomicLong replicationLastSyncTimestamp = new AtomicLong();
    /** 分发节点是否正在运行轮询调度；控制面进程保持 false，健康检查据此跳过分发判定。 */
    private final AtomicBoolean distributionActive = new AtomicBoolean();
    /** 分发节点启动时间，单位为秒；首次轮询成功前作为就绪宽限起点。 */
    private final AtomicLong distributionStartedAt = new AtomicLong();
    /** 副本节点是否处于复制跟随状态；主站或已提升节点为 false，健康检查跳过复制判定。 */
    private final AtomicBoolean replicationActive = new AtomicBoolean();
    /** 副本进入复制跟随状态的时间，单位为秒；首轮同步完成前作为就绪宽限起点。 */
    private final AtomicLong replicationStartedAt = new AtomicLong();
    /** 最近一次凭证文件重载成功时间，单位为秒；未启用文件热加载时为 0。 */
    private final AtomicLong authReloadLastSuccessTimestamp = new AtomicLong();
    /** 最近一次凭证文件重载失败时间，单位为秒；重复的相同失败不会刷新该时间。 */
    private final AtomicLong authReloadLastFailureTimestamp = new AtomicLong();
    /** 最近一次副本同步失败时间，单位为秒；成功恢复后仍保留用于排查最近一次异常。 */
    private final AtomicLong replicationLastFailureTimestamp = new AtomicLong();
    /** 副本当前连续同步失败轮次，成功同步或重新进入复制状态时清零。 */
    private final AtomicLong replicationConsecutiveFailures = new AtomicLong();

    /** 新建立 Watch 连接的累计次数。 */
    private final Counter watchesOpened;
    /** 关闭 Watch 连接的累计次数。 */
    private final Counter watchesClosed;
    /** 因客户端凭证被吊销而强制断开的 Watch 连接累计次数。 */
    private final Counter watchesRevoked;
    /** 因客户端长时间未上报心跳而被服务端主动关闭的 Watch 连接累计次数。 */
    private final Counter watchesIdleClosed;
    /** 新增配置集订阅的累计次数。 */
    private final Counter subscriptionsAdded;
    /** 移除配置集订阅的累计次数。 */
    private final Counter subscriptionsRemoved;
    /** 成功下发目标通知的累计次数。 */
    private final Counter targetsSent;
    /** 因下行流暂不可写而延迟发送的次数。 */
    private final Counter targetSendsDeferred;
    /** 目标写入下行流失败的次数。 */
    private final Counter targetSendFailures;
    /** 分发队列已满导致本轮唤醒被拒绝的次数。 */
    private final Counter dispatchRejected;
    /** 变更驱动的连接唤醒经过随机抖动延迟的次数。 */
    private final Counter notificationsJittered;
    /** 分发轮询总次数。 */
    private final Counter pollRuns;
    /** 分发轮询发生异常的轮次。 */
    private final Counter pollFailures;
    /** 增量扫描 target_change 失败的次数。 */
    private final Counter changeScanFailures;
    /** 从 target_change 消费的变更行数。 */
    private final Counter changesConsumed;
    /** 全量核对执行次数。 */
    private final Counter reconciles;
    /** 目标计划缓存命中次数。 */
    private final Counter planCacheHits;
    /** 目标计划缓存未命中并进入数据库加载的次数。 */
    private final Counter planCacheMisses;
    /** 目标计划成功加载的次数（含查询结果为空）。 */
    private final Counter planCacheLoads;
    /** 目标计划加载失败的次数。 */
    private final Counter planCacheLoadFailures;
    /** 被主动失效的目标计划条目数。 */
    private final Counter planCacheInvalidations;
    /** 客户端 GetSnapshot 拉取请求数。 */
    private final Counter snapshotFetches;
    /** GetSnapshot 拉取失败数。 */
    private final Counter snapshotFetchFailures;
    /** GetSnapshot 时发现目标计划已变化、拒绝旧目标的次数。 */
    private final Counter snapshotTargetMismatches;
    /** 客户端对已撤销配置集发起 GetSnapshot 的次数；该请求按协议不返回正文。 */
    private final Counter snapshotRevokedRequests;
    /** 快照正文缓存命中次数。 */
    private final Counter snapshotCacheHits;
    /** 快照正文缓存未命中次数。 */
    private final Counter snapshotCacheMisses;
    /** 同一版本并发加载被 single-flight 合并等待的次数。 */
    private final Counter snapshotCacheJoined;
    /** 快照正文成功从数据库加载的次数。 */
    private final Counter snapshotCacheLoads;
    /** 快照正文数据库加载失败次数。 */
    private final Counter snapshotCacheLoadFailures;
    /** 快照正文缓存因容量或过期淘汰的条目数。 */
    private final Counter snapshotCacheEvictions;
    /** 单条正文超过缓存字节上限而跳过缓存的次数。 */
    private final Counter snapshotCacheSkips;
    /** 对 GetSnapshot 响应启用 Gzip 压缩的次数。 */
    private final Counter snapshotCompressions;
    /** GetSnapshot 响应未启用 Gzip 压缩的次数（正文低于阈值、开关关闭或客户端不支持 Gzip）。 */
    private final Counter snapshotCompressionBypasses;
    /** 被拒绝的实例报告数（格式错误或持久化失败）。 */
    private final Counter reportRejected;
    /** 异步报告持久化队列已满导致暂时无法调度的次数。 */
    private final Counter reportQueueRejected;
    /** 尚未持久化的旧报告被更新报告覆盖合并的次数。 */
    private final Counter reportCoalesced;
    /** 异步持久化实例报告失败次数。 */
    private final Counter reportPersistFailures;
    /** 进入 PresenceService 处理的实例报告总数。 */
    private final Counter reportReceived;
    /** 实际写入实例状态表的订阅报告数。 */
    private final Counter reportAccepted;
    /** 业务状态未变化、仅通过快路径刷新 seen 与 seq 的心跳报告数。 */
    private final Counter reportHeartbeats;
    /** 业务状态发生变化、回退到完整 upsert 的订阅报告数。 */
    private final Counter reportStateChanges;
    /** 分发节点在内存中吸收、暂不立即写入数据库的稳态心跳数。 */
    private final Counter heartbeatAggregated;
    /** 稳态心跳批量刷新事务成功提交时处理的报告数。 */
    private final Counter heartbeatFlushed;
    /** 稳态心跳批量刷新失败次数。 */
    private final Counter heartbeatFlushFailures;
    /** 稳态心跳批量刷新因队列满或停机被拒绝的次数。 */
    private final Counter heartbeatFlushRejected;
    /** 事务提交后发布到本机总线和其它分发节点的分发事件总数。 */
    private final Counter eventSyncPublished;
    /** 分发事件因投递队列满或节点停机被丢弃的次数。 */
    private final Counter eventSyncDropped;
    /** 分发事件成功投递到对端分发节点的次数。 */
    private final Counter eventSyncDelivered;
    /** 分发事件投递到对端分发节点失败的次数。 */
    private final Counter eventSyncFailed;
    /** 本节点接收到的跨节点分发事件数。 */
    private final Counter eventSyncReceived;
    /** 本节点收到并成功唤醒本地订阅的分发事件数。 */
    private final Counter eventSyncApplied;
    /** 本节点因事件标识重复而未再次唤醒订阅的事件数。 */
    private final Counter eventSyncDuplicate;
    /** 跨节点分发事件超过可投递年龄后被丢弃的次数。 */
    private final Counter eventSyncExpired;
    /** 因丢事件、队列满或投递耗尽而生成的重同步提示次数。 */
    private final Counter eventSyncResync;
    /** 分发节点成功认领并下发的手动通知重推请求数。 */
    private final Counter notifyRetriesClaimed;
    /** 超过有效期未被在线连接消费而标记过期的通知重推请求数。 */
    private final Counter notifyRetriesExpired;
    /** 同一 IP 在续期节流窗口内已刷新，本次心跳跳过 subscription_ip 写入的次数。 */
    private final Counter presenceTouchesSkipped;
    /** 过期实例离线扫描执行的非空批次数。 */
    private final Counter instanceScanBatches;
    /** 过期实例离线扫描成功从在线置为离线的地址数。 */
    private final Counter instanceScanOffline;
    /** 过期实例离线扫描达到单轮批次数上限仍可能仍有积压的次数。 */
    private final Counter instanceScanTruncated;
    /** 过期实例离线扫描任务异常次数。 */
    private final Counter instanceScanFailures;
    /** Watch 关闭后执行的快速下线任务次数。 */
    private final Counter presenceDisconnects;
    /** 快速下线成功把地址从在线切换为离线的次数。 */
    private final Counter presenceDisconnectOffline;
    /** 快速下线时因同一 IP 仍有其他活跃连接会话而保留在线状态的次数。 */
    private final Counter presenceDisconnectSkipped;
    /** 快速下线任务执行异常次数。 */
    private final Counter presenceDisconnectFailures;
    /** 快速下线队列已满导致无法调度的次数。 */
    private final Counter presenceDisconnectRejected;
    /** 因序号不递增而跳过的历史或重复报告数。 */
    private final Counter reportDuplicates;
    /** 因站点代次不一致而跳过的旧代次报告数。 */
    private final Counter reportStaleGenerations;
    /** Watch 会话目录 open 任务因队列满被拒绝的次数。 */
    private final Counter watchSessionOpenRejected;
    /** Watch 会话目录 open 写入失败次数。 */
    private final Counter watchSessionOpenFailures;
    /** Watch 会话目录 close 任务因队列满被拒绝的次数。 */
    private final Counter watchSessionCloseRejected;
    /** Watch 会话目录 close 写入失败次数。 */
    private final Counter watchSessionCloseFailures;
    /** Watch 会话目录最近上报时间刷新失败次数。 */
    private final Counter watchSessionReportFailures;
    /** Watch 会话目录异常会话扫描置为 STALE 的次数。 */
    private final Counter watchSessionScanStale;
    /** Watch 会话目录异常会话扫描失败次数。 */
    private final Counter watchSessionScanFailures;
    /** 按保留期清理的已关闭 Watch 会话数。 */
    private final Counter watchSessionCleanupPurged;
    /** Watch 会话目录保留期清理失败次数。 */
    private final Counter watchSessionCleanupFailures;
    /** 副本同步轮次成功数。 */
    private final Counter replicationSyncs;
    /** 副本同步轮次失败数。 */
    private final Counter replicationSyncFailures;
    /** 副本重放的发布命令总数。 */
    private final Counter replicationEventsReplayed;
    /** 副本向主站发送回执的总数。 */
    private final Counter replicationReceipts;
    /** 副本发送回执失败的总数。 */
    private final Counter replicationReceiptFailures;
    /** 主站确认副本回执的总数。 */
    private final Counter replicationReceiptsConfirmed;
    /** 按保留期清理的 target_change 行数。 */
    private final Counter changesPurged;
    /** target_change 保留期清理任务失败次数。 */
    private final Counter changePurgeFailures;
    /** 凭证文件重载成功次数。 */
    private final Counter authReloadsSucceeded;
    /** 凭证文件重载失败次数；相同失败指纹只计一次，文件恢复或内容变化后重新计数。 */
    private final Counter authReloadsFailed;

    /** 分发轮询耗时。 */
    private final Timer pollTimer;
    /** 单个配置集目标计划加载耗时。 */
    private final Timer planLoadTimer;
    /** GetSnapshot 处理耗时。 */
    private final Timer snapshotFetchTimer;
    /** 快照正文缓存数据库加载耗时。 */
    private final Timer snapshotCacheLoadTimer;
    /** 副本单轮同步耗时。 */
    private final Timer replicationSyncTimer;
    /** GetSnapshot 返回的配置内容字节数分布。 */
    private final DistributionSummary snapshotBytes;
    /** 变更通知实际随机延迟毫秒数分布。 */
    private final DistributionSummary notificationJitter;

    /** 注册全部指标，并绑定需要通过原子值实时读取的仪表。 */
    public KaerMetrics(MeterRegistry registry) {
        watchesOpened = counter(registry, "kaer.distribution.watches.opened", "累计建立的 Watch 连接数");
        watchesClosed = counter(registry, "kaer.distribution.watches.closed", "累计关闭的 Watch 连接数");
        watchesRevoked = counter(registry, "kaer.distribution.watches.revoked", "因客户端凭证吊销而强制关闭的 Watch 连接数");
        watchesIdleClosed = counter(registry, "kaer.distribution.watches.idle.closed", "因客户端长时间未上报心跳而主动关闭的 Watch 连接数");
        subscriptionsAdded = counter(registry, "kaer.distribution.subscriptions.added", "累计新增的配置集订阅数");
        subscriptionsRemoved = counter(registry, "kaer.distribution.subscriptions.removed", "累计移除的配置集订阅数");
        targetsSent = counter(registry, "kaer.distribution.targets.sent", "累计成功下发的目标通知数");
        targetSendsDeferred = counter(registry, "kaer.distribution.targets.deferred", "下行流不可写时延迟发送的次数");
        targetSendFailures = counter(registry, "kaer.distribution.targets.failed", "目标通知写入失败的次数");
        dispatchRejected = counter(registry, "kaer.distribution.dispatch.rejected", "分发队列满时拒绝唤醒的次数");
        notificationsJittered = counter(registry, "kaer.distribution.notifications.jittered", "变更通知经过随机抖动延迟的次数");
        pollRuns = counter(registry, "kaer.distribution.poll.runs", "分发轮询执行次数");
        pollFailures = counter(registry, "kaer.distribution.poll.failures", "分发轮询异常次数");
        changeScanFailures = counter(registry, "kaer.distribution.change.scan.failures", "增量变更扫描失败次数");
        changesConsumed = counter(registry, "kaer.distribution.changes.scanned", "累计消费的本节点订阅范围内匹配的 target_change 行数");
        reconciles = counter(registry, "kaer.distribution.reconciles", "全量核对执行次数");
        planCacheHits = counter(registry, "kaer.distribution.plan.cache.hits", "目标计划缓存命中次数");
        planCacheMisses = counter(registry, "kaer.distribution.plan.cache.misses", "目标计划缓存未命中次数");
        planCacheLoads = counter(registry, "kaer.distribution.plan.cache.loads", "目标计划数据库加载次数");
        planCacheLoadFailures = counter(registry, "kaer.distribution.plan.cache.load.failures", "目标计划数据库加载失败次数");
        planCacheInvalidations = counter(registry, "kaer.distribution.plan.cache.invalidations", "主动失效的目标计划条目数");
        snapshotFetches = counter(registry, "kaer.distribution.snapshot.fetches", "GetSnapshot 请求总数");
        snapshotFetchFailures = counter(registry, "kaer.distribution.snapshot.fetch.failures", "GetSnapshot 失败总数");
        snapshotTargetMismatches = counter(registry, "kaer.distribution.snapshot.target.mismatches", "GetSnapshot 目标不一致拒绝次数");
        snapshotRevokedRequests = counter(registry, "kaer.distribution.snapshot.revoked", "GetSnapshot 命中已撤销配置集的次数");
        snapshotCacheHits = counter(registry, "kaer.distribution.snapshot.cache.hits", "快照正文缓存命中次数");
        snapshotCacheMisses = counter(registry, "kaer.distribution.snapshot.cache.misses", "快照正文缓存未命中次数");
        snapshotCacheJoined = counter(registry, "kaer.distribution.snapshot.cache.joined", "快照正文 single-flight 合并等待次数");
        snapshotCacheLoads = counter(registry, "kaer.distribution.snapshot.cache.loads", "快照正文缓存数据库加载成功次数");
        snapshotCacheLoadFailures = counter(registry, "kaer.distribution.snapshot.cache.load.failures", "快照正文缓存数据库加载失败次数");
        snapshotCacheEvictions = counter(registry, "kaer.distribution.snapshot.cache.evictions", "快照正文缓存淘汰条目数");
        snapshotCacheSkips = counter(registry, "kaer.distribution.snapshot.cache.skipped", "单条正文超出缓存上限而跳过的次数");
        snapshotCompressions = counter(registry, "kaer.distribution.snapshot.compression.used", "GetSnapshot 响应启用 Gzip 压缩的次数");
        snapshotCompressionBypasses = counter(registry, "kaer.distribution.snapshot.compression.bypassed", "GetSnapshot 响应未启用压缩的次数");
        reportRejected = counter(registry, "kaer.instance.reports.rejected", "被拒绝的实例报告数");
        reportQueueRejected = counter(registry, "kaer.instance.reports.queue.rejected", "异步报告队列满导致无法调度的次数");
        reportCoalesced = counter(registry, "kaer.instance.reports.coalesced", "异步持久化前被新报告覆盖合并的次数");
        reportPersistFailures = counter(registry, "kaer.instance.reports.persist.failures", "异步持久化实例报告失败次数");
        reportReceived = counter(registry, "kaer.instance.reports.received", "接收的实例报告数");
        reportAccepted = counter(registry, "kaer.instance.reports.accepted", "写入实例状态的订阅报告数");
        reportHeartbeats = counter(registry, "kaer.instance.reports.heartbeat", "业务状态未变化、仅刷新 seen 与 seq 的心跳报告数");
        reportStateChanges = counter(registry, "kaer.instance.reports.state.changed", "业务状态发生变化并执行完整 upsert 的订阅报告数");
        heartbeatAggregated = counter(registry, "kaer.distribution.heartbeats.aggregated", "分发节点在内存中吸收、暂不立即写库的稳态心跳数");
        heartbeatFlushed = counter(registry, "kaer.distribution.heartbeats.flushed", "稳态心跳批量刷新事务成功提交的报告数");
        heartbeatFlushFailures = counter(registry, "kaer.distribution.heartbeats.flush.failures", "稳态心跳批量刷新失败次数");
        heartbeatFlushRejected = counter(registry, "kaer.distribution.heartbeats.flush.rejected", "稳态心跳批量刷新因队列满或停机被拒绝的次数");
        eventSyncPublished = counter(registry, "kaer.distribution.event.sync.published", "事务提交后发布的跨节点分发事件总数");
        eventSyncDropped = counter(registry, "kaer.distribution.event.sync.dropped", "跨节点分发事件因投递队列满或停机被丢弃的次数");
        eventSyncDelivered = counter(registry, "kaer.distribution.event.sync.delivered", "跨节点分发事件成功投递到对端节点的次数");
        eventSyncFailed = counter(registry, "kaer.distribution.event.sync.failed", "跨节点分发事件投递到对端节点失败次数");
        eventSyncReceived = counter(registry, "kaer.distribution.event.sync.received", "本节点接收到的跨节点分发事件数");
        eventSyncApplied = counter(registry, "kaer.distribution.event.sync.applied", "本节点收到并成功唤醒本地订阅的分发事件数");
        eventSyncDuplicate = counter(registry, "kaer.distribution.event.sync.duplicate", "本节点因事件标识重复而跳过的跨节点分发事件数");
        eventSyncExpired = counter(registry, "kaer.distribution.event.sync.expired", "跨节点分发事件超过可投递年龄后被丢弃的次数");
        eventSyncResync = counter(registry, "kaer.distribution.event.sync.resync", "跨节点分发事件通道生成重同步提示的次数");
        notifyRetriesClaimed = counter(registry, "kaer.distribution.notify.retry.claimed", "分发节点成功认领并下发的手动通知重推请求数");
        notifyRetriesExpired = counter(registry, "kaer.distribution.notify.retry.expired", "超过有效期未被在线连接消费而标记过期的通知重推请求数");
        presenceTouchesSkipped = counter(registry, "kaer.instance.presence.touches.skipped", "续期节流窗口内跳过 subscription_ip 写入的心跳次数");
        instanceScanBatches = counter(registry, "kaer.instance.presence.scan.batches", "过期实例离线扫描执行的非空批次数");
        instanceScanOffline = counter(registry, "kaer.instance.presence.scan.offline", "过期实例离线扫描成功置为离线的地址数");
        instanceScanTruncated = counter(registry, "kaer.instance.presence.scan.truncated", "过期实例离线扫描达到单轮批次数上限的次数");
        instanceScanFailures = counter(registry, "kaer.instance.presence.scan.failures", "过期实例离线扫描任务异常次数");
        presenceDisconnects = counter(registry, "kaer.instance.presence.disconnects", "Watch 关闭后执行的快速下线任务次数");
        presenceDisconnectOffline = counter(registry, "kaer.instance.presence.disconnects.offline", "快速下线成功将地址从在线置为离线的次数");
        presenceDisconnectSkipped = counter(registry, "kaer.instance.presence.disconnects.skipped", "快速下线时因仍有其他活跃连接而保留在线状态的次数");
        presenceDisconnectFailures = counter(registry, "kaer.instance.presence.disconnects.failures", "快速下线任务执行失败次数");
        presenceDisconnectRejected = counter(registry, "kaer.instance.presence.disconnects.rejected", "快速下线队列已满导致无法调度的次数");
        reportDuplicates = counter(registry, "kaer.instance.reports.duplicates", "被序号校验跳过的重复报告数");
        reportStaleGenerations = counter(registry, "kaer.instance.reports.stale.generations", "被站点代次校验跳过的报告数");
        watchSessionOpenRejected = counter(registry, "kaer.watch.session.open.rejected", "Watch 会话 open 任务因队列满或停机被拒绝的次数");
        watchSessionOpenFailures = counter(registry, "kaer.watch.session.open.failures", "Watch 会话 open 写入失败次数");
        watchSessionCloseRejected = counter(registry, "kaer.watch.session.close.rejected", "Watch 会话 close 任务因队列满或停机被拒绝的次数");
        watchSessionCloseFailures = counter(registry, "kaer.watch.session.close.failures", "Watch 会话 close 写入失败次数");
        watchSessionReportFailures = counter(registry, "kaer.watch.session.report.failures", "Watch 会话最近上报时间刷新失败次数");
        watchSessionScanStale = counter(registry, "kaer.watch.session.scan.stale", "Watch 会话扫描收敛为 STALE 的数量");
        watchSessionScanFailures = counter(registry, "kaer.watch.session.scan.failures", "Watch 会话异常扫描失败次数");
        watchSessionCleanupPurged = counter(registry, "kaer.watch.session.cleanup.purged", "按保留期清理的已关闭 Watch 会话数");
        watchSessionCleanupFailures = counter(registry, "kaer.watch.session.cleanup.failures", "Watch 会话保留期清理失败次数");
        replicationSyncs = counter(registry, "kaer.replication.syncs", "副本同步成功轮次");
        replicationSyncFailures = counter(registry, "kaer.replication.sync.failures", "副本同步失败轮次");
        replicationEventsReplayed = counter(registry, "kaer.replication.events.replayed", "副本重放的发布命令数");
        replicationReceipts = counter(registry, "kaer.replication.receipts.sent", "副本发送的交付回执数");
        replicationReceiptFailures = counter(registry, "kaer.replication.receipts.failed", "副本回执发送失败数");
        replicationReceiptsConfirmed = counter(registry, "kaer.replication.receipts.confirmed", "主站确认的交付回执数");
        changesPurged = counter(registry, "kaer.distribution.changes.purged", "按保留期清理的 target_change 行数");
        changePurgeFailures = counter(registry, "kaer.distribution.changes.purge.failures", "target_change 保留期清理失败次数");
        authReloadsSucceeded = counter(registry, "kaer.auth.reloads.succeeded", "凭证文件重载成功次数");
        authReloadsFailed = counter(registry, "kaer.auth.reloads.failed", "凭证文件重载失败次数（相同失败只计一次）");

        pollTimer = timer(registry, "kaer.distribution.poll", "分发轮询耗时");
        planLoadTimer = timer(registry, "kaer.distribution.plan.load", "单个配置集目标计划加载耗时");
        snapshotFetchTimer = timer(registry, "kaer.distribution.snapshot.fetch", "GetSnapshot 处理耗时");
        snapshotCacheLoadTimer = timer(registry, "kaer.distribution.snapshot.cache.load", "快照正文数据库加载耗时");
        replicationSyncTimer = timer(registry, "kaer.replication.sync", "副本单轮同步耗时");
        snapshotBytes = DistributionSummary.builder("kaer.distribution.snapshot.bytes")
                .description("GetSnapshot 返回的配置内容字节数")
                .baseUnit("bytes")
                .register(registry);
        notificationJitter = DistributionSummary.builder("kaer.distribution.notification.jitter")
                .description("变更通知随机抖动桶对应的估算延迟毫秒数")
                .baseUnit("milliseconds")
                .register(registry);

        gauge(registry, "kaer.distribution.active.watches", "当前在线 Watch 连接数", activeWatches);
        gauge(registry, "kaer.distribution.active.subscriptions", "当前在线订阅总数", activeSubscriptions);
        gauge(registry, "kaer.distribution.pending.watches", "当前存在待刷新配置集的连接数", pendingWatches);
        gauge(registry, "kaer.distribution.pending.data.sets", "当前待发送目标的配置集总数", pendingDataSets);
        gauge(registry, "kaer.distribution.dispatch.queue", "分发队列当前待处理连接数", dispatchQueue);
        gauge(registry, "kaer.distribution.retry.queue", "因背压等待重试的连接数", retryQueue);
        gauge(registry, "kaer.distribution.reconcile.queue", "全量核对队列中待处理的配置集订阅键数量", reconcileQueue);
        gauge(registry, "kaer.distribution.change.cursor", "最近消费的 target_change 游标", changeCursor);
        gauge(registry, "kaer.distribution.last.poll.timestamp.seconds", "最近一次成功轮询时间", lastPollTimestamp);
        gauge(registry, "kaer.distribution.last.reconcile.timestamp.seconds", "最近一次全量核对时间", lastReconcileTimestamp);
        gauge(registry, "kaer.distribution.plan.cache.entries", "目标计划缓存条目数", planCacheEntries);
        gauge(registry, "kaer.distribution.snapshot.cache.entries", "快照正文缓存条目数", snapshotCacheEntries);
        gauge(registry, "kaer.distribution.snapshot.cache.bytes", "快照正文缓存占用字节数", snapshotCacheBytes);
        gauge(registry, "kaer.replication.lag", "最近一次同步观测到的最大配置集修订落后量", replicationLag);
        gauge(registry, "kaer.replication.pending.receipts", "最近一次同步观测到的待确认交付数", replicationPendingReceipts);
        gauge(registry, "kaer.replication.last.sync.timestamp.seconds", "最近一次副本同步成功时间", replicationLastSyncTimestamp);
        gauge(registry, "kaer.replication.last.failure.timestamp.seconds", "最近一次副本同步失败时间", replicationLastFailureTimestamp);
        gauge(registry, "kaer.replication.consecutive.failures", "副本当前连续同步失败轮次", replicationConsecutiveFailures);
        gauge(registry, "kaer.auth.reload.last.success.timestamp.seconds", "最近一次凭证文件重载成功时间", authReloadLastSuccessTimestamp);
        gauge(registry, "kaer.auth.reload.last.failure.timestamp.seconds", "最近一次凭证文件重载失败时间", authReloadLastFailureTimestamp);
        // 角色激活状态使用 0/1 仪表暴露，供 Prometheus 告警区分当前节点是否承担分发或复制职责，
        // 避免控制面、主站节点因未启用对应后台任务而误报鲜度告警。
        Gauge.builder("kaer.distribution.active", distributionActive, value -> value.get() ? 1.0 : 0.0)
                .description("当前节点是否正在运行分发轮询调度，1 为运行中")
                .register(registry);
        Gauge.builder("kaer.replication.active", replicationActive, value -> value.get() ? 1.0 : 0.0)
                .description("当前节点是否处于副本复制跟随状态，1 为跟随中")
                .register(registry);
    }

    /** 新连接建立时累计计数并增加当前在线连接数，避免轮询线程每秒全量扫描连接。 */
    public void watchOpened() {
        watchesOpened.increment();
        activeWatches.incrementAndGet();
    }
    /** 连接关闭时累计计数并减少当前在线连接数。 */
    public void watchClosed() {
        watchesClosed.increment();
        activeWatches.updateAndGet(value -> Math.max(0L, value - 1L));
    }
    /** 客户端凭证被吊销导致连接强制关闭时累计计数；在线连接数由 watchClosed 扣减。 */
    public void watchRevoked() { watchesRevoked.increment(); }
    /** 因客户端长时间未上报心跳导致连接被主动关闭时累计计数；在线连接数由 watchClosed 扣减。 */
    public void watchIdleClosed() { watchesIdleClosed.increment(); }
    /** 订阅新增时同步累计总数和当前在线订阅数。 */
    public void subscriptionsAdded(int count) {
        if (count <= 0) return;
        subscriptionsAdded.increment(count);
        activeSubscriptions.addAndGet(count);
    }
    /** 订阅移除时同步累计总数并减少当前在线订阅数。 */
    public void subscriptionsRemoved(int count) {
        if (count <= 0) return;
        subscriptionsRemoved.increment(count);
        activeSubscriptions.updateAndGet(value -> Math.max(0L, value - count));
    }
    /** 某条连接从无待刷新配置集变为有待刷新配置集。 */
    public void pendingWatchStarted() { pendingWatches.incrementAndGet(); }
    /** 某条连接清空待刷新配置集。 */
    public void pendingWatchEnded() { pendingWatches.updateAndGet(value -> Math.max(0L, value - 1L)); }
    /** 在线连接待刷新配置集总数变化量，按增删数量增量维护，避免全量遍历。 */
    public void pendingDataSetDelta(int delta) {
        if (delta != 0) pendingDataSets.updateAndGet(value -> Math.max(0L, value + delta));
    }
    /** 更新分发线程池当前排队连接数。 */
    public void setDispatchQueue(long queueSize) { dispatchQueue.set(Math.max(0L, queueSize)); }
    /** 更新因背压等待重试的连接数。 */
    public void setRetryQueue(long size) { retryQueue.set(Math.max(0L, size)); }
    /** 更新全量核对队列中待处理的配置集订阅键数量。 */
    public void setReconcileQueue(long size) { reconcileQueue.set(Math.max(0L, size)); }
    /** 更新最近一次消费到的 target_change 游标。 */
    public void setChangeCursor(long cursor) { changeCursor.set(cursor); }

    /** 成功发送一个目标通知。 */
    public void targetSent() { targetsSent.increment(); }
    /** 下行流尚未可写，本次不发送并等待下一轮。 */
    public void targetSendDeferred() { targetSendsDeferred.increment(); }
    /** 目标通知写入失败，连接将被关闭。 */
    public void targetSendFailed() { targetSendFailures.increment(); }
    /** 分发队列已满，连接留待下一轮轮询重试。 */
    public void dispatchRejected() { dispatchRejected.increment(); }
    /** 记录一次变更驱动的通知抖动；延迟值同时进入分布用于观察打散窗口。 */
    public void notificationJittered(long delayMillis) {
        notificationsJittered.increment();
        if (delayMillis > 0) notificationJitter.record(delayMillis);
    }

    /** 记录一轮轮询耗时与结果；成功时刷新心跳时间戳。 */
    public void pollFinished(long nanos, boolean success) {
        pollRuns.increment();
        pollTimer.record(nanos, TimeUnit.NANOSECONDS);
        if (success) lastPollTimestamp.set(System.currentTimeMillis() / 1000L);
        else pollFailures.increment();
    }

    /** 累计本轮消费的变更行数。 */
    public void changesConsumed(int count) { if (count > 0) changesConsumed.increment(count); }
    /** 增量变更扫描异常计数。 */
    public void changeScanFailed() { changeScanFailures.increment(); }
    /** 全量核对执行计数与时间更新。 */
    public void reconcile() {
        reconciles.increment();
        lastReconcileTimestamp.set(System.currentTimeMillis() / 1000L);
    }

    /** 目标计划缓存命中。 */
    public void planCacheHit() { planCacheHits.increment(); }
    /** 目标计划缓存未命中。 */
    public void planCacheMiss() { planCacheMisses.increment(); }
    /** 目标计划加载成功并记录加载耗时。 */
    public void planCacheLoaded(long nanos) {
        planCacheLoads.increment();
        planLoadTimer.record(nanos, TimeUnit.NANOSECONDS);
    }
    /** 目标计划加载失败。 */
    public void planCacheLoadFailed() { planCacheLoadFailures.increment(); }
    /** 主动失效计划缓存条目。 */
    public void planCacheInvalidated(int count) { if (count > 0) planCacheInvalidations.increment(count); }
    /** 更新缓存条目数仪表。 */
    public void setPlanCacheEntries(long entries) { planCacheEntries.set(entries); }

    /** 请求开始拉取快照。 */
    public void snapshotFetchStarted() { snapshotFetches.increment(); }
    /** 快照拉取成功，记录耗时和内容大小。 */
    public void snapshotFetchSucceeded(long bytes, long nanos) {
        snapshotBytes.record(bytes);
        snapshotFetchTimer.record(nanos, TimeUnit.NANOSECONDS);
    }
    /** 快照拉取失败，记录失败次数和耗时。 */
    public void snapshotFetchFailed(long nanos) {
        snapshotFetchFailures.increment();
        snapshotFetchTimer.record(nanos, TimeUnit.NANOSECONDS);
    }
    /** 通知目标已过期，拒绝按旧目标拉取。 */
    public void snapshotTargetMismatch() { snapshotTargetMismatches.increment(); }
    /** 客户端请求已撤销配置集的正文，服务端以 FAILED_PRECONDITION 拒绝。 */
    public void snapshotRevoked() { snapshotRevokedRequests.increment(); }
    /** GetSnapshot 响应已请求启用 Gzip 压缩，gRPC 会按客户端声明的编码能力实际决定是否压缩。 */
    public void snapshotCompressed() { snapshotCompressions.increment(); }
    /** GetSnapshot 响应保持未压缩，用于观察压缩阈值和客户端兼容性分布。 */
    public void snapshotCompressionBypassed() { snapshotCompressionBypasses.increment(); }

    /** 快照正文缓存命中。 */
    public void snapshotCacheHit() { snapshotCacheHits.increment(); }
    /** 快照正文缓存未命中并进入数据库加载。 */
    public void snapshotCacheMiss() { snapshotCacheMisses.increment(); }
    /** 并发请求合并等待同一版本的加载结果。 */
    public void snapshotCacheJoined() { snapshotCacheJoined.increment(); }
    /** 记录一次快照正文成功加载的耗时和字节数。 */
    public void snapshotCacheLoaded(long bytes, long nanos) {
        snapshotCacheLoads.increment();
        snapshotCacheLoadTimer.record(nanos, TimeUnit.NANOSECONDS);
    }
    /** 快照正文数据库加载失败。 */
    public void snapshotCacheLoadFailed() { snapshotCacheLoadFailures.increment(); }
    /** 缓存因过期或容量淘汰一个条目。 */
    public void snapshotCacheEvicted() { snapshotCacheEvictions.increment(); }
    /** 单条正文超过缓存字节上限而跳过缓存。 */
    public void snapshotCacheSkipped() { snapshotCacheSkips.increment(); }
    /** 更新快照正文缓存当前条目数与占用字节数。 */
    public void snapshotCacheState(long entries, long bytes) {
        snapshotCacheEntries.set(Math.max(0L, entries));
        snapshotCacheBytes.set(Math.max(0L, bytes));
    }

    /** 报告格式或持久化失败。 */
    public void reportRejected() { reportRejected.increment(); }
    /** 异步持久化队列已满，报告留待下一次心跳重试。 */
    public void reportQueueRejected() { reportQueueRejected.increment(); }
    /** 未持久化的旧报告被新报告覆盖合并。 */
    public void reportCoalesced() { reportCoalesced.increment(); }
    /** 异步持久化实例报告失败。 */
    public void reportPersistFailed() { reportPersistFailures.increment(); }
    /** 报告进入实例状态服务。 */
    public void reportReceived() { reportReceived.increment(); }
    /** 一条订阅报告成功写入状态表。 */
    public void reportAccepted() { reportAccepted.increment(); }
    /** 业务状态未变化，心跳仅刷新 seen 与 seq。 */
    public void reportHeartbeat() { reportHeartbeats.increment(); }
    /** 业务状态发生变化，心跳执行完整 upsert。 */
    public void reportStateChanged() { reportStateChanges.increment(); }
    /** 分发节点在内存中吸收一条稳态心跳，等待周期批量刷库。 */
    public void heartbeatAggregated() { heartbeatAggregated.increment(); }
    /** 稳态心跳批量刷新成功，累计提交的报告数。 */
    public void heartbeatFlushed(int count) { if (count > 0) heartbeatFlushed.increment(count); }
    /** 稳态心跳批量刷新失败，下一周期继续重试。 */
    public void heartbeatFlushFailed() { heartbeatFlushFailures.increment(); }
    /** 稳态心跳批量刷新任务被拒绝调度。 */
    public void heartbeatFlushRejected() { heartbeatFlushRejected.increment(); }
    /** 事务提交后发布一条跨节点分发事件。 */
    public void eventSyncPublished() { eventSyncPublished.increment(); }
    /** 跨节点分发事件投递任务被拒绝，后续由数据库轮询兜底。 */
    public void eventSyncDropped() { eventSyncDropped.increment(); }
    /** 跨节点分发事件批量丢弃。 */
    public void eventSyncDropped(int count) { if (count > 0) eventSyncDropped.increment(count); }
    /** 跨节点分发事件成功投递到一个对端节点。 */
    public void eventSyncDelivered() { eventSyncDelivered.increment(); }
    /** 跨节点分发事件投递到一个对端节点失败。 */
    public void eventSyncFailed() { eventSyncFailed.increment(); }
    /** 本节点收到一条跨节点分发事件。 */
    public void eventSyncReceived() { eventSyncReceived.increment(); }
    /** 本节点收到并成功唤醒本地订阅。 */
    public void eventSyncApplied() { eventSyncApplied.increment(); }
    /** 本节点收到重复事件并跳过总线发布。 */
    public void eventSyncDuplicate() { eventSyncDuplicate.increment(); }
    /** 跨节点分发事件因超过可投递年龄被丢弃。 */
    public void eventSyncExpired() { eventSyncExpired.increment(); }
    /** 对端事件通道生成一次重同步提示。 */
    public void eventSyncResync() { eventSyncResync.increment(); }
    /** 分发节点成功认领并下发一条手动通知重推请求。 */
    public void notifyRetryClaimed() { notifyRetriesClaimed.increment(); }
    /** 一条或多条待消费重推请求因超过有效期被标记过期。 */
    public void notifyRetriesExpired(int count) { if (count > 0) notifyRetriesExpired.increment(count); }
    /** 共享 IP 的在线地址仍在续期窗口内，本次心跳未重复写 subscription_ip。 */
    public void presenceTouchSkipped() { presenceTouchesSkipped.increment(); }
    /** 过期实例离线扫描完成一个非空批次。 */
    public void instanceScanBatch() { instanceScanBatches.increment(); }
    /** 过期实例离线扫描成功将一批地址从在线置为离线。 */
    public void instanceScanOffline(int count) { if (count > 0) instanceScanOffline.increment(count); }
    /** 过期实例离线扫描达到单轮批次数上限，可能仍有积压待下一轮处理。 */
    public void instanceScanTruncated() { instanceScanTruncated.increment(); }
    /** 过期实例离线扫描发生异常。 */
    public void instanceScanFailed() { instanceScanFailures.increment(); }
    /** Watch 关闭后开始执行一次快速下线任务。 */
    public void presenceDisconnectAttempted() { presenceDisconnects.increment(); }
    /** 快速下线成功把一批地址从在线置为离线。 */
    public void presenceDisconnectOffline(int count) { if (count > 0) presenceDisconnectOffline.increment(count); }
    /** 快速下线检查后仍有其他活跃会话，保留地址在线。 */
    public void presenceDisconnectSkipped(int count) { if (count > 0) presenceDisconnectSkipped.increment(count); }
    /** 快速下线任务执行失败。 */
    public void presenceDisconnectFailed() { presenceDisconnectFailures.increment(); }
    /** 快速下线队列已满，任务被拒绝执行。 */
    public void presenceDisconnectRejected() { presenceDisconnectRejected.increment(); }
    /** 序号未前进，跳过重复或过期报告。 */
    public void reportDuplicate() { reportDuplicates.increment(); }
    /** 站点代次不一致，跳过旧代次报告。 */
    public void reportStaleGeneration() { reportStaleGenerations.increment(); }
    /** Watch 会话 open 任务未能进入异步执行队列。 */
    public void watchSessionOpenRejected() { watchSessionOpenRejected.increment(); }
    /** Watch 会话 open 写入数据库失败。 */
    public void watchSessionOpenFailed() { watchSessionOpenFailures.increment(); }
    /** Watch 会话 close 任务未能进入异步执行队列。 */
    public void watchSessionCloseRejected() { watchSessionCloseRejected.increment(); }
    /** Watch 会话 close 写入数据库失败。 */
    public void watchSessionCloseFailed() { watchSessionCloseFailures.increment(); }
    /** Watch 会话最近上报时间刷新失败。 */
    public void watchSessionReportFailed() { watchSessionReportFailures.increment(); }
    /** Watch 会话扫描将一批异常在线会话收敛为 STALE。 */
    public void watchSessionStaleClosed(int count) { if (count > 0) watchSessionScanStale.increment(count); }
    /** Watch 会话异常扫描失败。 */
    public void watchSessionScanFailed() { watchSessionScanFailures.increment(); }
    /** Watch 会话保留期清理删除一批已关闭行。 */
    public void watchSessionPurged(int count) { if (count > 0) watchSessionCleanupPurged.increment(count); }
    /** Watch 会话保留期清理失败。 */
    public void watchSessionCleanupFailed() { watchSessionCleanupFailures.increment(); }

    /** 标记分发轮询调度已启动并记录启动时间，用于节点健康检查的分发宽限窗口。 */
    public void distributionStarted() {
        distributionStartedAt.set(System.currentTimeMillis() / 1000L);
        distributionActive.set(true);
    }
    /** 标记分发轮询调度已停止，健康检查不再判定该节点的分发状态。 */
    public void distributionStopped() { distributionActive.set(false); }
    /** 当前进程是否正在运行分发轮询调度。 */
    public boolean isDistributionActive() { return distributionActive.get(); }
    /** 分发调度启动时间，单位为秒。 */
    public long distributionStartedAtSeconds() { return distributionStartedAt.get(); }
    /** 最近一次成功轮询时间，单位为秒；尚未成功时为 0。 */
    public long lastPollTimestampSeconds() { return lastPollTimestamp.get(); }

    /** 标记副本进入复制跟随状态；仅首次进入时记录启动时间，避免每轮同步重置宽限起点。 */
    public void replicationStarted() {
        if (replicationActive.compareAndSet(false, true)) {
            replicationStartedAt.set(System.currentTimeMillis() / 1000L);
            // 重新进入复制跟随状态代表新一轮连续失败统计，避免沿用停机前的旧失败计数。
            replicationConsecutiveFailures.set(0L);
        }
    }
    /** 标记副本已停止复制跟随（封写、提升为主站或停机），健康检查跳过复制判定。 */
    public void replicationStopped() { replicationActive.set(false); }
    /** 当前进程是否处于副本复制跟随状态。 */
    public boolean isReplicationActive() { return replicationActive.get(); }
    /** 副本进入复制跟随状态的时间，单位为秒。 */
    public long replicationStartedAtSeconds() { return replicationStartedAt.get(); }
    /** 最近一次副本同步成功时间，单位为秒；尚未成功时为 0。 */
    public long replicationLastSyncTimestampSeconds() { return replicationLastSyncTimestamp.get(); }

    /** 副本同步成功，更新落后量、待确认数和同步时间。 */
    public void replicationSyncSucceeded(long lag, long pending, long nanos) {
        replicationSyncs.increment();
        replicationSyncTimer.record(nanos, TimeUnit.NANOSECONDS);
        replicationLag.set(Math.max(0L, lag));
        replicationPendingReceipts.set(Math.max(0L, pending));
        replicationLastSyncTimestamp.set(System.currentTimeMillis() / 1000L);
        replicationConsecutiveFailures.set(0L);
    }
    /** 副本同步失败：累计失败轮次、连续失败数并记录最近失败时间。 */
    public void replicationSyncFailed(long nanos) {
        replicationSyncFailures.increment();
        replicationSyncTimer.record(nanos, TimeUnit.NANOSECONDS);
        replicationConsecutiveFailures.incrementAndGet();
        replicationLastFailureTimestamp.set(System.currentTimeMillis() / 1000L);
    }
    /** 凭证文件重载成功，累计成功次数并刷新最近成功时间。 */
    public void authReloadSucceeded() {
        authReloadsSucceeded.increment();
        authReloadLastSuccessTimestamp.set(System.currentTimeMillis() / 1000L);
    }
    /** 凭证文件重载失败，累计失败次数并刷新最近失败时间。 */
    public void authReloadFailed() {
        authReloadsFailed.increment();
        authReloadLastFailureTimestamp.set(System.currentTimeMillis() / 1000L);
    }
    /** 副本重放一条发布命令。 */
    public void replicationEventReplayed() { replicationEventsReplayed.increment(); }
    /** 副本发送一条交付回执。 */
    public void replicationReceiptSent() { replicationReceipts.increment(); }
    /** 副本发送回执失败。 */
    public void replicationReceiptFailed() { replicationReceiptFailures.increment(); }
    /** 主站确认一条交付回执。 */
    public void replicationReceiptConfirmed() { replicationReceiptsConfirmed.increment(); }

    /** 按保留期清理的 target_change 行数。 */
    public void changesPurged(int count) { if (count > 0) changesPurged.increment(count); }
    /** target_change 保留期清理任务失败。 */
    public void changePurgeFailed() { changePurgeFailures.increment(); }

    /** 创建统一命名风格的计数器。 */
    private static Counter counter(MeterRegistry registry, String name, String description) {
        return Counter.builder(name).description(description).register(registry);
    }

    /** 创建统一命名风格的计时器。 */
    private static Timer timer(MeterRegistry registry, String name, String description) {
        return Timer.builder(name).description(description).register(registry);
    }

    /** 绑定原子值仪表；Spring 容器持有本对象强引用，仪表不会被垃圾回收。 */
    private static void gauge(MeterRegistry registry, String name, String description, AtomicLong value) {
        Gauge.builder(name, value, AtomicLong::get).description(description).register(registry);
    }
}
