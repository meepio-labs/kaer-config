# Kaer 可观测性采集与告警示例

本目录提供 Kaer 节点指标的 Prometheus 抓取配置、告警规则和 Grafana 大盘示例，配合服务端内置的 /internal/health* 与 /internal/metrics 端点使用。

## 端点与配置

| 端点 | 用途 | 默认鉴权 | 说明 |
| --- | --- | --- | --- |
| GET /internal/health/live | 存活检查 | 无 | 进程可响应即返回 200，不访问数据库或其它依赖 |
| GET /internal/health/ready | 就绪检查 | 无 | 检查数据库、已启用的分发轮询和副本复制；全部正常返回 200，否则返回 503，响应体保留 checks 分项 |
| GET /internal/health | 聚合健康检查 | 无 | 与 /internal/health/ready 一致 |
| GET /internal/metrics | Prometheus 文本指标 | 管理员 Bearer | 默认 kaer.metrics.require-auth=true，复用 kaer.admins 中的任一条目 |

相关服务端配置：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| kaer.node.role | 空 | 控制面为 control、分发面为 distributor、一体化节点为 server；非空时作为公共标签 kaer_role 写入全部指标 |
| kaer.health.enabled | true | 关闭后健康检查端点返回 404 |
| kaer.health.require-auth | false | 设为 true 后健康检查同样要求管理员 Bearer 凭证 |
| kaer.health.db-timeout-ms | 1000 | 单次数据库就绪探测等待上限 |
| kaer.health.distribution-max-stale-ms | 30000 | 分发节点最近一次成功轮询的最大允许间隔 |
| kaer.health.replication-max-stale-ms | 30000 | 副本节点最近一次成功复制的最大允许间隔 |
| kaer.metrics.enabled | true | 关闭后指标端点返回 404 |
| kaer.metrics.require-auth | true | 仅在受控内网或采集器无法携带凭证时关闭 |
| kaer.auth.file | 空 | 可选的凭证 Properties 文件；配置后与内联凭证共同构成授权快照，文件缺失或非法会阻止启动 |
| kaer.auth.reload-ms | 5000 | 凭证文件热加载检查间隔；设为 0 时仅在启动或手动调用 `Access.reload()` 时加载 |
| kaer.node.id | 规范化主机名 | Watch 会话目录使用的节点标识，显式配置时校验字符与长度 |
| kaer.watch-session.active-seconds | 90 | 会话最近活跃窗口，不得低于 30 秒；超过窗口的在线会话由分发面收敛为 STALE |
| kaer.watch-session.retention-days | 30 | 已关闭会话保留天数，必须大于活跃窗口 |
| kaer.watch-session.scan-ms | 5000 | 分发面扫描 STALE 会话的周期 |
| kaer.watch-session.scan-initial-delay-ms | 5000 | 首次 STALE 扫描延迟 |
| kaer.watch-session.cleanup-delay-ms | 60000 | 已关闭会话保留期清理周期 |

> server.address 默认是 127.0.0.1。若 Prometheus 从其它主机抓取，需要把节点 HTTP 地址配置为可访问的网卡地址或使用 sidecar/端口转发，并同时评估管理端口的访问控制。

## 文件说明

- prometheus.yml：分别抓取控制面（默认 8080）与分发面（默认 8081）的 /internal/metrics，并加载 alerts.yml。
- alerts.yml：节点不可达、分发轮询过期/失败、队列积压、目标通知失败、凭证吊销突增、凭证热加载失败、实例报告持久化失败、Watch 会话目录写入与维护失败、跨机房复制落后与连续失败、JVM 堆与 HikariCP 连接池告警示例。
- grafana-dashboard.json：Grafana 大盘，覆盖连接与订阅（含吊销速率）、分发队列、轮询/快照耗时（含凭证热加载失败）、压缩、缓存、实例上报、Watch 会话目录、复制（含连续失败）、HikariCP 与 JVM 指标。

## 使用步骤

1. 将 kaer.admins 中任一条目的令牌写入采集器可读文件，并限制权限：

    printf '%s' '<admin-token>' > /etc/prometheus/kaer-admin-token
    chmod 600 /etc/prometheus/kaer-admin-token

2. 按实际节点地址修改 prometheus.yml 中的 targets 和 credentials_file。Prometheus 配置文件中 rule_files 使用相对路径时，以 prometheus.yml 所在目录解析。
3. 重载 Prometheus 后，在 Prometheus 的 Targets 页面确认 kaer-control 与 kaer-distributor 均为 UP。
4. 在 Grafana 中导入 grafana-dashboard.json，选择对应的 Prometheus 数据源；页面顶部可按 kaer_role 过滤控制面、分发面或一体化节点。
5. 容器编排场景可将 /internal/health/live 配置为 livenessProbe，将 /internal/health/ready 配置为 readinessProbe。默认探针无需凭证，响应不包含异常消息或连接串。

## 告警规则说明

- 告警使用指标公共标签 kaer_role 区分节点职责；控制面没有分发调度、主站没有复制跟随时检查项不会触发误报。
- KaerNodeDown 依赖 Prometheus 的 up 指标，抓取失败即触发。
- 分发与复制鲜度告警分别依据最近一次成功轮询/同步时间戳，默认阈值 30 秒/60 秒，与节点健康检查的 kaer.health.*-max-stale-ms 可独立调整。
- 队列积压、失败计数等阈值是示例值，生产上线前请结合在线连接规模、发布频率和压测结果校准。
- JVM 堆使用率、HikariCP 等待连接与连接超时告警依赖本批次新增的运行时指标和连接池指标。
- 凭证吊销告警依据 `kaer_distribution_watches_revoked_total` 突增，适合发现误删令牌或批量强制下线；凭证热加载失败告警依据 `kaer_auth_reloads_failed_total`，失败期间服务会保留上一份有效凭证快照，但需要尽快修复文件内容或权限。
- 跨机房复制连续失败告警同时参考 `kaer_replication_consecutive_failures` 与 `kaer_replication_last_failure_timestamp_seconds`，前者反映连续失败轮次，后者避免长期失败后计数波动被漏判。
- Watch 会话目录告警依据 `kaer_watch_session_open_failures_total`、`close_failures_total`、`report_failures_total`、`scan_failures_total`、`cleanup_failures_total` 与队列拒绝计数，任一增长即提示会话目录写入或维护受阻；`watch_session` 仅用于追踪连接生命周期，实例在线判定仍由 `instance_report` 承担。
