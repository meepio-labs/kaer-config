# Kaer Config · 卡尔配置中心

Java 配置发布与订阅服务。SDK 默认通过显式 IP 或域名直连，使用 gRPC 双向订阅流接收目标版本，一元 RPC 拉取快照。一个进程可订阅多份配置。可选加载独立的注册中心发现插件（已内置 Weaver 适配器），Kaer 分发面也可自动注册到 Weaver。

## 构建和运行

使用完整 JDK 8 和 Maven 3.8+。先用 `mvn -v` 确认 Maven 使用的 JDK。Spring Boot 基线为 2.7.18，编译目标为 Java 8。仓库包含协议生成源码，普通构建无需安装 protoc。

```sh
mvn clean install
export KAER_ADMIN_SECRET="$(openssl rand -hex 24)"
export KAER_CLIENT_SECRET="$(openssl rand -hex 24)"
export KAER_ADMINS="local/demo/dev=${KAER_ADMIN_SECRET}"
export KAER_CLIENTS="local/demo/dev=${KAER_CLIENT_SECRET}"
java -jar kaer-server/target/kaer-server-0.2.0.jar
```

## 发布

推送 `v*` tag 时，`.github/workflows/release.yml` 会使用 JDK 8 执行 `mvn -B clean verify -Dsurefire.rerunFailingTestsCount=2`，收集各模块 jar 并创建同名 GitHub Release。
在 Actions 页面手动触发 `release` workflow 并选择 `publish=maven-github`，可将 Java 模块（排除 `kaer-native-demo`）部署到 GitHub Packages（`https://maven.pkg.github.com/meepio-labs/kaer-config`）。

独立 Vue 控制台入口为 `http://127.0.0.1:5173/`，Server 管理 API 为 `http://127.0.0.1:8080/api/data-sets`，gRPC 为 `127.0.0.1:9080`，默认 H2 数据库位于启动目录的 `data/`。在管理页面输入当前 shell 中 KAER_ADMIN_SECRET 的值，新建配置集 `order`，添加 STRING 字段 `timeout`，值填 `3s`，计划修订填 0，首次全量发布。每个字段可选择 STRING、JSON、XML 或 YAML。值按文本存储，控制台在编辑和提交时校验格式，服务端在提交草稿及发布时复核。既有 Properties 请求仍可使用 content，字段编辑接口使用 fields，二者互斥。旧快照的字段默认显示为 STRING。

管理令牌可授权一个或多个 `租户/应用/环境`，同一范围可配置多枚独立管理令牌，条目以逗号分隔。需要把控制台操作人写入发布记录时，可使用 `租户/应用/环境/操作人=令牌` 形式；同一范围多枚令牌分别配置展示名后，系统会按当前请求的工作空间选择对应操作人。发布命令支持基线修订检查、幂等、稳定分桶灰度、扩量、暂停、恢复和历史回滚。开启 `kaer.approval-required=true` 后，通过页面提交审批，另一枚同范围管理令牌查看内容并批准执行。此模式以凭据区分审批者；个人身份与企业目录集成见设计文档。

## 凭证热加载与在线吊销

管理端、客户端和复制凭证既可以继续通过 `kaer.admins`、`kaer.clients`、`kaer.peers` 内联配置，也可以放入独立的 Properties 文件并通过 `kaer.auth.file` 引用。配置了文件时，`kaer.auth.reload-ms`（默认 5000 毫秒）会定时检查文件变化，也可以通过重启或调用 `Access.reload()` 手动触发；设为 0 时只保留启动加载。文件中的完整键（`kaer.clients`）优先于短键（`clients`），值为空白时回退到内联配置。

```properties
# 凭证文件示例：权限建议限制为 600
kaer.admins=local/demo/dev/ops=管理端令牌至少16位
kaer.clients=local/demo/dev=客户端令牌至少16位
kaer.peers=local/demo/dev=复制令牌至少16位
```

凭证轮换流程：

1. 先为客户端增加新令牌并保留旧令牌，等待目标实例通过新令牌建连并确认生效。
2. 从凭证文件删除旧令牌或修改其授权范围；分发节点会按连接建流时的令牌摘要匹配在线 Watch，立即以 `UNAUTHENTICATED` 关闭旧连接，并累计 `kaer.distribution.watches.revoked`。
3. 客户端使用新令牌自动重连；控制面、分发面和一体化节点各自读取自己的 `kaer.auth.file`，拆分部署时需同步分发同一份文件或使用共享配置渠道。

文件解析或校验失败时保留上一份有效快照，不会把在线服务切到半成品凭证；相同失败内容只累计一次 `kaer.auth.reloads.failed` 并记录日志，日志不包含令牌明文。管理员与复制令牌变化在请求鉴权时即生效，不主动断开客户端 Watch；客户端令牌被删除、或同一令牌的授权范围发生变化时才会触发在线吊销。凭证文件值仅在文件缺少条目或显式留空时回退内联配置，因此轮换以文件为准即可。

## 拆分服务启动（控制面 + 分发面）

`kaer-server` 保留为一体化启动入口，适合本机单进程调试。生产或独立扩容时，可分别启动控制面和分发面：

| 进程 | 启动类 | 可执行包 | 默认端口 | 职责 |
| --- | --- | --- | --- | --- |
| 控制面 | `meepio.kaer.control.KaerControlApplication` | `kaer-control/target/kaer-control-0.2.0-exec.jar` | HTTP `8080` | 管理 API、草稿审批、发布/回滚、复制与实例查询 |
| 分发面 | `meepio.kaer.distributor.KaerDistributorApplication` | `kaer-distributor/target/kaer-distributor-0.2.0-exec.jar` | gRPC `9080`，HTTP `8081` | 客户端 `Watch` / `GetSnapshot`、目标缓存、实例上报与在线状态维护 |

拆分部署时两个进程必须连接同一个 MySQL 库，并配置相同的 `kaer.admins`、`kaer.clients` 与复制凭证；推荐统一指向同一份 `kaer.auth.file` 便于轮换。两个进程各自暴露 `GET /internal/metrics`，控制面默认在 `8080`，分发面默认在 `8081`，采集器需要分别抓取。两个进程同时提供 `/internal/health/live` 与 `/internal/health/ready` 健康检查，仓库 `config/observability` 目录提供 Prometheus 抓取配置、告警规则和 Grafana 大盘示例。`kaer-console` 仍只反向代理控制面的 `8080`，客户端仍直连分发面的 `9080`（或后续注册中心发现返回的地址）。

### 跨节点事件同步（可选）

拆分部署时控制面提交发布事务后只写入权威库，分发面默认依赖增量轮询感知变化。为缩短跨节点通知延迟，可以开启内部 HTTP 事件同步，让控制面在事务提交后主动唤醒其它分发节点：

```properties
# 控制面：事务提交后把事件推给所有分发节点
kaer.distribution.event-sync.enabled=true
kaer.distribution.event-sync.token=change-me
kaer.distribution.event-sync.peers=http://dist-a:8081,http://dist-b:8081

# 分发面：接收事件并唤醒本机订阅
kaer.distribution.event-sync.enabled=true
kaer.distribution.event-sync.token=change-me
```

- 默认关闭。关闭时不创建投递线程池，接收端点 `POST /internal/distribution/events` 返回 404，行为与未引入该特性一致。
- 事件在数据库事务提交后发布，发送端先发布本机事件总线，再按对端独立有界队列串行投递，不阻塞发布事务；接收方只做计划缓存失效和订阅唤醒，不访问数据库、不直接写 gRPC。
- 投递以显式 ACK 为准：HTTP 2xx 且 `accepted=true` 且 `eventId` 匹配才算成功；失败按指数退避加随机抖动重试，可通过 `retry-max-attempts`（默认 4）、`retry-base-ms`（200）和 `retry-max-ms`（5000）调整；400/401/403/405 不重试，404/408/429/5xx 及传输错误重试。
- 每个事件带唯一 `eventId`，接收端按 `source + eventId` 做有界 TTL 去重，重复投递只返回 `accepted=true`、`duplicate=true`，不会再次唤醒本机订阅；旧版无 `eventId` 的事件保持兼容不去重。
- 事件超过 `event-ttl-ms`（默认 30000）、对端队列满或重试耗尽时，发送端丢弃当前事件并标记通道需要重同步；下一条事件会携带 `resync=true`，通道空闲时发送 `scope="*"`、`dataSetId="*"` 的重同步探针。接收端收到后全量失效目标计划缓存并标记全部在线订阅待刷新，数据库增量轮询和全量核对始终兜底。
- 接收端要求请求头 `X-Kaer-Event-Token` 匹配共享令牌，错误或缺失返回 401；分发面 HTTP 端口应只在内网暴露或置于 mTLS 之后。
- 对端地址可静态配置，也可注册 `DistributionPeerDirectory` 扩展动态发现（例如后续接入自研注册中心）；目录结果按 `directory-refresh-ms`（默认 5000）缓存，返回空列表表示当前没有对端，返回 null、抛异常或仅含非法地址时回退静态 peers。
- 对端失败、队列满或事件丢失不影响正确性，分发面仍由 `target_change` 增量轮询和滚动全量核对追平；事件只是提前唤醒的优化。
- 一体化 `kaer-server` 启用事件同步时无需配置 peers，进程内事件总线会立即唤醒本机订阅。
- 相关配置：`kaer.distribution.event-sync.node-id`（默认主机名）、`connect-timeout-ms`（500）、`request-timeout-ms`（1000）、`threads`（2）、`queue-capacity`（1024）、`dedup-ttl-ms`（300000）、`dedup-capacity`（10000）。
- 相关指标：`kaer.distribution.event.sync.published/delivered/failed/dropped/received/applied/duplicate/expired/resync`，均为低基数计数器。

本机 H2 文件模式只建议用于一体化 `kaer-server`，不要让控制面和分发面两个进程同时打开同一个 H2 文件。两个独立进程各自启动示例如下：

```sh
java -jar kaer-control/target/kaer-control-0.2.0-exec.jar --spring.profiles.active=mysql --spring.sql.init.mode=never
java -jar kaer-distributor/target/kaer-distributor-0.2.0-exec.jar --spring.profiles.active=mysql --spring.sql.init.mode=never
```

## 健康检查与监控

服务端内置轻量健康检查与 Prometheus 指标，无需额外引入 Actuator。

| 端点 | 默认鉴权 | 说明 |
| --- | --- | --- |
| `GET /internal/health/live` | 无 | 存活检查。进程能够响应请求即返回 200，不访问数据库、复制链路或其它外部依赖。 |
| `GET /internal/health/ready` | 无 | 就绪检查。检查数据库连通性，以及本节点实际启用的分发轮询和副本复制是否在有效时间窗内成功运行；全部正常返回 200，否则返回 503，响应体保留 `checks` 分项。 |
| `GET /internal/health` | 无 | 与 `/internal/health/ready` 等价的聚合入口。 |
| `GET /internal/metrics` | 管理员 Bearer | 标准 Prometheus 文本格式，复用 `kaer.admins` 中的管理令牌。 |

控制面不启用分发和复制检查，分发面启用分发鲜度检查，副本节点启用复制鲜度检查，主站或已提升节点跳过复制检查。数据库探测在独立线程执行并受 `kaer.health.db-timeout-ms` 限制，同一时刻最多一个在途探测，探针不会在数据库异常时堆积。响应只返回状态与时间差，不携带异常消息或连接信息。

可观测性相关配置：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `kaer.node.role` | 空 | 控制面为 `control`、分发面为 `distributor`、一体化节点为 `server`；非空时作为公共标签 `kaer_role` 写入全部指标。 |
| `kaer.health.enabled` | `true` | 关闭后三个健康检查端点均返回 404。 |
| `kaer.health.require-auth` | `false` | 设为 `true` 后健康检查同样要求管理员 Bearer 凭证，适合不希望在管理端口暴露探针的部署。 |
| `kaer.health.db-timeout-ms` | `1000` | 单次数据库就绪探测等待上限（毫秒）。 |
| `kaer.health.distribution-max-stale-ms` | `30000` | 分发节点最近一次成功轮询距当前的最大允许间隔。 |
| `kaer.health.replication-max-stale-ms` | `30000` | 副本节点最近一次成功复制距当前的最大允许间隔。 |
| `kaer.metrics.enabled` | `true` | 关闭后指标端点返回 404。 |
| `kaer.metrics.require-auth` | `true` | 仅在受控内网或采集器无法携带凭证时关闭。 |

指标除业务链路指标外，还绑定 JVM 类加载、编译、GC、堆压力、内存、线程、CPU、运行时长和 HikariCP 连接池指标（active、idle、pending、acquire、usage、timeout 等），并暴露 `kaer.distribution.active`、`kaer.replication.active` 两个 0/1 状态仪表，供告警区分节点职责，避免控制面或主站因未运行对应后台任务而误报。

仓库 `config/observability` 提供可直接改造的采集模板：

- `prometheus.yml`：分别抓取控制面与分发面，并加载告警规则。
- `alerts.yml`：节点不可达、分发轮询过期或失败、队列积压、目标通知失败、跨节点事件同步失败或丢弃、凭证吊销突增、凭证热加载失败、实例上报持久化失败、Watch 会话目录写入与维护失败、跨机房复制落后与连续失败、JVM 堆与 HikariCP 连接池告警示例。
- `grafana-dashboard.json`：覆盖连接与订阅、分发队列、轮询与快照耗时、压缩、缓存、跨节点事件同步、实例上报、Watch 会话目录、复制、连接池与 JVM 的 Grafana 大盘。
- `README.md`：令牌文件、抓取地址与容器探针配置说明。

`server.address` 默认是 `127.0.0.1`。若 Prometheus 从其它主机抓取，需要把节点 HTTP 地址配置为可访问的网卡地址，或在同机部署 sidecar，并同时评估管理端口的访问控制。

## 本机 MySQL 调试入口

本机 IDEA Server 运行配置关闭了自动建表。已有 MySQL 库升级到当前版本时，请先在目标库依次执行 `kaer-storage/src/main/resources/migrations/mysql-add-field-edit.sql`、`mysql-add-publication-operator.sql`、`mysql-add-target-change.sql`、`mysql-add-target-change-scope-index.sql`、`mysql-add-config-revoke.sql`、`mysql-add-instance-connected.sql` 和 `mysql-add-watch-session.sql`。缺少 `field_edit` 表会导致工作台加载配置列表时返回 HTTP 500；缺少 `publication.operator` 或 `target_change` 表会导致发布与增量分发失败；缺少 `target_change(scope,id)` 索引不影响功能，但分发节点按活跃工作空间过滤变更时会退化为扫描更多无关行；`config_set.revoked` 与 `delivery_plan.revoked` 用于承载配置集撤销墓碑，缺少这两列会导致撤销发布、分发和复制失败；`instance_report.connected` 标记实例会话是否仍由有效 Watch 连接持有，缺少该列会导致实例上报与快速下线写入失败；缺少 `watch_session` 表会导致 Watch 会话目录写入与查询失败。也可以在首次启动时设置 `kaer.storage.migrate=true`，由 `SchemaMigrationRunner` 按 `migrations/V*_{mysql|h2}.sql` 的版本顺序执行尚未应用的脚本（当前包含 V1～V7，其中 V5 新增 `revoked` 字段，V6 新增 `instance_report.connected`，V7 新增 `watch_session` 会话目录表）；默认关闭，避免生产环境未经确认自动改表。


每个终端先进入工程根目录。以下命令使用已创建的本机调试凭据文件。Java 启动可使用 JDK 8。

1. 一体化 Server 入口为 `meepio.kaer.server.KaerServer`，适合只启动一个 Java 进程调试全部功能。执行 `source .local-debug.env`，再执行 `java -jar kaer-server/target/kaer-server-0.2.0.jar --spring.profiles.active=mysql --spring.sql.init.mode=never`。HTTP 管理端口 8080，gRPC 端口 9080。
2. 拆分调试时可分别以 `meepio.kaer.control.KaerControlApplication` 和 `meepio.kaer.distributor.KaerDistributorApplication` 启动控制面与分发面，或分别运行上述 `-exec.jar`。控制面占用 8080，分发面占用 gRPC 9080 与 HTTP 8081；两者需指向同一 MySQL 库。
3. 控制台 Java 入口为 `meepio.kaer.console.KaerConsole`。IDEA 重新加载根 Maven 工程后直接运行 main，或执行 `java -jar kaer-console/target/kaer-console-0.2.0.jar`。打开 `http://127.0.0.1:5173/`，使用 KAER_ADMIN_SECRET 登录。Java 默认将 /api 转发到本机 8080，可用 KAER_API_ORIGIN 覆盖。Vue 编译产物随模块保存，日常 Java 启动无需 Node。修改 Vue 后，在 kaer-console 下执行 `npm ci && npm run build` 更新 src/main/resources/static，再重新构建 Java 模块。需要前端热更新时也可单独运行 `npm run dev`，同一时间只启动一个 5173 服务。
4. 调试客户端入口为 `meepio.kaer.demo.DebugClient`。在另一个终端执行 `source .local-debug.env` 和 `java -jar kaer-debug-client/target/kaer-debug-client-0.2.0.jar`。首次使用新的数据库时，先从控制台发布 order 配置集。已准备的 kaer_debug 库含有该配置集。

## 普通 Java 原生 Demo

在 IDEA 重新加载 Maven 工程，运行 `kaer-native-demo` 模块的 `meepio.kaer.demo.NativeClientDemo.main`。该模块只依赖 `kaer-client`。运行配置中设置 `KAER_ENDPOINTS=127.0.0.1:9080`、`KAER_INSTANCE=native-demo-01`、`KAER_TLS=false`，以及该工作空间的客户端读取凭证 `KAER_TOKEN`。请先启动 Server 并发布 `order` 数据集。

例如首次发布 `timeout=3s`，启动 Demo 后会打印当前值，并收到 `ADDED: null -> 3s` 初值回调。再把它发布为 `5s`，可看到 `MODIFIED: 3s -> 5s`。在 IDEA 运行窗口按回车退出。

## 普通 Java 原生读取

推荐在应用入口调用 KaerBootstrap.start。部署侧注入客户端凭证；本机明文示例：

```sh
export KAER_ENDPOINTS=127.0.0.1:9080
export KAER_INSTANCE=order-java-01
export KAER_TLS=false
```

部署需提供 instance 和 token，并选择一种端点来源：默认直连需要 endpoints；启用注册中心发现插件时使用 kaer.discovery.provider 等配置，kaer.endpoints 可作为静态降级地址。先读取 JVM 系统属性（如 -Dkaer.endpoints），再读取对应的 KAER_* 环境变量（连字符转下划线）。令牌优先级为 -Dkaer.token、KAER_TOKEN、KAER_CLIENT_SECRET。可选属性与 Spring 同名：kaer.tls 默认 true，kaer.cache-dir 默认 .kaer-cache，kaer.startup-timeout-ms 默认 5000，kaer.cache-max-age-ms 默认 0，kaer.load-balancer 默认 random，kaer.local-zone 默认空。

```java
try (KaerBootstrap bootstrap = KaerBootstrap.start("order", "limits")) {
    KaerConfig order = bootstrap.getConfig("order");
    String timeout = order.getString("timeout", "3s");
    // 在应用生命周期内复用 bootstrap 和 order；每次 getString 读取最新生效值。
}
```

示例中的两个配置集均需事先发布；仅读取 order 时调用 KaerBootstrap.start("order")。需要绑定 POJO 或安装前校验时使用显式启动流程。在 subscribe("order") 并成功 start 后获取 KaerConfig。业务可长期持有它，每次 getString 读取本机最新生效值；默认值仅用于缺键。一次业务操作需读取同一版本的多个键时，取一次 snapshot()。

```java
KaerConfig order = client.getConfig("order");
String timeout = order.getString("timeout", "3s");
Map<String, String> sameVersion = order.snapshot();
```

普通 Java 在应用入口调用 KaerBootstrap.start("order", "limits")，将 bootstrap.getConfig("order") 传给业务对象。普通 Spring 和 Spring Boot 可在构造参数上声明 @Qualifier("kaer:order") KaerConfig order。order.onChange("timeout", listener) 会先交付注册时已有的值，再按序交付后续变化。

## 普通 Java 对象绑定

引入 `meepio.kaer:kaer-client:0.2.0`。两个值注解位于 `meepio.kaer.core.annotation`，由 SDK 传递引入的 `kaer-core` 提供。独立配置模型只需依赖 `meepio.kaer:kaer-core:0.2.0`。普通对象由调用方在客户端启动前显式登记。

```java
class Policy {
    @meepio.kaer.core.annotation.KaerValue(dataSetId = "order", key = "timeout", defaultValue = "3")
    volatile int timeout;

    @meepio.kaer.core.annotation.KaerJsonValue(dataSetId = "order", key = "rules", defaultValue = "[]")
    volatile java.util.List<String> rules;
}

Policy policy = new Policy();
client.subscribe("order", snapshot -> {}).bind(policy);
client.start(5000, 86400000);
```

先订阅对象引用的全部配置集。初次加载和离线缓存恢复都会填充字段或调用单参数 void 方法。后续配置变更由 SDK 更新同一对象。普通值可绑定字符串、数值或布尔等标量，结构化值使用 JSON 注解。运行期单个成员转换失败会保留该字段旧值，其他成员继续刷新。多个字段需要原子切换时，在整集回调内构造完整对象再替换引用。

## 多节点建连

普通 Spring 和 Spring Boot 均可在本地启动配置中设置 `kaer.load-balancer`。SDK 在建立或重建 Watch 时选择一个节点，心跳和快照请求复用该连接。

| 取值 | 建连行为 |
| --- | --- |
| `random`（默认） | 每轮打乱去重后的地址列表，依次尝试。 |
| `round-robin` | 每个客户端独立选择起点，之后按配置顺序循环尝试。 |
| `consistent-hash` | 以 `kaer.instance` 和端点地址计算 Rendezvous 哈希，同一实例标识有稳定的首选节点。各实例应使用各自的标识。 |

例如，北京客户端可以配置两个本机房节点和一个上海备用节点：

```properties
kaer.local-zone=bj
kaer.endpoints=bj@server-a:9080,bj@server-b:9080,sh@server-c:9080
kaer.load-balancer=round-robin
```

普通 Java 使用 `new DirectEndpoints(endpoints, "bj")`。未设置本机房时所有地址同级；未标注机房的地址和异地地址均可备用。每轮先从可尝试的本机房端点中选点，再尝试备用端点。传输不可用或 RPC 超时时，该客户端对相应地址按 2、4、8、16、30 秒冷却，全体冷却时等待最早到期时间。成功拉到匹配目标的快照后清除该地址的失败计数。异地连接健康时继续复用；本机房恢复后，在后续重连时优先选择。

普通 Java 可使用 `KaerClient` 的第六个构造参数传入 `EndpointLoadBalancers.named("round-robin")` 或自定义 `EndpointLoadBalancer`。单地址配置始终连接该地址。健康连接持续复用，新增节点会在后续建连时承接客户端。

## 注册中心发现插件（可选）

引入 `meepio.kaer:kaer-discovery:0.2.0`。插件通过现有的 `EndpointProvider` 扩展点接入，普通 Java、Spring 和 Spring Boot Starter 使用同一组部署配置，无需修改业务代码：

```properties
kaer.discovery.provider=meepio.kaer.discovery.DiscoveryEndpointProviderFactory
kaer.discovery.client=com.example.registry.KaerRegistryDiscoveryClient
kaer.discovery.service=kaer-server
kaer.discovery.refresh-ms=30000
kaer.discovery.init-timeout-ms=3000
kaer.local-zone=bj
kaer.endpoints=bj@server-a:9080,bj@server-b:9080
```

| 配置项 | 说明 |
| --- | --- |
| `kaer.discovery.provider` | 端点发现插件工厂类名；不配置时沿用原有直连行为。 |
| `kaer.discovery.client` | 必填。注册中心适配客户端实现类的全限定名，要求实现 `meepio.kaer.discovery.DiscoveryClient` 并提供 public 无参构造器。 |
| `kaer.discovery.service` | 查询的 Kaer 服务端服务名，默认 `kaer-server`。 |
| `kaer.discovery.refresh-ms` | 后台刷新间隔，默认 30000 毫秒，最小 1000。 |
| `kaer.discovery.init-timeout-ms` | 启动时等待首次刷新完成的毫秒数，默认 3000；超时后继续后台刷新。 |
| `kaer.endpoints` | 可选。仅在首次发现成功前使用的静态直连降级地址；首次发现成功后刷新失败会保留上一次成功快照。 |
| `kaer.local-zone` | 可选。当前实例所在机房，用于优先选择同机房节点。 |

完整接入步骤、三种启动方式配置示例和排障见 [客户端接入指南](docs/客户端接入指南.html) 的「注册中心发现插件」章节。

运行时由独立的守护线程定期刷新节点，`endpoints()` 只读取内存中的不可变快照，不会在客户端建连循环中执行网络请求。注册中心异常或返回空结果时保留最近一次成功快照；首次成功前使用 `kaer.endpoints` 降级。客户端关闭时会停止刷新线程并调用 `DiscoveryClient.close()`。

### 使用 Weaver 适配器（客户端）



`kaer-weaver-discovery` 与 `kaer-weaver-spring-boot-starter` 依赖 `com.meepio.middleware:weaver-sdk:0.3.0`，该制品发布在 GitHub Packages（`https://maven.pkg.github.com/meepio-labs/weaver`，根 POM 已声明仓库 id `github-weaver`）。本地首次构建需在 `~/.m2/settings.xml` 增加该 server id 的 GitHub 用户名与具备 `read:packages` 权限的 Token，或先在本地 Weaver 仓库执行 `mvn install`：

```xml
<settings>
  <servers>
    <server>
      <id>github-weaver</id>
      <username>YOUR_GITHUB_USERNAME</username>
      <password>YOUR_GITHUB_TOKEN_WITH_READ_PACKAGES</password>
    </server>
  </servers>
</settings>
```

普通 Java、普通 Spring 和 Spring Boot 的接入方式不变，只需把 `kaer.discovery.client` 指向 `meepio.kaer.discovery.weaver.WeaverDiscoveryClient` 并配置 Weaver 地址：

```properties
kaer.discovery.provider=meepio.kaer.discovery.DiscoveryEndpointProviderFactory
kaer.discovery.client=meepio.kaer.discovery.weaver.WeaverDiscoveryClient
kaer.discovery.service=kaer-server
kaer.discovery.weaver.endpoints=127.0.0.1:9090
kaer.discovery.weaver.namespace=default
kaer.discovery.weaver.group=default
# 可选：只发现指定 cluster 的实例；留空表示全部集群
# kaer.discovery.weaver.cluster=default
kaer.discovery.weaver.client-id=kaer-discovery-weaver
kaer.discovery.weaver.rpc-timeout-ms=5000
kaer.local-zone=bj
kaer.endpoints=bj@server-a:9080,bj@server-b:9080
```

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `kaer.discovery.weaver.endpoints` | 无，必填 | Weaver Server gRPC 地址列表，多个地址以逗号分隔；缺失或为空时启动 fail-fast。 |
| `kaer.discovery.weaver.namespace` | `default` | Weaver namespace。 |
| `kaer.discovery.weaver.group` | `default` | Weaver 逻辑分组/别名（ServiceKey.group）。 |
| `kaer.discovery.weaver.cluster` | 空 | 可选实例集群过滤（cluster 为 Weaver 实例属性）；空表示不按 cluster 过滤，返回全部集群实例。 |
| `kaer.discovery.weaver.client-id` | `kaer-discovery-weaver` | Weaver 会话客户端标识。 |
| `kaer.discovery.weaver.rpc-timeout-ms` | `5000` | 单次连接/查询 RPC 超时毫秒，必须为正整数。 |

`WeaverDiscoveryClient.lookup(serviceName)` 每次通过 Weaver Java SDK 拉取该服务的完整快照（SDK 内部自动维护会话、心跳与断线重连），过滤 `enabled=false` 与 `health=UNHEALTHY` 的实例（若配置了 `kaer.discovery.weaver.cluster` 再按实例 `cluster` 过滤），把 Weaver 的 `zone` 映射为 Kaer 机房标签，并按 host/port/zone 排序输出。刷新频率、不可变快照、失败保留上次结果与静态地址降级仍由 `DiscoveryEndpointProvider` 统一处理。

### Kaer 服务端自动注册到 Weaver

分发面（`kaer-distributor`，一体化启动的 `kaer-server` 通过它传递依赖）已内置 `kaer-weaver-spring-boot-starter`。默认关闭；设置 `kaer.weaver.enabled=true` 后，应用启动时通过 `SmartLifecycle` 把 Kaer gRPC 地址注册为 Weaver 临时实例，停止时先注销再关闭会话：

```properties
kaer.weaver.enabled=true
kaer.weaver.endpoints=127.0.0.1:9090
kaer.weaver.namespace=default
kaer.weaver.group=default
kaer.weaver.cluster=default
kaer.weaver.service=kaer-server
# 以下可选：默认取 kaer.grpc.host / kaer.grpc.port / kaer.local-zone
kaer.weaver.host=10.0.0.11
kaer.weaver.port=9080
kaer.weaver.zone=bj
```

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `kaer.weaver.enabled` | `false` | 是否启用自动注册。 |
| `kaer.weaver.endpoints` | 无，启用时必填 | Weaver Server gRPC 地址列表，多个地址以逗号分隔。 |
| `kaer.weaver.namespace` | `default` | Weaver namespace。 |
| `kaer.weaver.group` | `default` | Weaver 逻辑分组/别名（ServiceKey.group）。 |
| `kaer.weaver.cluster` | `default` | 注册实例的 cluster 属性（实例级分组，不参与服务键隔离）。 |
| `kaer.weaver.service` | `kaer-server` | 注册到 Weaver 的服务名，与客户端 `kaer.discovery.service` 对应。 |
| `kaer.weaver.host` | 空 | 对外通告主机；为空时使用 `kaer.grpc.host`，若为 `0.0.0.0` 或 `::` 则回退本机地址。 |
| `kaer.weaver.port` | `0` | 对外通告端口；小于等于 0 时使用 `kaer.grpc.port`。 |
| `kaer.weaver.zone` | 空 | 机房/可用区标签；为空时使用 `kaer.local-zone`。 |
| `kaer.weaver.client-id` | `kaer-server` | Weaver 客户端标识。 |
| `kaer.weaver.rpc-timeout-ms` | `5000` | 单次 RPC/握手超时毫秒。 |
| `kaer.weaver.retry-interval-ms` | `5000` | 注册失败后的后台重试间隔毫秒。 |
| `kaer.weaver.metadata` | 空 | 附加到 Weaver `InstanceRegistration.metadata` 的键值对。 |

注册载荷固定携带 `protocol=grpc` 及上面解析出的 host/port/zone。启动时首次注册失败不会阻塞应用启动，而是按 `retry-interval-ms` 后台重试；注册成功后由 Weaver SDK 负责心跳与断线重连补注册。`SmartLifecycle` 的 phase 晚于普通单例初始化，停止时早于 gRPC 端口关闭，便于先摘除流量。

### 自定义注册中心适配

接入其他自研或第三方注册中心时，只需实现 `DiscoveryClient` 并交给插件加载：

```java
public final class KaerRegistryDiscoveryClient implements DiscoveryClient {
    public KaerRegistryDiscoveryClient() {
        // 从部署参数初始化注册中心客户端。
    }

    @Override
    public List<DiscoveredEndpoint> lookup(String serviceName) throws Exception {
        // 调用注册中心查询实例，转换为地址与机房标签。
    }

    @Override
    public void close() {
        // 释放注册中心客户端资源。
    }
}
```

## 普通 Spring 应用接入

引入 `meepio.kaer:kaer-spring:0.2.0`，在已注册的配置类上加 `@EnableKaerConfig`。例如，使用 Spring 的 `@PropertySource` 从类路径读取部署参数：

```java
@Configuration
@PropertySource("classpath:kaer.properties")
@meepio.kaer.spring.EnableKaerConfig
public class OrderConfig {
}
```

```properties
kaer.data-set-ids=order,limits
kaer.endpoints=config.example.com:9080
kaer.instance=orders-node-01
kaer.token=${KAER_CLIENT_SECRET}
```

SDK 默认使用 TLS，启动等待 5000 毫秒。以 `kaer.cache-max-age-ms` 设置允许离线启动的缓存年龄，默认 0 表示关闭离线启动。连接参数由 Spring Environment 提供，需在容器初始化时可见。配置集按声明顺序加入 Environment；对于同名键，普通 Spring 默认 `kaer.property-precedence=local-first`。设置 `kaer-first` 时，远端属性源放在标准系统环境变量之后、本地配置文件之前。专属注解始终按集和键读取。

启用注解会在业务 Bean 创建前装入配置并登记处理器，随上下文启动动态刷新，关闭时释放客户端。需要自定义属性源组织时仍可使用 `KaerSpringSources` 手动接入。

## Spring Boot 应用接入

依赖 `meepio.kaer:kaer-spring-boot-starter:0.2.0`，在应用的 application.properties 中声明：

```properties
spring.config.import=kaer:order
kaer.endpoints=127.0.0.1:9080,backup.example.com:9080
kaer.token=${KAER_CLIENT_SECRET}
kaer.instance=orders-node-01
kaer.tls=false
kaer.startup-timeout-ms=5000
kaer.cache-dir=./.kaer-cache
kaer.cache-max-age-ms=86400000
```

同一条流加载多个集时使用 `kaer:order+limits`。实例 ID 由部署提供，保持稳定以复用灰度分桶和本地缓存。配置在业务 Bean 创建前载入。动态读取用 Spring Environment.getProperty；启动时注入的固定字段和已有资源对象需要业务显式切换。协议字段 applied 表示该集的 SDK 快照已安装。通过 KaerConfig.health() 可区分安装版本、同步监听通知版本及失败版本。业务资源要纳入通知确认时，应在回调返回前完成切换，失败则抛出异常。健康退出时关闭客户端。

```java
try (KaerClient client = new KaerClient(
        new DirectEndpoints("localhost:9080"), token, "orders-node-01", false, cacheDir)) {
    client.subscribe("order", values -> activePolicy.set(buildAndValidatePolicy(values)));
    client.getConfig("order").onChange("timeout", change -> recordTimeoutChange(change.current));
    client.start(5000, 86400000);
    runApplication();
}
```

普通 Java 可通过 subscribeOptional("experiments") 声明可选数据集。首次在线装入前 snapshot() 返回空映射，getString(key, defaultValue) 返回默认值。subscribe 和 KaerBootstrap.start 中的集仍为必需集，离线启动只恢复必需集。仅订阅可选集时 start 建立后台监听后即可返回。

对启动后必须存在的键，使用 `order.getRequired("timeout")`。需要区分缺键和可选集未就绪时，使用 `find`，只有快照已装入且缺键时才返回 Optional.empty()。监听失败后可以读取 `order.health().notifyError`，修复原因后调用 `order.retryNotifications()`，通过重新读取 health() 确认追平。客户端默认还会在通知失败后按指数退避自动重试最近失败的接收者（`kaer.notify-retry-enabled` 默认 `true`、`kaer.notify-retry-base-ms` 默认 2000、`kaer.notify-retry-max-ms` 默认 60000、`kaer.notify-retry-max-attempts` 默认 5，`KaerBootstrap.Builder.notifyRetry(...)` 可覆盖）；重连成功后也会对仍有失败的配置集补偿一次。关闭 `kaer.notify-retry-enabled` 后不再自动补偿和重连对账，但仍可使用 `retryNotifications()` 或管理后台重推。重试只重放最近失败的监听器回调，不重新安装快照、不增加内容版本，监听器需要幂等。控制台实例列表和会话详情对在线“通知失败”实例提供“重新通知”，对应 `POST /api/data-sets/{dataSetId}/subscription-instances/notify-retry`（请求体 `{"ip":"...","instance":"...","boot":"..."}`，后两项可选）；控制面写入 `notify_retry` 请求后由持有匹配 Watch 连接的分发节点认领并下发 `Target.notify_token`，客户端识别新令牌后只重试本地失败回调。分发节点配置 `kaer.distribution.notify-retry-ttl-ms`（默认 30000）、`kaer.distribution.notify-retry-scan-ms`（默认 1000）、`kaer.distribution.notify-retry-batch-size`（默认 50），过期与历史清理由分发面维护任务完成。

从旧版升级且依赖离线启动时，先保持服务端在线，让每个实例重新加载必需集并写入新的 .cache 文件。部署可按环境、集群及稳定灰度身份设置 kaer.cache-scope（例如 orders/product/east）；Java builder 对应 cacheScope(...)，原生部署也可设置 KAER_CACHE_SCOPE。新 scope 首次使用需在线加载。未设置 scope 时，不同环境使用不同的 kaer.cache-dir。SDK 在恢复时校验目录、实例、凭证、目标、内容及写入时间。

快照和撤销墓碑由独立的 kaer-cache 单线程异步落盘，启动超时的离线缓存读取也在独立线程执行，Watch 事件循环不执行文件 I/O。同一配置集尚未开始的写入会合并为最新目标，代次或修订更旧的目标不会覆盖新目标，撤销墓碑优先于同代同修订的普通快照。客户端关闭时先拒绝新写入，并在最多 2 秒内等待已接受任务完成，超时后丢弃未开始的任务。


同一数据集或同一 key 可登记多个监听器，同类监听器按注册顺序异步执行。通过 KaerConfig 注册时，当前已有值先按新增异步交付，随后接收净变化。整集回调可用 event.isInitial() 识别基线。每个数据集积压达到 32 项后，连续更新合并为队尾至最新快照的净变化，注册新监听器会建立新的投递边界，期间改回原值的键不会通知。读取当次变化请使用事件中的旧值和新值。Spring 在当前批字段绑定成功后调用 @KaerListener 并发布 Spring 事件。绑定失败时 SDK 保留已安装的快照和已成功写入的字段，记录通知失败版本。字段读取最新有效快照，处理当次变化请使用事件中的值。

心跳每 10 秒通过当前 Watch 上报最近完成的安装状态。同步 SnapshotApplier 成功后才能切换快照，后续异步业务监听器的执行结果不计入 applied。

### 在运行中的 Spring Bean 使用新值

Starter 在已有 Bean 上按变化键重新绑定。发布 `order` 中的 `timeout=5s` 后，调用方继续使用原来的 Bean 引用，下一次调用 `timeout()` 会读到 `5s`。删除该 key 后，示例使用默认值 `3s`。

```java
@Component
public class OrderPolicy {
    @Value("${timeout:3s}")
    private volatile String timeout;

    public String timeout() {
        return timeout;
    }
}
```

业务若只想监听某个配置集中的某个 key，可以在 Spring Bean 中声明下面的方法。事件包含本次相对本机上次生效快照新增、修改和删除的 key。只修改同集的其他 key 时，该方法不会被调用。

```java
@meepio.kaer.core.annotation.KaerListener(dataSetId = "order", keys = "timeout")
public void timeoutChanged() {
    logger.info("order.timeout 已更新");
}
```

### JSON 对象注入

在控制台为 `order.rules` 选择 JSON，填写 `[{"limit":8}]`。选择格式只决定文本的校验规则，Java 注入类型由业务代码定义。XML 和 YAML 值可以通过 String 原样读取。

```java
@Component
public class OrderRules {
    @KaerJsonValue(dataSetId = "order", key = "rules", defaultValue = "[]")
    private volatile List<Rule> rules;

    public static class Rule {
        public int limit;
    }
}
```

@KaerJsonValue 可用于字段和单参数 void setter，支持 POJO、List 和 Map 等具体泛型。发布新 JSON 时，Starter 先构造新对象再写入绑定。启动阶段必需值缺失或反序列化失败会使 Bean 初始化失败。普通 Java 应用可用 `KaerJson.write(object)`、`KaerJson.read(text, Rule.class)` 或传入 Jackson TypeReference 处理泛型。

### 指定 Spring @Value 的取值优先级

在业务应用本地的 application.properties 配置 `kaer.property-precedence=local-first`，或用启动参数设置。该选项在启动时读取，修改后重启应用。

| 取值 | 本地配置定义 timeout 且 order 数据集也定义 timeout 时 |
| --- | --- |
| `spring-default`（默认） | 使用 Spring Boot 原有的 Config Data 导入顺序 |
| `local-first` | 先读本地配置文档，缺失时读 Kaer |
| `kaer-first` | 先读 Kaer，缺失时读本地配置文档 |

例如本地 `timeout=3s`、Kaer 中 `timeout=5s`，local-first 下 @Value 注入 3s，kaer-first 下为 5s。命令行 `--timeout=9s` 在两种模式下均覆盖为 9s。策略调整 Spring Environment 的属性源顺序，也适用于 Environment.getProperty 等标准读取入口。Starter 追踪普通 @Value 的单一占位符实例字段（如 `${timeout:3s}`）。复合占位符、SpEL 和构造参数沿用 Spring 的初始化行为。@KaerValue 始终按 dataSetId/key 读取。普通 `@Value("${timeout:3s}")` 从所有属性源按优先级取值；删除当前生效值后，会重新读取下一优先级的同名键。需要限定数据集时可写 `@Value("${[order].timeout:3s}")`，只允许 order 提供远端值。本地同名限定属性仍参与 Spring 排序。数据集 ID 和键都允许点号，方括号用于标出 ID 边界。

### 显式绑定 Kaer 配置

`@KaerValue` 使用字面量 `dataSetId` 和 `key` 指定订阅配置集及键。作用域由接入令牌确定。例如两个集都存在 `timeout` 时，下面的字段始终取 `order.timeout`，setter 取 `limits.timeout`。本地同名属性可以通过 Spring @Value 读取，Kaer 注解始终读取对应集的 SDK 快照。两个集需通过 `spring.config.import=kaer:order+limits` 导入。

```java
@Component
public class OrderSettings {
    @KaerValue(dataSetId = "order", key = "timeout", defaultValue = "3s")
    private volatile Duration timeout;

    private volatile int limit;

    @KaerValue(dataSetId = "limits", key = "timeout")
    public void setLimit(int value) {
        this.limit = value;
    }
}
```

字段支持可写实例字段（含 private）。方法支持返回 void 且只有一个参数的实例方法。注解放在方法声明上，参数类型决定转换目标。创建 Bean 时完成注入，运行期仅更新命中 dataSetId/key 的绑定。使用 volatile 字段，或在 setter 内通过 AtomicReference 等机制向业务线程发布新对象。缺 key 时使用显式 defaultValue，未给默认值或类型转换失败时 Bean 创建失败。缺少配置集导入也会使 Bean 创建失败。支持类型由 Spring Boot ApplicationConversionService 决定。

```java
@Component
public class OrderConfigListener {
    @KaerListener(dataSetId = "order", keys = {"timeout", "retries"})
    public void changed(KaerConfigChangedEvent event) {
        event.getChanges().forEach((key, change) -> {
            // change.getOldValue() 和 change.getNewValue() 是两份快照中的配置原文。
            logger.info("配置键 {} 的变更类型 {}", key, change.getType());
        });
    }
}
```

业务监听方法可无参，也可以接收一个 KaerConfigChangedEvent。事件包含该集全部实际变化的 key 及其旧值、新值和类型。新增时旧值为 null，删除时新值为 null，空字符串是有效值。多个 key 取交集，有任意命中时每次快照变更调用一次。省略 keys 表示监听整个集。首次加载只执行值注入，监听方法从运行期变更开始接收通知。监听注解位于 `meepio.kaer.core.annotation`，事件位于 `meepio.kaer.core.listener`。Spring 自动发现 Bean 上的方法。纯 Java 在启动前调用 `client.subscribe("order").bind(new OrderConfigListener())`，业务类可以去掉 `@Component`。两种方式都由 Kaer 完成监听注册、按键过滤和通知，支持多个业务方法同时关注同一个键。原先从 kaer-spring 导入监听注解的应用需改用 `meepio.kaer.core.annotation.KaerListener` 并重新编译。

服务端按 `target_change` 自增游标每秒增量扫描发布与站点变更，每轮只查询本节点在线订阅工作空间内、固定上界之前的变更，通过 `scope/dataSetId` 订阅索引只刷新受影响的连接；本节点没有在线订阅时直接推进游标，不读取变更明细。节点每 30 秒按配置集订阅键滚动全量核对一次作为兜底，同一配置集下的多条连接共享一次核对，通过 gRPC 通知 Java SDK。SDK 拉取并校验快照，替换当前配置后通知 Starter。Starter 更新已有 Bean 的匹配绑定，随后通知 Kaer 监听方法并发布兼容用的 Spring 事件。转换失败会记录字段名并保留该绑定旧值。实例 ACK 表示 SDK 已安装快照。多个字段与业务资源需要整体校验和一次切换时，使用核心 SDK 的 subscribe 回调。

客户端将目标判定、结果校验和快照安装保留在单线程 Watch 事件循环中，网络 `GetSnapshot` 拉取交给独立的有界线程池并发执行，因此单个配置集拉取变慢不会阻塞其他配置集，同一配置集仍按目标顺序推进；拉取期间到达的新目标只保留最新一份，旧连接代次的晚到结果直接丢弃。单个配置集出现可重试拉取错误时按 500 毫秒起步、最长 10 秒的指数退避加抖动重试，处于临时失败状态的配置集继续保留在连接上，其他配置集仍可正常更新；鉴权、权限或协议级错误才断开连接。单客户端订阅数在本地按服务端协议上限 256 提前校验，避免建立连接后才因超限被反复拒绝。

分发链路在异常和压力下保留有界处理能力：目标计划元数据通过 Caffeine 有界本地缓存按 `scope + dataSetId` 共享（`kaer.distribution.plan-cache-ttl-ms` 默认 300000，`kaer.distribution.plan-cache-max-entries` 默认 4096），同一配置集并发未命中只回源一次，空计划也短时缓存，数据库加载失败不会写入缓存并在恢复后重新回源；Watch 下发与 `GetSnapshot` 目标校验共用该缓存，`target_change` 消费时精确失效并由全量核对兜底。变更驱动的连接唤醒在进入分发线程池前增加随机抖动（`kaer.distribution.notify-jitter-ms` 默认 200，`<=0` 关闭），通过固定 16 个抖动桶按随机桶下标入队，由独立单线程调度器按固定节拍轮转排空并批量提交分发线程池，打散同一配置集下大量连接同时下发的尖峰，避免为每条连接创建独立延迟任务；初始订阅、背压重试和仅批次尾部重排保持立即执行。分发队列满、流暂不可写或目标计划查询失败时，受影响的配置集进入有界重试队列，每轮至少按 `kaer.distribution.retry-batch-size`（默认 128）处理，并在分发队列有余量时按剩余容量放大本轮处理量（上限受 `kaer.distribution.dispatch-queue` 约束），队列长度由原子计数维护；发送异常立即摘除该连接并计数，慢连接不会阻塞其他连接；`target_change` 或 `config_set` 查询瞬时故障不会中断已有 Watch，恢复后继续按游标追平；全量核对队列按 `scope/dataSetId` 订阅键排队（同一配置集下的多条连接只占一项），并按 `kaer.distribution.reconcile-batch-size`（默认 128）滚动执行，上一轮未完成时不会启动新一轮；队列长度通过 `kaer.distribution.reconcile.queue` 指标暴露。分发目标去重忽略仅控制面排序用的 `revision`，暂停与恢复不追加 `target_change`；客户端发现目标内容摘要一致时只采纳版本元数据并跳过 `GetSnapshot` 拉取。实例上报由独立有界线程池异步持久化（`kaer.distribution.report-threads` 默认 2，`kaer.distribution.report-queue` 默认 2048），同一连接连续上报只保留最新一份，持久化失败只记录日志和指标，不关闭 Watch 连接；首次报告、新 boot、订阅集合变化或任意业务状态变化立即落库，仅业务状态完全一致的稳态心跳先在各分发节点内存合并，再按 `kaer.distribution.heartbeat-flush-ms`（默认 0，由活跃窗口自动推导并限制在安全上限内，且必须明显小于活跃窗口）周期性分批写库，单批同时受 `kaer.distribution.heartbeat-batch-size`（默认 200）和 `kaer.distribution.heartbeat-batch-subscriptions`（默认 2000）限制；批量刷新失败保留内存中的最新序号并在下一周期重试，刷新期间 Watch 关闭时在落库完成后补一次快速下线，避免重新写成在线。稳态心跳业务状态未变化时批量路径仍执行单条条件更新刷新 `seen` 与 `seq`，状态变化才完整 upsert，同一 IP 的在线续期按活跃窗口三分之一节流合并，相关指标包括 `kaer.instance.reports.heartbeat`、`kaer.instance.reports.state.changed`、`kaer.instance.presence.touches.skipped` 以及 `kaer.distribution.heartbeats.aggregated`、`kaer.distribution.heartbeats.flushed`、`kaer.distribution.heartbeats.flush.failures`、`kaer.distribution.heartbeats.flush.rejected`。分发面使用独立单线程调度器巡检 Watch 应用层空闲时间（`kaer.distribution.watch-idle-ms` 默认 90000，`<=0` 关闭清理；`kaer.distribution.watch-idle-sweep-ms` 默认 5000 且不超过空闲阈值三分之一），超过阈值未收到有效上报的连接先移除订阅索引与待处理状态，再以 `DEADLINE_EXCEEDED` 关闭并累计 `kaer.distribution.watches.idle.closed`，客户端按既有重连策略恢复连接。`GetSnapshot` 正文按 `scope + dataSetId + version` 进入 `SnapshotContentCache`，采用专用双边界 LRU（同时限制 `kaer.snapshot.cache.max-entries` 条目数与 `kaer.snapshot.cache.max-bytes` 字节数）、TTL（`kaer.snapshot.cache-ttl-ms`）和并发 single-flight，未发布或读取失败的内容不缓存。`target_change` 由分发面定时按保留期分批清理（`kaer.distribution.change-retention-days` 默认 7 天、`kaer.distribution.change-cleanup-batches` 默认 10）；过期实例离线扫描同样按 `kaer.instance-scan-batch-size`（默认 500）和 `kaer.instance-scan-max-batches`（默认 10）分批执行，单轮最多处理 `batchSize * maxBatches` 个过期地址，达到上限仍可能有积压时累计 `kaer.instance.presence.scan.truncated`。`GET /internal/metrics` 补充了计划缓存、快照缓存、通知抖动（`kaer.distribution.notifications.jittered`、`kaer.distribution.notification.jitter`）、上报队列与合并、心跳快路径与续期合并、重试队列、全量核对队列、变更游标和清理等指标；活跃工作空间过滤依赖 `target_change(scope,id)` 索引。

Watch 正常关闭会触发实例快速下线：`instance_report.connected` 标记会话是否仍由有效连接持有，关闭时按订阅集逐个执行带序号条件的断开更新，只有存储序号不大于关闭连接观察到的序号时才会标记 `connected=false`，避免同一 `boot` 重连后已上报更高序号的新连接被旧连接关闭覆盖。地址行仅在不存在同一 `scope/name/ip` 其他 `connected=true` 且处于活跃窗口内的会话时才切换为离线并记录 `OFFLINE/DISCONNECT` 事件；同一 IP 上的其他连接仍在线时保持地址在线。快速下线执行在有界独立线程池中（`kaer.distribution.disconnect-threads` 默认 2、`kaer.distribution.disconnect-queue` 默认 4096），不阻塞 gRPC 回调、空闲扫描或常规报告落库；队列满时放弃本次快速下线，节点崩溃、服务停机或快速下线失败时仍由活跃窗口超时扫描兜底。相关指标为 `kaer.instance.presence.disconnects`、`kaer.instance.presence.disconnects.offline`、`kaer.instance.presence.disconnects.skipped`、`kaer.instance.presence.disconnects.failures` 和 `kaer.instance.presence.disconnects.rejected`。

`GetSnapshot` 支持在 gRPC 层按配置阈值启用 Gzip 压缩：`kaer.distribution.compression.enabled` 默认开启，`kaer.distribution.compression.min-bytes` 默认 1024，仅当正文不小于阈值且客户端在 `grpc-accept-encoding` 中声明支持 gzip 时才请求压缩。gRPC 会按客户端能力自动协商，未声明的旧客户端回退为 identity 编码，协议结构保持不变。压缩次数与跳过次数通过 `kaer.distribution.snapshot.compression.used` 和 `kaer.distribution.snapshot.compression.bypassed` 暴露。

首次明确的网络故障可使用有效磁盘快照启动；权限拒绝不触发降级。离线缓存读取采用流式限长，单文件默认上限 64 MiB，超限、截断、篡改、过期或身份不匹配的缓存都会被拒绝且不会装入内存。正常使用 TLS 时设置服务端 kaer.grpc.cert 和 kaer.grpc.key，客户端保持默认 TLS 并信任签发 CA。生产环境建议同时设置 `kaer.grpc.require-tls=true`，缺少证书或私钥时服务端将直接拒绝启动，避免静默退化为明文。管理 HTTP 及机房复制链路的 HTTPS 可通过平台网关或 Spring Boot 的 server.ssl 配置启用。管理 API 的异常响应已统一为受控错误结构，并关闭了 `server.error.include-message` 与 `server.error.include-stacktrace`，不会向调用方透出框架内部异常和堆栈。

## 跨节点运行

主节点添加 `kaer.peers=local/demo/dev=<专用复制令牌>`。从节点使用独立数据库和端口，设置下列参数：

```properties
kaer.replica.upstream=https://primary.example.com
kaer.replica.scope=local/demo/dev
kaer.replica.token=${KAER_PEER_TOKEN}
```

从节点也须配置相同作用域的应用读取令牌和本节点的管理凭据。单个从节点当前复制一个作用域中的所有配置集，以单集修订号为游标分批重放主节点的持久化发布命令。副本拒绝配置写入，链路中断时继续提供已有版本且本地版本不前移，复制 readiness 转为 DOWN，上游恢复后自动按修订追平并恢复 UP。完成旧主隔离后可按工作空间执行[人工主备切换](docs/机房人工接管.md)。实例 ACK 保存在所连接节点的数据库。每个节点独立部署与备份。默认绑定回环地址，跨机器部署需配置监听地址和 TLS。

## 工程结构

| 模块 | 内容 |
| --- | --- |
| kaer-protocol | Protobuf 协议、生成的 Java 消息、gRPC 方法描述 |
| kaer-server-common | 服务端共享层：鉴权、校验、错误结构、快照与目标模型、实例状态、报告保留和 Prometheus 指标 |
| kaer-control | 控制面 Spring Boot 进程：管理 API、草稿审批、发布/回滚、复制与实例查询，默认 HTTP 8080 |
| kaer-distributor | 分发面 Spring Boot 进程：gRPC 订阅与快照分发、目标缓存、实例上报和在线状态维护，默认 gRPC 9080、HTTP 8081 |
| kaer-server | 一体化兼容启动入口，组合控制面与分发面，供本机调试和集成测试使用 |
| kaer-storage | H2 表结构、发布与审批 Mapper、实例 ACK 和机房复制 SQL（MyBatis） |
| kaer-core | 共享值注解、字段与 setter 的绑定逻辑及解码器接口，仅依赖 JDK |
| kaer-client | EndpointProvider、直连实现、热更新、ACK、本地快照与恢复、普通对象注解绑定 |
| kaer-discovery | 可选注册中心发现插件：后台刷新节点、内存快照、机房优先与静态直连降级 |
| kaer-weaver-discovery | 可选 Weaver 注册中心发现适配器：实现 `DiscoveryClient`，拉取 Weaver 完整服务快照并转换实例与机房标签 |
| kaer-weaver-spring-boot-starter | 可选 Kaer 服务端自动注册 Weaver：把分发面 gRPC 地址注册为临时实例，启动后台重试、停机注销 |
| kaer-spring | Spring Bean 处理器、普通 @Value 刷新、属性源与 Spring 事件 |
| kaer-spring-boot-starter | Config Data 导入、Boot 属性源排序和自动装配 |

服务端同时按模块和包职责划分：`kaer-server-common` 提供 `auth`、`support`、共享 `release` 模型与快照、`instance` 在线状态和 `observability`；`kaer-control` 提供 `api`、`draft`、发布 `release` 和 `site`；`kaer-distributor` 提供 `distribution` 与实例维护定时任务。各模块继续使用 `meepio.kaer.server` 包路径，以保持内部可见性、现有测试导入和 Spring 组件扫描一致。存储层按 `mapper` 与 `model` 分包。`kaer-client` 暂保持单一包，`ChangeDispatcher`、`ObjectBindings`、`SnapshotCache` 等内部状态机依赖包私有可见性，拆包会把这些实现暴露为 public API。控制台当前只有 4 个类，协议模块是生成源码，均暂不增加层级。

[正式架构设计](docs/架构设计.md)（v1.6，2026-12-24）补充了控制面/分发面进程拆分、当前通知链路与协议、`target_change` 增量游标与订阅索引协作、百分比/IP 灰度实现、可靠性机制和上线前已知边界。本实现已覆盖发布、订阅、灰度、审批、回滚、配置集撤销和只读副本的核心链路。企业 OIDC 登录与目录同步、完整租户/成员/RBAC 工作台、机房 ACK 汇总、自动故障切主、生产容量与灾备验收仍在设计范围内。协议支持整集发布、字段删除和配置集撤销墓碑；撤销目标携带 `revoked` 标记且版本固定为 0，客户端持久化离线墓碑并删除旧缓存，离线启动时拒绝恢复已撤销配置集并转入 `CACHE_REVOKED` 状态；已支持人工接管发布代次。
### 通知失败自动补偿与状态报告对账

客户端通知失败后先按 `kaer.notify-retry-base-ms`（默认 2000ms）到 `kaer.notify-retry-max-ms`（默认 60000ms）做最多 `kaer.notify-retry-max-attempts`（默认 5）次指数退避；快退避耗尽后默认继续按 `kaer.notify-retry-slow-ms`（默认 60000ms）慢速周期重试，直到成功、新版本覆盖或客户端关闭（`kaer.notify-retry-slow-enabled=false` 可关闭慢速阶段）。重连成功时仍会立即补偿一次。关闭 `kaer.notify-retry-enabled` 后不再自动补偿和重连对账，但仍可使用 `retryNotifications()` 或管理后台重推。重试只重放最近失败的监听器回调，不重新安装快照、不增加内容版本，监听器需要幂等。

分发节点收到客户端上报（客户端每 10 秒心跳重发最近状态）时执行轻量对账：如果报告的 `generation/revision` 与连接已发送目标不一致，或 `applied` 未追上目标版本、`load_state=FAILED`、`error` 非空，则清除发送去重并重新下发当前 Target，由客户端按需重新调用 `GetSnapshot`；如果 `notify_error` 非空或 `notify_failed_version > 0`，则生成新的 `notify_token` 随 Target 下发，触发客户端重试本地失败回调。对账只读取连接内存状态，不查询数据库；重发间隔由 `kaer.distribution.reconcile-on-report-ms`（默认 10000ms）控制，自动重推令牌间隔由 `kaer.distribution.notify-retry-cooldown-ms`（默认 30000ms）控制。控制台实例列表和会话详情对在线“通知失败”实例提供“重新通知”，对应 `POST /api/data-sets/{dataSetId}/subscription-instances/notify-retry`，由 `notify_retry` 表与持有匹配 Watch 连接的分发节点认领后下发 `Target.notify_token`；过期与历史清理由分发面维护任务完成，相关指标为 `kaer.distribution.notify.retry.claimed`、`kaer.distribution.notify.retry.expired`。

### 控制台变更对比与实例 IP

编辑字段时会按 key、格式和文本对比加载时的快照。发布记录可任选两个内容版本逐项比较。编辑期间控制台每 15 秒检查一次当前配置集修订，发现新发布时保留当前输入并提供远端差异入口。实例回报的客户端 IP 来自 gRPC 连接对端；穿过四层代理时可能显示代理地址。老报告在该客户端再次上报后补齐。升级已有 MySQL 库时先执行 kaer-storage/src/main/resources/migrations/mysql-add-instance-ip.sql 一次，再启动新版 Server。

### 企业 SSO（OAuth2 Proxy 接入）

在企业网关把同源 /oauth2/ 转发到对接企业 IdP 的 OAuth2 Proxy，其他路径转发到 Java Console。OAuth2 Proxy 启用 set-xauthrequest，配置安全会话 Cookie（路径 /），并允许登录后返回控制台。Console 的 kaer.console.sso.auth-url 指向受信的 /oauth2/auth 校验端点，例如 http://127.0.0.1:4180/oauth2/auth。Console 的 kaer.console.sso.accounts 配置为 JSON 对象，键为认证服务返回的 X-Auth-Request-User，值为该员工独有的已授权 Kaer 管理令牌，从部署密钥注入。每位审批人使用不同凭据以保留现有审批隔离。对映射变更重启 Console。登录后的每次请求都通过后端验证网关会话，未绑定人员收到 403。断开工作台只退出本页，统一登出由企业网关管理。

### 实例会话生命周期

实例回报默认列出在线会话，可切换离线并按每页 50 条查看历史。服务端按数据库 seen 判定状态，kaer.instance-active-seconds 默认 30 秒且不得小于 30 秒，确保客户端 10 秒周期心跳丢失一次并留有调度余量时不会被误判离线。分发面每 kaer.instance-scan-ms（默认 5000 毫秒）分批扫描过期地址，首次扫描延迟由 kaer.instance-scan-initial-delay-ms 控制（默认 0 表示启动后立即执行），每批最多 kaer.instance-scan-batch-size（默认 500）条、单轮最多 kaer.instance-scan-max-batches（默认 10）批；达到批次上限仍未清空时累计 kaer.instance.presence.scan.truncated，扫描批次、成功离线数和失败数分别通过 kaer.instance.presence.scan.batches、kaer.instance.presence.scan.offline 和 kaer.instance.presence.scan.failures 暴露。kaer.instance-retention-days 默认 30 天。清理任务每 kaer.instance-cleanup-delay-ms（默认 60000 毫秒）最多删除 500 条过期记录。已有 MySQL 库升级时执行 migrations/mysql-add-active-report-index.sql 和 mysql-add-report-expiry-index.sql。

### Watch 会话目录

每条 gRPC Watch 连接对应 `watch_session` 表中独立一行，记录 `scope`、`instance`、`client_ip`、`node_id`、`boot`、`connected`、`opened_at`、`last_report_at`、`closed_at` 与 `close_reason`。实例最新报告 `instance_report` 继续承担在线状态与快速下线，会话目录与它解耦：尚未上报过内容的连接、快速下线未命中的连接、以及分发节点异常退出留下的残留会话，都可以在目录中追踪。只有通过序号校验并成功落库的 Watch 报告才会刷新 `last_report_at` 与 `boot`，稳态心跳在批量落库成功后按批刷新。节点标识默认取规范化主机名，可通过 `kaer.node.id` 显式指定。

关闭原因区分 `SHUTDOWN`、`CANCEL`、`REVOKED`、`IDLE`、`INVALID_REPORT`、`SEND_FAILED`、`COMPLETED` 与兜底的 `CLIENT_ERROR`。gRPC 传输层无法区分客户端主动取消与客户端侧 `onError`，两者都以取消回调到达服务端，统一记录为 `CANCEL`。首次关闭时间和原因不会被后续重复关闭覆盖，已关闭会话也不会被晚到报告重新写成在线。

控制面提供 `GET /api/watch-sessions`，需要管理员 Bearer 凭证，并可按 `X-Kaer-Scope` 选择工作空间。接口支持 `page`、`pageSize`（5/10/20/40/50/100）、`dataSetId`、`instance`、`nodeId` 与 `activeOnly`（默认 `true`）过滤，返回 `page`、`pageSize`、`activeSeconds`、`hasMore` 与 `items`。`dataSetId` 过滤通过当前 `instance_report` 关联实例与 boot，只展示订阅了该配置集的连接；`activeOnly=false` 可查看离线历史。每行 `status` 由 `connected` 与最近活跃时间共同判定，在线且未超过窗口时显示 `ONLINE`。

分发面每 `kaer.watch-session.scan-ms`（默认 5000 毫秒）扫描超过 `kaer.watch-session.active-seconds`（默认 90 秒，不得低于 30 秒）仍标记在线的会话，将其收敛为 `STALE`，覆盖节点异常退出后的残留行；清理任务每 `kaer.watch-session.cleanup-delay-ms`（默认 60000 毫秒）每批最多删除 500 条超过 `kaer.watch-session.retention-days`（默认 30 天）的已关闭会话。队列拒绝、打开/关闭/上报写入失败、STALE 收敛与清理数量分别通过 `kaer.watch.session.open.rejected`、`open.failures`、`close.rejected`、`close.failures`、`report.failures`、`scan.stale`、`scan.failures`、`cleanup.purged` 与 `cleanup.failures` 暴露。

### 控制台工作空间、灰度和企业扩展

管理身份登录一次，可在页面顶部切换已授权工作空间。kaer.admins 可以给同一个管理令牌配置多个 tenant/app/env，例如 local/demo/dev=<相同令牌>,local/demo/test=<相同令牌>。多环境身份调用管理 API 时通过 X-Kaer-Scope 选择完整工作空间；服务端逐请求校验。SDK 使用 kaer.clients 的部署凭据确定订阅环境。环境之间独立维护配置集、草稿、版本、实例和发布记录。

首次创建配置集先全量发布。已有稳定版本后可选择按百分比灰度，或勾选在线实例 IP、输入自定义 IPv4/IPv6。IP 匹配 gRPC 连接对端地址，同一代理出口后的实例可能共同命中。自定义 IP 扩量可追加地址，选择全量后候选晋升稳定版本。升级旧 MySQL 库请执行 kaer-storage/src/main/resources/migrations/mysql-add-gray-ip.sql。

企业认证可在 Java Console 注册一个 ConsoleSsoProvider Bean，实现登录跳转和逐请求身份验证，返回已映射的管理员令牌。提供方的回调登录成功后返回 /?sso=1。默认 OAuth2 Proxy 和令牌方式可继续使用。审批平台可在 Server 注册 ApprovalWorkflow Bean，在批准执行前根据 scope、draftId、审核人校验外部结果，失败应抛异常。外部系统可使用已有草稿提交、查询与批准 API。部署需强制审批时设置 kaer.approval-required=true，提交者和审核者使用独立身份凭据。

业务方法可用 `@KaerListener(dataSetId = "order", keys = "timeout")` 只监听 order 的 timeout，事件的 `getDataSetId()` 标明来源。升级时将旧注解的 set 改为 dataSetId，为曾省略来源的监听方法补全 ID，并重新编译业务代码。普通 Java 的单键注册使用 `KeyChangeListener.onKeyChanged(KeyChanges)`；使用旧版 Consumer 重载的应用需重新编译并改用 KeyChangeListener。

发布默认等待指定灾备库持久化。部署参数、单机调试开关和升级步骤见 [异地发布确认](docs/异地发布确认.md)。SDK 监听范围及回调源码见 [监听器源码比对](docs/监听器源码比对.md)。

### 实例通知状态升级

存量 MySQL 在各站点升级 Server 前执行一次 [通知状态迁移](kaer-storage/src/main/resources/migrations/mysql-add-notification-status.sql)。然后更新 Server、控制台和 SDK。新建 MySQL 使用完整建表脚本，H2 由启动脚本补列。

在配置集的实例列表中点击安装版本，按实例和启动会话查看最后上报的加载状态、安装版本、已通知版本及失败原因。新注册监听器处理基线时，同一安装版本也会显示“通知处理中”。旧 SDK 缺少的状态显示为未上报。离线会话保留最后一次报告。
