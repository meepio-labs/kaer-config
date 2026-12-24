package meepio.kaer.server.site;

import meepio.kaer.server.KaerServer;
import meepio.kaer.server.api.ConsoleApi;
import meepio.kaer.server.distribution.Distribution;
import meepio.kaer.server.draft.ConfigField;
import meepio.kaer.server.draft.DraftService;
import meepio.kaer.server.draft.FieldEdits;
import meepio.kaer.server.instance.PresenceService;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.release.SnapshotService;
import meepio.kaer.storage.mapper.InstanceMapper;
import meepio.kaer.storage.mapper.PresenceMapper;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.FieldEditRow;
import meepio.kaer.storage.model.InstanceReportRow;

import meepio.kaer.client.*;
import meepio.kaer.core.listener.ConfigChange;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import static org.junit.Assert.*;
import org.springframework.boot.*;
import org.springframework.context.ConfigurableApplicationContext;

/** 使用真实 Spring 上下文、H2 和 gRPC 连接串起发布与消费流程，验证跨模块的状态变化。 */
public class ReleaseIntegrationTest {
    private static meepio.kaer.storage.model.InstanceReportRow reportRow(String dataSetId, String instance,
            String boot, long sequence, String ip) {
        meepio.kaer.storage.model.InstanceReportRow row = new meepio.kaer.storage.model.InstanceReportRow();
        row.scope = SCOPE;
        row.dataSetId = dataSetId;
        row.instance = instance;
        row.boot = boot;
        row.sequence = sequence;
        row.clientIp = ip;
        row.revision = row.fetched = row.applied = 1;
        return row;
    }

    private static final String AUTHOR = meepio.kaer.protocol.Rpc.digest(new byte[]{1});
    private static final String REVIEWER = meepio.kaer.protocol.Rpc.digest(new byte[]{2});
    /** 每轮测试生成客户端凭证，以相同凭证和实例名验证离线缓存恢复。 */
    private static final String TOKEN=UUID.randomUUID().toString();
    /** 测试使用的租户、应用和环境隔离范围。 */
    private static final String SCOPE="a/orders/prod";
    /** 生成设置 timeout 的发布命令，由调用者指定起始计划修订。 */
    private static ReleaseCommand publish(long base,String text) {
        ReleaseCommand c=new ReleaseCommand();
        c.requestId=UUID.randomUUID().toString(); c.expectedRevision=base;
        c.reason="integration"; c.action="publish"; c.content="timeout="+text;
        return c;
    }
    @Test public void releaseHistoryKeepsPageBoundariesAcrossPublishes() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        String admin = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = app.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+SCOPE+"="+TOKEN,
                "--kaer.admins="+SCOPE+"="+admin,"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            ReleaseService service = ctx.getBean(ReleaseService.class);
            ConsoleApi api = ctx.getBean(ConsoleApi.class);
            for (int i = 0; i < 12; i++) service.change(SCOPE,"orders",publish(i,String.valueOf(i)));
            service.change(SCOPE,"other",publish(0,"other"));
            Map<String,Object> first = api.historyPage("Bearer "+admin,SCOPE,"orders",12,1,10);
            assertEquals(12L,first.get("total"));
            List<?> rows = (List<?>) first.get("items");
            assertEquals(10,rows.size());
            assertEquals(12L,((Map<?,?>) rows.get(0)).get("REVISION"));
            service.change(SCOPE,"orders",publish(12,"new"));
            Map<String,Object> last = api.historyPage("Bearer "+admin,SCOPE,"orders",12,99,10);
            assertEquals(2L,last.get("page"));
            rows = (List<?>) last.get("items");
            assertEquals(2,rows.size());
            assertEquals(2L,((Map<?,?>) rows.get(0)).get("REVISION"));
            assertEquals(1L,((Map<?,?>) rows.get(1)).get("REVISION"));
            assertEquals(3L,api.historyPage("Bearer "+admin,SCOPE,"orders",13,1,5).get("pages"));
        }
    }

    @Test public void rollbackOnlySelectedKeysWithinExistingGrayAudience() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+SCOPE+"="+TOKEN,
                "--kaer.admins="+SCOPE+"="+UUID.randomUUID(),"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            SnapshotService snapshots = ctx.getBean(SnapshotService.class);
            String dataSetId = "selected-rollback";
            ReleaseCommand old = publish(0,"");
            old.content = "timeout=3\nrestored=\nkeep=old";
            releases.change(SCOPE,dataSetId,old);
            ReleaseCommand next = publish(1,"");
            next.content = "timeout=5\nadded=later\nkeep=new";
            for (String ip : Arrays.asList("127.0.0.1","127.0.0.2"))
                ctx.getBean(meepio.kaer.storage.mapper.InstanceMapper.class).report(reportRow(dataSetId,ip,"boot",1,ip));
            next.grayIps = Collections.singletonList("127.0.0.1");
            releases.change(SCOPE,dataSetId,next);
            ReleaseCommand back = publish(2,"");
            back.action = "rollbackKeys";
            back.sourceVersion = 1;
            back.rollbackKeys = Collections.emptyList();
            assertThrows(org.springframework.web.server.ResponseStatusException.class,()->releases.change(SCOPE,dataSetId,back));
            back.rollbackKeys = Arrays.asList("timeout","restored","added");
            DraftService drafts = ctx.getBean(DraftService.class);
            String draft = drafts.create(SCOPE,dataSetId,AUTHOR,back).get("id");
            assertEquals(2L,snapshots.target(SCOPE,dataSetId,"one","127.0.0.1").getVersion());
            drafts.approve(SCOPE,draft,REVIEWER);
            assertEquals(3L,snapshots.target(SCOPE,dataSetId,"one","127.0.0.1").getVersion());
            assertEquals(1L,snapshots.target(SCOPE,dataSetId,"two","127.0.0.2").getVersion());
            Map<String,String> actual = new TreeMap<>();
            for (ConfigField field : ConfigField.decode(snapshots.snapshot(SCOPE,dataSetId,3))) actual.put(field.key,field.value);
            assertEquals("3",actual.get("timeout"));
            assertEquals("",actual.get("restored"));
            assertEquals("new",actual.get("keep"));
            assertFalse(actual.containsKey("added"));
            ReleaseCommand expand = publish(3,"");
            expand.action = "expand";
            releases.change(SCOPE,dataSetId,expand);
            ReleaseCommand stable = publish(4,"");
            stable.action = "rollbackKeys";
            stable.sourceVersion = 1;
            stable.rollbackKeys = Collections.singletonList("keep");
            releases.change(SCOPE,dataSetId,stable);
            assertEquals(4L,snapshots.target(SCOPE,dataSetId,"future","127.0.0.9").getVersion());
        }
    }

    @Test public void sharedAddressTransitionsOnlyOnce() throws Exception {
        SpringApplication app=new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx=app.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+SCOPE+"="+TOKEN,
                "--kaer.admins="+SCOPE+"="+UUID.randomUUID(),"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            PresenceService service=ctx.getBean(PresenceService.class);
            meepio.kaer.storage.mapper.PresenceMapper ips=ctx.getBean(meepio.kaer.storage.mapper.PresenceMapper.class);
            String ip="127.0.0.1";
            meepio.kaer.protocol.Wire.ClientReport first=meepio.kaer.protocol.Wire.ClientReport.newBuilder()
                    .setInstance("one").setBoot("boot1").setSequence(1)
                    .addSubscriptions(meepio.kaer.protocol.Wire.Subscription.newBuilder().setDataSetId("orders")).build();
            service.report(SCOPE,ip,first);
            service.report(SCOPE,ip,first.toBuilder().addSubscriptions(
                    meepio.kaer.protocol.Wire.Subscription.newBuilder().setDataSetId("payment")).build());

            service.report(SCOPE,ip,first.toBuilder().setInstance("two").setSubscriptions(0,
                    first.getSubscriptions(0).toBuilder().setApplied(11).setFetched(12).setError("binding failed")).build());
            meepio.kaer.storage.mapper.InstanceMapper sessions=ctx.getBean(meepio.kaer.storage.mapper.InstanceMapper.class);
            List<String> requested=Collections.singletonList(ip);
            Map<String,Object> versions=sessions.activeVersions(SCOPE,"orders",requested,30).get(0);
            assertEquals(0L,versions.get("MIN_APPLIED"));
            assertEquals(11L,versions.get("MAX_APPLIED"));
            List<Map<String,Object>> details=sessions.sessionsAtIp(SCOPE,"orders",ip,30,0);
            assertEquals(2,details.size());
            assertTrue(details.stream().allMatch(row -> row.get("NOTIFICATION_PENDING") == null));
            assertTrue(details.stream().anyMatch(row -> "binding failed".equals(row.get("ERROR")) && Long.valueOf(12).equals(row.get("FETCHED"))));
            ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class).update(
                    "UPDATE instance_report SET seen=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE instance='one' AND name='orders'");
            assertEquals(11L,sessions.activeVersions(SCOPE,"orders",requested,30).get(0).get("MIN_APPLIED"));
            assertEquals(1,ips.addresses(SCOPE,"orders",false,0,50).size());
            assertEquals(1,ips.events(SCOPE,"orders",0).size());
            ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class).update(
                    "UPDATE subscription_ip SET seen=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE name='orders'");
            service.expire(SCOPE,"orders",ip); service.expire(SCOPE,"orders",ip);
            service.report(SCOPE,ip,first);
            assertEquals("OFFLINE",ips.addresses(SCOPE,"orders",false,0,50).get(0).get("STATUS"));
            assertEquals(11L,ips.addresses(SCOPE,"orders",false,0,50).get(0).get("LAST_APPLIED"));
            service.report(SCOPE,ip,first.toBuilder().setSequence(2).build());
            assertEquals("ONLINE",ips.addresses(SCOPE,"orders",false,0,50).get(0).get("STATUS"));
            assertFalse(service.deleteOffline(SCOPE,"orders",ip));
            ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class).update(
                    "UPDATE subscription_ip SET seen=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE name='orders'");
            service.expire(SCOPE,"orders",ip);
            assertFalse(service.deleteOffline("b/orders/prod","orders",ip));
            assertTrue(service.deleteOffline(SCOPE,"orders",ip));
            assertEquals("ONLINE",ips.addresses(SCOPE,"payment",false,0,50).get(0).get("STATUS"));
            assertEquals(1,ips.countVisibleAddresses(SCOPE,"payment"));
            assertEquals(0,ips.countVisibleAddresses(SCOPE,"orders"));
            assertFalse(service.deleteOffline(SCOPE,"payment",ip));
            assertEquals(1,ips.connectionEvents(SCOPE,"payment",ip,null,20).size());
            assertFalse(service.deleteOffline(SCOPE,"orders",ip));
            service.report(SCOPE,ip,first.toBuilder().setSequence(2).build());
            assertTrue(ips.addresses(SCOPE,"orders",false,0,50).isEmpty());
            assertEquals("DELETED",ips.addresses(SCOPE,"orders",true,0,50).get(0).get("STATUS"));
            service.report(SCOPE,ip,first.toBuilder().setSequence(3).build());
            assertEquals("ONLINE",ips.addresses(SCOPE,"orders",false,0,50).get(0).get("STATUS"));
            assertTrue(ips.addresses(SCOPE,"orders",true,0,50).isEmpty());
            ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class).update(
                    "UPDATE subscription_ip SET seen=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE name='orders'");
            service.expire(SCOPE,"orders",ip);
            assertEquals("OFFLINE",ips.addresses(SCOPE,"orders",false,0,50).get(0).get("STATUS"));
            assertEquals(7,ips.events(SCOPE,"orders",0).size());
            ips.log(SCOPE,"orders","127.0.0.2","ONLINE","REPORT");
            ips.log("b/orders/prod","orders",ip,"ONLINE","REPORT");
            List<Map<String,Object>> recent = ips.connectionEvents(SCOPE,"orders",ip,null,4);
            assertEquals(4,recent.size());
            Long cursor = Long.valueOf(recent.get(3).get("ID").toString());
            assertEquals(2,ips.connectionEvents(SCOPE,"orders",ip,cursor,4).size());
            assertEquals("OFFLINE",recent.get(0).get("STATUS"));
        }
    }

    @Test public void heartbeatFastPathAndPresenceTouchCoalescing() throws Exception {
        SpringApplication app=new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx=app.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+SCOPE+"="+TOKEN,
                "--kaer.admins="+SCOPE+"="+UUID.randomUUID(),"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            PresenceService service=ctx.getBean(PresenceService.class);
            org.springframework.jdbc.core.JdbcTemplate db=ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class);
            io.micrometer.prometheus.PrometheusMeterRegistry registry=
                    ctx.getBean(io.micrometer.prometheus.PrometheusMeterRegistry.class);
            String ip="127.0.0.1", dataSetId="heartbeat";
            meepio.kaer.protocol.Wire.Subscription sub=meepio.kaer.protocol.Wire.Subscription.newBuilder()
                    .setDataSetId(dataSetId).build();
            meepio.kaer.protocol.Wire.ClientReport first=meepio.kaer.protocol.Wire.ClientReport.newBuilder()
                    .setInstance("node").setBoot("boot").setSequence(1).addSubscriptions(sub).build();
            double heartbeats=registry.get("kaer.instance.reports.heartbeat").counter().count();
            double changes=registry.get("kaer.instance.reports.state.changed").counter().count();
            double duplicates=registry.get("kaer.instance.reports.duplicates").counter().count();

            // 首次报告会话行不存在，必须走完整 upsert 建行。
            service.report(SCOPE,ip,first);
            assertEquals(changes+1,registry.get("kaer.instance.reports.state.changed").counter().count(),0.0);
            assertEquals(heartbeats,registry.get("kaer.instance.reports.heartbeat").counter().count(),0.0);

            // 业务字段完全一致的心跳只刷新 seen 与 seq，不执行完整 upsert。
            db.update("UPDATE instance_report SET seen=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE name=?",dataSetId);
            service.report(SCOPE,ip,first.toBuilder().setSequence(2).build());
            assertEquals(heartbeats+1,registry.get("kaer.instance.reports.heartbeat").counter().count(),0.0);
            assertEquals(changes+1,registry.get("kaer.instance.reports.state.changed").counter().count(),0.0);
            assertEquals(Long.valueOf(2),db.queryForObject("SELECT seq FROM instance_report WHERE name=?",Long.class,dataSetId));
            assertEquals(Integer.valueOf(1),db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE name=? AND seen >= TIMESTAMPADD(SECOND,-30,CURRENT_TIMESTAMP)",Integer.class,dataSetId));

            // 旧序号报告被判定为重复，不覆盖状态也不续期。
            service.report(SCOPE,ip,first.toBuilder().setSequence(1).setSubscriptions(0,sub.toBuilder().setApplied(99)).build());
            assertEquals(duplicates+1,registry.get("kaer.instance.reports.duplicates").counter().count(),0.0);
            assertEquals(Long.valueOf(0),db.queryForObject("SELECT applied FROM instance_report WHERE name=?",Long.class,dataSetId));

            // 状态发生变化时回退完整 upsert，字段与通知状态都正确落库。
            service.report(SCOPE,ip,first.toBuilder().setSequence(3).setSubscriptions(0,sub.toBuilder()
                    .setApplied(5).setFetched(6).setLoadState("LOADED").setNotificationPending(true)).build());
            assertEquals(changes+2,registry.get("kaer.instance.reports.state.changed").counter().count(),0.0);
            Map<String,Object> row=db.queryForMap("SELECT applied,fetched,load_state,notification_pending FROM instance_report WHERE name=?",dataSetId);
            assertEquals(5L,((Number)row.get("APPLIED")).longValue());
            assertEquals(6L,((Number)row.get("FETCHED")).longValue());
            assertEquals("LOADED",row.get("LOAD_STATE"));
            assertEquals(Boolean.TRUE,row.get("NOTIFICATION_PENDING"));

            // subscription_ip 在续期节流窗口内跳过重复写入，降低同一 IP 上多实例心跳的热行竞争。
            double skipped=registry.get("kaer.instance.presence.touches.skipped").counter().count();
            db.update("UPDATE subscription_ip SET seen=TIMESTAMPADD(SECOND,-5,CURRENT_TIMESTAMP) WHERE name=?",dataSetId);
            service.report(SCOPE,ip,first.toBuilder().setSequence(4).setSubscriptions(0,sub.toBuilder()
                    .setApplied(5).setFetched(6).setLoadState("LOADED").setNotificationPending(true)).build());
            assertEquals(skipped+1,registry.get("kaer.instance.presence.touches.skipped").counter().count(),0.0);
            // 超过续期窗口（默认活跃窗口三分之一，即 10 秒）后下一次心跳恢复续期。
            db.update("UPDATE subscription_ip SET seen=TIMESTAMPADD(SECOND,-15,CURRENT_TIMESTAMP) WHERE name=?",dataSetId);
            service.report(SCOPE,ip,first.toBuilder().setSequence(5).setSubscriptions(0,sub.toBuilder()
                    .setApplied(5).setFetched(6).setLoadState("LOADED").setNotificationPending(true)).build());
            assertEquals(Integer.valueOf(1),db.queryForObject("SELECT COUNT(*) FROM subscription_ip WHERE name=? AND seen >= TIMESTAMPADD(SECOND,-5,CURRENT_TIMESTAMP)",Integer.class,dataSetId));
            // 生效版本变化不受节流限制，立即更新 last_applied 与实例安装版本。
            service.report(SCOPE,ip,first.toBuilder().setSequence(6).setSubscriptions(0,sub.toBuilder()
                    .setApplied(7).setFetched(7).setLoadState("LOADED").setNotificationPending(true)).build());
            assertEquals(Long.valueOf(7),db.queryForObject("SELECT last_applied FROM subscription_ip WHERE name=?",Long.class,dataSetId));
            assertEquals(Long.valueOf(7),db.queryForObject("SELECT applied FROM instance_report WHERE name=?",Long.class,dataSetId));
        }
    }

    @Test public void approvalPublishesOnlySelectedFieldSnapshots() throws Exception {
        SpringApplication app=new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx=app.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+SCOPE+"="+TOKEN,
                "--kaer.admins="+SCOPE+"="+UUID.randomUUID(),"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            FieldEdits edits=ctx.getBean(FieldEdits.class);
            meepio.kaer.storage.mapper.ReleaseMapper mapper=ctx.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class);
            DraftService approvals=ctx.getBean(DraftService.class);
            ReleaseService releases=ctx.getBean(ReleaseService.class);
            releases.change(SCOPE,"batch",publish(0,"3"));
            FieldEdits.Edit delete=new FieldEdits.Edit();
            delete.key="timeout"; delete.revision=1;
            edits.save(SCOPE,"batch",AUTHOR,delete);
            List<ConfigField> selectedFields=new ArrayList<>();
            for (String key:Arrays.asList("selected","later")) {
                FieldEdits.Edit edit=new FieldEdits.Edit();
                edit.revision=1; edit.key=key; edit.after=new ConfigField();
                edit.after.key=key; edit.after.value="1";
                edits.save(SCOPE,"batch",AUTHOR,edit);
                if ("selected".equals(key)) selectedFields.add(edit.after);
            }
            ReleaseCommand batch=publish(1,"");
            batch.content=null; batch.fields=selectedFields; batch.editIds=new ArrayList<>();
            for (meepio.kaer.storage.model.FieldEditRow row:mapper.pendingEdits(SCOPE,"batch",AUTHOR))
                if (!row.key.equals("later")) batch.editIds.add(row.id);
            // 两人修改同一键，各自只能提交自己持有的编辑快照。
            FieldEdits.Edit parallel = new FieldEdits.Edit();
            parallel.revision=1; parallel.key="timeout"; parallel.after=new ConfigField();
            parallel.after.key="timeout"; parallel.after.value="8";
            edits.save(SCOPE,"batch",REVIEWER,parallel);
            assertEquals(1,mapper.pendingEdits(SCOPE,"batch",REVIEWER).size());
            assertThrows(org.springframework.web.server.ResponseStatusException.class,
                    () -> approvals.create(SCOPE,"batch",REVIEWER,batch));
            assertThrows(org.springframework.web.server.ResponseStatusException.class,
                    () -> releases.change(SCOPE,"batch",batch,REVIEWER));
            String draft=approvals.create(SCOPE,"batch",AUTHOR,batch).get("id");
            assertEquals(3,mapper.pendingEdits(SCOPE,"batch",AUTHOR).size());
            approvals.approve(SCOPE,draft,REVIEWER);
            assertEquals("selected",ConfigField.decode(mapper.snapshot(SCOPE,"batch",2)).get(0).key);
            assertEquals(1,ConfigField.decode(mapper.snapshot(SCOPE,"batch",2)).size());
            assertEquals("timeout",mapper.pendingEdits(SCOPE,"batch",REVIEWER).get(0).key);
            assertEquals("later",mapper.pendingEdits(SCOPE,"batch",AUTHOR).get(0).key);
            assertEquals(1,mapper.pendingEdits(SCOPE,"batch",AUTHOR).size());
        }
    }

    /** 通过反射同步触发一次分发轮询，关闭后台定时器后用于确定性验证扫描与核对队列。 */
    private static void pollDistribution(Distribution distribution) throws Exception {
        java.lang.reflect.Method poll = Distribution.class.getDeclaredMethod("poll");
        poll.setAccessible(true);
        poll.invoke(distribution);
    }

    /** 分发节点只扫描本节点订阅工作空间内的变更，无关工作空间的发布不增加扫描计数。 */
    @Test public void distributionFiltersChangesByActiveScopes() throws Exception {
        String otherScope = "a/orders/test";
        Path cache = Files.createTempDirectory("kaer-filtered-change-");
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.distribution.poll-ms=600000",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            String dataSetId = "filtered";
            releases.change(SCOPE, dataSetId, publish(0, "1"));
            releases.change(otherScope, dataSetId, publish(0, "other-1"));
            String address = "127.0.0.1:" + distribution.listeningPort();
            io.micrometer.prometheus.PrometheusMeterRegistry registry =
                    ctx.getBean(io.micrometer.prometheus.PrometheusMeterRegistry.class);
            try (KaerClient client = new KaerClient(new DirectEndpoints(address), TOKEN, "filter-prod", false, cache)) {
                client.subscribe(dataSetId);
                client.start(5000, 0);
                pollDistribution(distribution);
                double scannedBefore = registry.get("kaer.distribution.changes.scanned").counter().count();

                // 其他工作空间连续发布两条，本节点没有任何订阅，不应读取这些变更明细。
                releases.change(otherScope, dataSetId, publish(1, "other-2"));
                releases.change(otherScope, dataSetId, publish(2, "other-3"));
                // 本节点订阅的工作空间只发布一条，应只消费这一条。
                releases.change(SCOPE, dataSetId, publish(1, "2"));
                pollDistribution(distribution);
                double scannedAfter = registry.get("kaer.distribution.changes.scanned").counter().count();
                assertEquals(1.0, scannedAfter - scannedBefore, 0.0);

                KaerConfig config = client.getConfig(dataSetId);
                await(() -> config.health().installedVersion == 2 && config.health().isHealthy());
                assertEquals("2", config.getString("timeout", null));
            }
        }
    }

    /** 变更驱动的下行通知会在进入分发线程池前增加随机抖动，避免海量连接同一时刻被唤醒。 */
    @Test public void changeNotificationsUseJitterBeforeDispatch() throws Exception {
        Path cache = Files.createTempDirectory("kaer-jitter-notify-");
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.distribution.poll-ms=600000",
                "--kaer.distribution.notify-jitter-ms=60",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            String dataSetId = "jittered";
            releases.change(SCOPE, dataSetId, publish(0, "1"));
            String address = "127.0.0.1:" + distribution.listeningPort();
            io.micrometer.prometheus.PrometheusMeterRegistry registry =
                    ctx.getBean(io.micrometer.prometheus.PrometheusMeterRegistry.class);
            try (KaerClient client = new KaerClient(new DirectEndpoints(address), TOKEN, "jitter-prod", false, cache)) {
                client.subscribe(dataSetId);
                client.start(5000, 0);
                KaerConfig config = client.getConfig(dataSetId);
                await(() -> config.health().installedVersion == 1 && config.health().isHealthy());
                double jitteredBefore = registry.get("kaer.distribution.notifications.jittered").counter().count();

                releases.change(SCOPE, dataSetId, publish(1, "2"));
                pollDistribution(distribution);

                await(() -> config.health().installedVersion == 2 && config.health().isHealthy());
                assertTrue(registry.get("kaer.distribution.notifications.jittered").counter().count() > jitteredBefore);
                assertTrue(registry.get("kaer.distribution.notification.jitter").summary().totalAmount() > 0.0);
                assertEquals("2", config.getString("timeout", null));
            }
        }
    }

    /** 全量核对队列按配置集订阅键排队，同一配置集下多个连接只占一个队列项。 */
    @Test public void reconcileQueueTracksDataSetSubscriptions() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        List<KaerClient> clients = new ArrayList<>();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.distribution.poll-ms=600000",
                "--kaer.distribution.reconcile-batch-size=1",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            String address = "127.0.0.1:" + distribution.listeningPort();
            releases.change(SCOPE, "orders", publish(0, "1"));
            releases.change(SCOPE, "limits", publish(0, "1"));
            io.micrometer.prometheus.PrometheusMeterRegistry registry =
                    ctx.getBean(io.micrometer.prometheus.PrometheusMeterRegistry.class);
            try {
                for (int i = 0; i < 3; i++) {
                    Path cache = Files.createTempDirectory("kaer-reconcile-queue-" + i + "-");
                    KaerClient client = new KaerClient(new DirectEndpoints(address), TOKEN,
                            "reconcile-" + i, false, cache);
                    clients.add(client);
                    client.subscribe("orders");
                    client.subscribe("limits");
                    client.start(5000, 0);
                }
                await(() -> registry.get("kaer.distribution.active.watches").gauge().value() == 3.0
                        && registry.get("kaer.distribution.active.subscriptions").gauge().value() == 6.0);
                // 首次轮询初始化游标后启动一轮全量核对：队列项是 2 个配置集订阅键，而非 3 条连接。
                pollDistribution(distribution);
                assertEquals(1.0, registry.get("kaer.distribution.reconcile.queue").gauge().value(), 0.0);
                pollDistribution(distribution);
                assertEquals(0.0, registry.get("kaer.distribution.reconcile.queue").gauge().value(), 0.0);
            } finally {
                for (KaerClient client : clients) client.close();
            }
        }
    }

    /** 为异步推送、实例上报和跨机房同步提供有上限的轮询等待。 */
    private static void await(BooleanSupplier assertion) throws Exception {
        long until=System.currentTimeMillis()+10000;
        while (!assertion.getAsBoolean() && System.currentTimeMillis()<until) Thread.sleep(100);
        assertTrue(assertion.getAsBoolean());
    }
    /** 验证幂等发布、回滚生成新版本、SDK 生效上报、Spring 热刷新以及服务端关闭后的缓存启动。 */
    @Test public void publishApplyRollbackAndOfflineRestart() throws Exception {
        Path cache=Files.createTempDirectory("kaer-test-");
        SpringApplication app=new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        String admin=UUID.randomUUID().toString();
        String scopeEntry=SCOPE+"=";
        String address;
        try (ConfigurableApplicationContext ctx=app.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+scopeEntry+TOKEN,
                "--kaer.admins="+scopeEntry+admin,"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            ReleaseService releaseService=ctx.getBean(ReleaseService.class);
            address="127.0.0.1:"+ctx.getBean(Distribution.class).listeningPort();
            DraftService drafts = ctx.getBean(DraftService.class);
            String id = drafts.create(SCOPE, "approval", AUTHOR, publish(0, "3")).get("id");
            assertEquals(Boolean.TRUE, drafts.list(SCOPE,AUTHOR).get(0).get("submittedByMe"));
            assertEquals(Boolean.FALSE, drafts.list(SCOPE,REVIEWER).get(0).get("submittedByMe"));
            assertEquals(403, assertThrows(org.springframework.web.server.ResponseStatusException.class,
                    () -> drafts.approve(SCOPE,id,AUTHOR)).getRawStatusCode());
            assertEquals("SUBMITTED", drafts.list(SCOPE,AUTHOR).get(0).get("state"));
            assertEquals(1L, drafts.approve(SCOPE, id, REVIEWER).get("VERSION"));
            assertEquals("RELEASED", drafts.list(SCOPE,AUTHOR).get(0).get("state"));
            // 同名实例在不同 IP 上分别命中稳定/候选，扩量不生成新的内容快照。
            releaseService.change(SCOPE,"ip-gray",publish(0,"stable"));
            ReleaseCommand targeted = publish(1,"candidate");
            targeted.grayIps = Arrays.asList("127.0.0.1","::1");
            meepio.kaer.storage.mapper.InstanceMapper ips = ctx.getBean(meepio.kaer.storage.mapper.InstanceMapper.class);
            assertThrows(org.springframework.web.server.ResponseStatusException.class, () -> releaseService.change(SCOPE,"ip-gray",targeted));
            for (String ip : Arrays.asList("127.0.0.1","::1","127.0.0.2"))
                ips.report(reportRow("ip-gray","node-"+ip,"boot",1,ip));
            releaseService.change(SCOPE,"ip-gray",targeted);
            SnapshotService routing = ctx.getBean(SnapshotService.class);
            assertEquals(2L,routing.target(SCOPE,"ip-gray","node","127.0.0.1").getVersion());
            assertEquals(1L,routing.target(SCOPE,"ip-gray","node","127.0.0.2").getVersion());
            ReleaseCommand addIp = publish(2,"");
            addIp.action="expand"; addIp.grayIps=Collections.singletonList("127.0.0.2");
            releaseService.change(SCOPE,"ip-gray",addIp);
            assertEquals(2L,routing.target(SCOPE,"ip-gray","node","127.0.0.2").getVersion());
            // 最后一个在线 IP 加入后，后续上线的地址直接取到稳定版本。
            assertEquals(2L,releaseService.change(SCOPE,"ip-gray",addIp).get("VERSION"));
            assertEquals(2L,routing.target(SCOPE,"ip-gray","node","127.0.0.3").getVersion());
            ReleaseCommand first=publish(0,"3");
            assertEquals(1L,releaseService.change(SCOPE,"order",first).get("VERSION"));
            assertEquals(1L,releaseService.change(SCOPE,"order",first).get("VERSION"));
            AtomicReference<String> effective=new AtomicReference<>();
            try (KaerClient client=new KaerClient(new DirectEndpoints(address),TOKEN,"node1",false,cache)) {
                client.subscribe("order",values->effective.set(values.get("timeout")));
                client.start(8000,0);
                assertEquals("3",effective.get());
                releaseService.change(SCOPE,"order",publish(1,"5"));
                await(()->"5".equals(effective.get()));
                ReleaseCommand rollback=publish(2,"");
                rollback.action="rollback"; rollback.sourceVersion=1;
                releaseService.change(SCOPE,"order",rollback);
                await(()->"3".equals(effective.get()));
                await(()->ctx.getBean(meepio.kaer.storage.mapper.InstanceMapper.class).activeReports(SCOPE,"order",30).stream().anyMatch(r->Long.valueOf(3).equals(r.get("APPLIED"))));
            }
            meepio.kaer.storage.mapper.InstanceMapper reports = ctx.getBean(meepio.kaer.storage.mapper.InstanceMapper.class);
            reports.report(reportRow("activity","node1","old",1,"127.0.0.1"));
            ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class).update(
                    "UPDATE instance_report SET seen=TIMESTAMPADD(SECOND,-60,CURRENT_TIMESTAMP) WHERE name='activity'");
            reports.report(reportRow("activity","node1","current",1,"127.0.0.1"));
            assertEquals(2,reports.activeReports(SCOPE,"activity",120).size());
            List<Map<String,Object>> active = reports.activeReports(SCOPE,"activity",30);
            assertEquals(1,active.size());
            assertEquals("current",active.get(0).get("BOOT"));
            assertEquals("old",reports.offlineReports(SCOPE,"activity",30,0).get(0).get("BOOT"));
            assertEquals(0,reports.purgeExpired(30));
            reports.report(reportRow("activity","node1","old",2,"127.0.0.2"));
            assertTrue(reports.offlineReports(SCOPE,"activity",30,0).isEmpty());
            ctx.getBean(org.springframework.jdbc.core.JdbcTemplate.class).update(
                    "UPDATE instance_report SET seen=TIMESTAMPADD(DAY,-31,CURRENT_TIMESTAMP) WHERE boot='old'");
            assertEquals(1,reports.purgeExpired(30));
            assertEquals(1,reports.activeReports(SCOPE,"activity",30).size());
            releaseService.change(SCOPE, "limits", publish(0, "20"));
            SpringApplication consumer=new SpringApplication(ConsumerConfig.class);
            consumer.setWebApplicationType(WebApplicationType.NONE);
            try (ConfigurableApplicationContext boot=consumer.run("--spring.config.import=kaer:order+limits", "--timeout=99",
                    "--kaer.instance=starter-test","--kaer.endpoints="+address,"--kaer.token="+TOKEN,
                    "--kaer.tls=false","--kaer.cache-dir="+cache,"--kaer.startup-timeout-ms=8000")) {
                assertEquals("99",boot.getEnvironment().getProperty("timeout"));
                assertNull(boot.getEnvironment().getProperty("rules"));
                assertEquals("3",boot.getEnvironment().getProperty("[order].timeout"));
                assertEquals("20",boot.getEnvironment().getProperty("[limits].timeout"));
                TimeoutPolicy policy = boot.getBean(TimeoutPolicy.class);
                Changes changes = boot.getBean(Changes.class);
                assertTrue(policy.rules.isEmpty());
                assertEquals("3", policy.timeout());
                assertEquals(20, policy.limit());
                ReleaseCommand structured = publish(3, "");
                structured.content = null;
                String rulesText = "[\n  {\"limit\":8}\n]";
                structured.fields = Arrays.asList(field("timeout", ConfigField.Format.STRING, "8"),
                        field("rules", ConfigField.Format.JSON, rulesText), field("xml", ConfigField.Format.XML, "<limit>8</limit>"),
                        field("yaml", ConfigField.Format.YAML, "limits:\n  - 8\n"));
                releaseService.change(SCOPE, "order", structured);
                await(() -> policy.rules.size() == 1 && policy.rules.get(0).limit == 8);
                assertEquals(rulesText, boot.getEnvironment().getProperty("rules"));
                assertEquals(rulesText, boot.getEnvironment().getProperty("[order].rules"));
                assertEquals("8", boot.getBean("kaer:order", KaerConfig.class).getString("timeout", null));
                await(() -> "8".equals(policy.timeout()) && changes.timeouts.get() == 1);
                releaseService.change(SCOPE, "limits", publish(1, "21"));
                await(() -> policy.limit() == 21);
                assertEquals(1, changes.timeouts.get());
                // JSON 转换失败使本批 Spring 通知失败，整集快照仍已安装。
                ReleaseCommand unrelated = publish(4, "8");
                unrelated.content += "\nother=on\nrules=[true]";
                releaseService.change(SCOPE, "order", unrelated);
                KaerConfig bootOrder = boot.getBean("kaer:order", KaerConfig.class);
                await(() -> bootOrder.health().notifyFailedVersion == 5);
                assertEquals("on", bootOrder.getRequired("other"));
                assertEquals(0, changes.other.get());
                assertEquals(1, changes.timeouts.get());
                assertEquals(8, policy.rules.get(0).limit);
                ReleaseCommand deleted = publish(5, "");
                deleted.content = "other=on";
                releaseService.change(SCOPE, "order", deleted);
                await(() -> "fallback".equals(policy.timeout()) && changes.timeouts.get() == 2);
                assertTrue(policy.rules.isEmpty());
                ReleaseCommand restore = publish(6, "");
                restore.action = "rollback";
                restore.sourceVersion = 4;
                releaseService.change(SCOPE, "order", restore);
                await(() -> policy.rules.size() == 1 && policy.rules.get(0).limit == 8);
                List<ConfigField> restored = ConfigField.decode(ctx.getBean(SnapshotService.class).snapshot(SCOPE, "order", 7));
                assertTrue(restored.stream().anyMatch(f -> f.format == ConfigField.Format.JSON && rulesText.equals(f.value)));
            }
        }
        // 使用 node1 原有凭证与缓存路径启动；它的最后一次在线快照来自回滚之后。
        try (KaerClient offline=new KaerClient(new DirectEndpoints(address),TOKEN,"node1",false,cache)) {
            offline.subscribe("order",props->{}).start(2000,60000);
            assertEquals("3",offline.current("order").get("timeout"));
        }
    }
    @Test public void nativeOpenLoadsAllSetsBeforeReturning() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext server = app.run("--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = server.getBean(ReleaseService.class);
            releases.change(SCOPE, "order", publish(0, "3"));
            releases.change(SCOPE, "limits", publish(0, "12"));
            Properties deployment = new Properties();
            deployment.setProperty("kaer.endpoints", "127.0.0.1:" + server.getBean(Distribution.class).listeningPort());
            deployment.setProperty("kaer.instance", "native-open");
            deployment.setProperty("kaer.token", TOKEN);
            deployment.setProperty("kaer.tls", "false");
            deployment.setProperty("kaer.cache-dir", Files.createTempDirectory("kaer-open-").toString());
            Map<String,String> previous = new HashMap<>();
            try {
                for (String name : deployment.stringPropertyNames()) {
                    previous.put(name, System.setProperty(name, deployment.getProperty(name)));
                }
                try (KaerBootstrap client = KaerBootstrap.start("order", "limits")) {
                    KaerConfig order = client.getConfig("order");
                    assertEquals("3", order.getString("timeout", null));
                    assertEquals("12", client.getConfig("limits").getString("timeout", null));
                    releases.change(SCOPE, "order", publish(1, "9"));
                    await(() -> "9".equals(order.getString("timeout", null)));
                }
                System.setProperty("kaer.token", UUID.randomUUID().toString());
                try (KaerBootstrap ignored = KaerBootstrap.start("order")) {
                    fail("Invalid credentials must fail startup");
                } catch (java.util.concurrent.ExecutionException failure) {
                    assertEquals(io.grpc.Status.Code.UNAUTHENTICATED,
                            io.grpc.Status.fromThrowable(failure.getCause()).getCode());
                }
            } finally {
                previous.forEach((name, value) -> {
                    if (value == null) System.clearProperty(name);
                    else System.setProperty(name, value);
                });
            }
        }
    }

    @Test public void slowCallbacksKeepReportingAndOptionalDataCanArriveLater() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext server = app.run("--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            DirectEndpoints endpoints = new DirectEndpoints("127.0.0.1:" + server.getBean(Distribution.class).listeningPort());
            ReleaseService releases = server.getBean(ReleaseService.class);
            org.springframework.jdbc.core.JdbcTemplate db = server.getBean(org.springframework.jdbc.core.JdbcTemplate.class);
            releases.change(SCOPE, "order", publish(0, "1"));
            CountDownLatch installing = new CountDownLatch(1);
            CountDownLatch resumeInstall = new CountDownLatch(1);
            CountDownLatch resumeListener = new CountDownLatch(1);
            List<String> received = new CopyOnWriteArrayList<>();
            try (KaerClient client = new KaerClient(endpoints, TOKEN, "slow", false, Files.createTempDirectory("kaer-slow"))) {
                client.subscribeOptional("later").subscribe("order", values -> {
                    if ("2".equals(values.get("timeout"))) {
                        installing.countDown();
                        waitForGate(resumeInstall);
                    }
                });
                KaerConfig order = client.getConfig("order");
                java.util.concurrent.atomic.AtomicBoolean fail = new java.util.concurrent.atomic.AtomicBoolean(true);
                order.onChange(event -> {
                    if (event.isInitial()) return;
                    received.add("batch1");
                    if (fail.get()) throw new IllegalStateException("listener failure");
                });
                order.onChange(event -> {
                    if (!event.isInitial()) received.add("batch2");
                });
                order.onChange("timeout", change -> {
                      received.add("key1-" + change.current);
                      if (change.previous == null) waitForGate(resumeListener);
                });
                order.onChange("timeout", change -> received.add("key2-" + change.current));
                client.start(8000, 0);
                assertEquals("default", client.getConfig("later").getString("timeout", "default"));
                await(() -> received.contains("key1-1"));
                releases.change(SCOPE, "order", publish(1, "2"));
                assertTrue(installing.await(5, TimeUnit.SECONDS));
                String query = " FROM instance_report WHERE instance='slow' AND name='order' AND applied=1";
                await(() -> db.queryForObject("SELECT COUNT(*)" + query, Integer.class) == 1);
                long sequence = db.queryForObject("SELECT seq" + query, Long.class);
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (db.queryForObject("SELECT seq" + query, Long.class) <= sequence && System.nanoTime() < until) {
                    Thread.sleep(100);
                }
                assertTrue("heartbeat while install is blocked", db.queryForObject("SELECT seq" + query, Long.class) > sequence);
                resumeInstall.countDown();
                await(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance='slow' AND name='order' AND applied=2 AND notification_pending=true", Integer.class) == 1);
                releases.change(SCOPE, "later", publish(0, "9"));
                await(() -> "9".equals(client.getConfig("later").getString("timeout", "default")));
                // v1 的回调仍占用工作线程，v2 已安装并积压。此时登记只可收到 v2 基线及 v3。
                List<String> late = new CopyOnWriteArrayList<>();
                order.onChange("timeout", change -> late.add(change.previous + "->" + change.current));
                releases.change(SCOPE, "order", publish(2, "3"));
                await(() -> "3".equals(order.getString("timeout", null)));
                resumeListener.countDown();
                await(() -> late.size() == 2);
                assertEquals(Arrays.asList("null->2", "2->3"), late);
                await(() -> received.size() == 10);
                assertEquals(Arrays.asList("key1-1", "key2-1", "batch1", "batch2", "key1-2", "key2-2", "batch1", "batch2", "key1-3", "key2-3"), received);
                String v3 = "SELECT COUNT(*) FROM instance_report WHERE instance='slow' AND name='order' AND applied=3 AND load_state='LOADED'";
                await(() -> db.queryForObject(v3 + " AND notify_failed_version=3 AND notify_error='IllegalStateException'", Integer.class) == 1);
                fail.set(false);
                order.retryNotifications();
                await(() -> db.queryForObject(v3 + " AND notified=3 AND notification_pending=false AND notify_failed_version=0 AND notify_error=''", Integer.class) == 1);

                // 已追平 v3 后注册慢监听，即使两个版本号一致也必须上报处理中。
                CountDownLatch baseline = new CountDownLatch(1);
                try {
                    order.onChange("timeout", change -> waitForGate(baseline));
                    await(() -> db.queryForObject(v3 + " AND notified=3 AND notification_pending=true", Integer.class) == 1);
                } finally {
                    baseline.countDown();
                }
                await(() -> db.queryForObject(v3 + " AND notified=3 AND notification_pending=false", Integer.class) == 1);
            } finally {
                resumeListener.countDown();
                resumeInstall.countDown();
            }
        }
    }

    private static void waitForGate(CountDownLatch gate) {
        try {
            if (!gate.await(45, TimeUnit.SECONDS)) throw new IllegalStateException("gate timed out");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    /** 使用同一服务端分别验证普通对象显式绑定和非 Boot ApplicationContext 的热刷新。 */
    @Test public void refreshesPlainObjectsAndStandaloneSpring() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        Path cache = Files.createTempDirectory("kaer-bindings-");
        try (ConfigurableApplicationContext server = app.run("--kaer.release.local-only=true","--kaer.grpc.port=0", "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(), "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            DirectEndpoints endpoints = new DirectEndpoints("127.0.0.1:" + server.getBean(Distribution.class).listeningPort());
            ReleaseService releases = server.getBean(ReleaseService.class);
            releases.change(SCOPE, "order", publish(0, "3"));
            releases.change(SCOPE, "limits", publish(0, "12"));
            try (KaerClient sdk = new KaerClient(endpoints, TOKEN, "plain", false, cache);
                 org.springframework.context.annotation.AnnotationConfigApplicationContext context =
                         new org.springframework.context.annotation.AnnotationConfigApplicationContext()) {
                TimeoutPolicy plain = new TimeoutPolicy();
                NativeChanges sdkChanges = new NativeChanges();
                AtomicReference<KeyChanges> lastTimeoutChange = new AtomicReference<>();
                KeyChangeListener timeoutListener = lastTimeoutChange::set;
                sdk.subscribe("order").subscribe("limits");
                sdk.getConfig("order").onChange("timeout", timeoutListener);
                sdk.bind(plain).bind(sdkChanges).start(8000, 0);
                KaerConfig order = sdk.getConfig("order");
                KaerConfig limits = sdk.getConfig("limits");
                Map<String, String> original = order.snapshot();
                assertEquals("3", order.getString("timeout", "fallback"));
                assertEquals("12", limits.getString("timeout", "fallback"));
                await(() -> lastTimeoutChange.get() != null);
                assertEquals(KeyChanges.Type.ADDED, lastTimeoutChange.get().type);
                assertEquals(0, sdkChanges.count.get());
                Map<String,Object> deployment = new HashMap<>();
                deployment.put("[order].timeout", "local");
                deployment.put("timeout", "local-global");
                deployment.put("kaer.property-precedence", "kaer-first");
                deployment.put("kaer.data-set-ids", "order, limits");
                deployment.put("kaer.optional-data-set-ids", "marketing");
                deployment.put("kaer.endpoints", "127.0.0.1:" + server.getBean(Distribution.class).listeningPort());
                deployment.put("kaer.instance", "standalone-spring");
                deployment.put("kaer.token", TOKEN);
                deployment.put("kaer.tls", false);
                deployment.put("kaer.cache-dir", cache.toString());
                context.getEnvironment().getPropertySources().addLast(
                        new org.springframework.core.env.MapPropertySource("deployment", deployment));
                context.register(StandaloneConsumer.class, TimeoutPolicy.class, Changes.class, NativeChanges.class);
                context.refresh();
                TimeoutPolicy bean = context.getBean(TimeoutPolicy.class);
                StandaloneConsumer consumer = context.getBean(StandaloneConsumer.class);
                assertEquals("default", consumer.message);
                assertFalse(context.getBean("kaer:marketing", KaerConfig.class).health().hasSnapshot());
                ReleaseCommand marketing = publish(0, "");
                marketing.content = "message=hello";
                releases.change(SCOPE, "marketing", marketing);
                await(() -> "hello".equals(consumer.message));
                assertEquals("hello", context.getEnvironment().getProperty("[marketing].message"));
                assertEquals("3", consumer.order.getString("timeout", null));
                assertEquals("3", consumer.timeout);
                assertEquals("3", consumer.mergedTimeout);
                assertEquals("3", plain.timeout());
                assertEquals(12, plain.limit());
                assertEquals("3", bean.timeout());
                ReleaseCommand update = publish(1, "9");
                update.content += "\nrules=[{\"limit\":7}]\nnote=";
                releases.change(SCOPE, "order", update);
                await(() -> plain.rules.size() == 1 && plain.rules.get(0).limit == 7 && bean.rules.size() == 1
                        && context.getBean(Changes.class).timeouts.get() == 1);
                await(() -> sdkChanges.count.get() == 1 && context.getBean(NativeChanges.class).count.get() == 1);
                await(() -> lastTimeoutChange.get().type == KeyChanges.Type.MODIFIED);
                assertEquals("3", lastTimeoutChange.get().previous);
                assertEquals("9", lastTimeoutChange.get().current);
                for (NativeChanges observed : Arrays.asList(sdkChanges, context.getBean(NativeChanges.class))) {
                    KaerConfigChangedEvent event = observed.last;
                    assertEquals("3", event.getChange("timeout").getOldValue());
                    assertEquals("9", event.getChange("timeout").getNewValue());
                    assertEquals(ConfigChange.Type.MODIFIED, event.getChange("timeout").getType());
                    assertEquals(ConfigChange.Type.ADDED, event.getChange("note").getType());
                    assertNull(event.getChange("note").getOldValue());
                    assertEquals("", event.getChange("note").getNewValue());
                }
                assertEquals("9", order.getString("timeout", "fallback"));
                assertEquals("3", original.get("timeout"));
                assertEquals("", order.getString("note", "fallback"));
                assertNull(sdkChanges.fromLimits);
                assertNull(context.getBean(NativeChanges.class).fromLimits);
                assertEquals("9", plain.timeout());
                assertEquals("9", consumer.timeout);
                assertEquals("9", consumer.mergedTimeout);
                assertEquals(7, bean.rules.get(0).limit);
                ReleaseCommand deleted = publish(2, "");
                deleted.content = "";
                releases.change(SCOPE, "order", deleted);
                await(() -> "fallback".equals(plain.timeout()) && plain.rules.isEmpty()
                        && "fallback".equals(bean.timeout()) && bean.rules.isEmpty() && "local".equals(consumer.timeout) && "12".equals(consumer.mergedTimeout));
                assertEquals("fallback", order.getString("timeout", "fallback"));
                assertEquals("12", limits.getString("timeout", "fallback"));
                // order 删除 timeout 后立即回退到本地限定名；limits 的同名键仍然独立。
                ReleaseCommand clearLimits = publish(1, "");
                clearLimits.content = "";
                releases.change(SCOPE, "limits", clearLimits);
                await(() -> "local-global".equals(consumer.mergedTimeout));
                assertEquals("local", consumer.timeout);
                await(() -> sdkChanges.count.get() == 2 && context.getBean(NativeChanges.class).count.get() == 2);
                await(() -> sdkChanges.fromLimits != null);
                assertEquals("12", sdkChanges.fromLimits.getChange("timeout").getOldValue());
                KaerConfig springLimits = context.getBean("kaer:limits", KaerConfig.class);
                await(() -> springLimits.health().notifyFailedVersion > 0);
                assertNull(context.getBean(NativeChanges.class).fromLimits);
                assertEquals(12, bean.limit());
                for (NativeChanges observed : Arrays.asList(sdkChanges, context.getBean(NativeChanges.class))) {
                    assertEquals("order",observed.last.getDataSetId());
                    ConfigChange deletion = observed.last.getChange("timeout");
                    assertEquals(ConfigChange.Type.DELETED, deletion.getType());
                    assertEquals("9", deletion.getOldValue());
                    assertNull(deletion.getNewValue());
                }
                // 同一批绑定转换失败时，两种业务监听都暂停；后续合法版本恢复通知。
                java.util.concurrent.atomic.AtomicInteger events = new java.util.concurrent.atomic.AtomicInteger();
                context.addApplicationListener((meepio.kaer.spring.KaerConfigChangedEvent event) -> {
                    if ("order".equals(event.getDataSetId())) events.incrementAndGet();
                });
                ReleaseCommand invalid = publish(3, "11");
                invalid.content += "\nworkers=invalid";
                releases.change(SCOPE, "order", invalid);
                await(() -> consumer.order.health().notifyFailedVersion > 0);
                assertEquals("invalid", consumer.order.getRequired("workers"));
                assertEquals(2, consumer.workers);
                assertEquals(2, context.getBean(NativeChanges.class).count.get());
                assertEquals(0, events.get());
                ReleaseCommand valid = publish(4, "12");
                valid.content += "\nworkers=7";
                releases.change(SCOPE, "order", valid);
                await(() -> consumer.order.health().isHealthy() && consumer.workers == 7);
                assertEquals(3, context.getBean(NativeChanges.class).count.get());
                assertEquals(1, events.get());
                context.close();
                assertFalse(context.getEnvironment().getPropertySources().contains("kaer:order"));
            }
        }
    }

    /** 业务应用唯一的启用入口，处理器和客户端生命周期均由 kaer-spring 管理。 */
    @meepio.kaer.spring.EnableKaerConfig
    static class StandaloneConsumer {
        private final KaerConfig order;

        StandaloneConsumer(@org.springframework.beans.factory.annotation.Qualifier("kaer:order") KaerConfig order) {
            this.order = order;
        }

        @org.springframework.beans.factory.annotation.Value("${timeout}")
        private volatile String mergedTimeout;
        @org.springframework.beans.factory.annotation.Value("${[marketing].message:default}")
        private volatile String message;
        @org.springframework.beans.factory.annotation.Value("${[order].workers:2}")
        private volatile int workers;
        @org.springframework.beans.factory.annotation.Value("${[order].timeout}")
        private volatile String timeout;
    }

    /** 分别验证三个优先级模式的初次注入、更新和删除回退，同时检查命令行覆盖与专属注解的取值来源。 */
    @Test public void valueFollowsDeploymentPrecedenceAfterPublishAndDeletion() throws Exception {
        Path dir = Files.createTempDirectory("kaer-precedence-");
        Path local = dir.resolve("application.properties");
        String scopeEntry = SCOPE + "=";
        SpringApplication server = new SpringApplication(KaerServer.class);
        server.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = server.run("--kaer.release.local-only=true","--kaer.grpc.port=0", "--kaer.clients=" + scopeEntry + TOKEN,
                "--kaer.admins=" + scopeEntry + UUID.randomUUID(), "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            String address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            for (String mode : Arrays.asList("local-first", "kaer-first", "spring-default")) {
                String dataSetId = "order";
                long base = ctx.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).history(SCOPE, dataSetId).size();
                ReleaseCommand first = publish(base, "3");
                first.content += "\nother=remote\nkaer.property-precedence=local-first";
                releases.change(SCOPE, dataSetId, first);
                Files.write(local, Arrays.asList("spring.config.import=kaer:order", "timeout=local", "other=local",
                        "kaer.property-precedence=" + mode), java.nio.charset.StandardCharsets.UTF_8);
                SpringApplication consumer = new SpringApplication(PrecedenceConsumer.class);
                consumer.setWebApplicationType(WebApplicationType.NONE);
                try (ConfigurableApplicationContext boot = consumer.run("--spring.config.location=" + local.toUri(),
                        "--other=cli", "--kaer.instance=precedence", "--kaer.endpoints=" + address,
                        "--kaer.token=" + TOKEN, "--kaer.tls=false", "--kaer.cache-dir=" + dir)) {
                    BoundValues values = boot.getBean(BoundValues.class);
                    boolean localFirst = "local-first".equals(mode);
                    assertEquals(localFirst ? "local" : "3", values.timeout());
                    assertEquals("3", values.remote());
                    assertEquals("cli", values.override());
                    releases.change(SCOPE, dataSetId, publish(base + 1, "8"));
                    await(() -> "8".equals(values.remote()) && (localFirst ? "local" : "8").equals(values.timeout()));
                    ReleaseCommand deleted = publish(base + 2, "");
                    deleted.content = "";
                    releases.change(SCOPE, dataSetId, deleted);
                    await(() -> "absent".equals(values.remote()) && "local".equals(values.timeout()));
                }
            }
        }
    }

    /** 仅装载 Starter 和用于观察不同属性源的 Bean，无需消费者数据源。 */
    @org.springframework.boot.autoconfigure.EnableAutoConfiguration(exclude = org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration.class)
    static class PrecedenceConsumer {
        @org.springframework.context.annotation.Bean
        public BoundValues boundValues() { return new BoundValues(); }
    }

    /** 在同一个 Bean 并列观察 Spring 合并环境、命令行和 Kaer 配置集。 */
    public static class BoundValues {
        @org.springframework.beans.factory.annotation.Value("${timeout}") private volatile String timeout;
        @org.springframework.beans.factory.annotation.Value("${other}") private String override;
        @meepio.kaer.core.annotation.KaerValue(dataSetId = "order", key = "timeout", defaultValue = "absent") private volatile String remote;
        public String timeout() { return timeout; }
        public String remote() { return remote; }
        public String override() { return override; }
    }

    /** 构造结构化发布输入，在编码和回显测试中保留原始文本。 */
    private static ConfigField field(String key, ConfigField.Format format, String value) {
        ConfigField field = new ConfigField();
        field.key = key;
        field.format = format;
        field.value = value;
        return field;
    }

    /** 验证无效结构化字段被拒绝，并检查含转义字符的字段经快照往返后仍能还原。 */
    @Test public void validatesStructuredFieldsAndRoundTripsLiteralText() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper json = new com.fasterxml.jackson.databind.ObjectMapper();
        ReleaseCommand cmd = publish(0, "");
        cmd.content = null;
        for (ConfigField bad : Arrays.asList(field("a", ConfigField.Format.XML, "<a>"), field("a", ConfigField.Format.JSON, "{} []"),
                field("a", ConfigField.Format.YAML, "x: [1"), field("a", ConfigField.Format.JSON, ""))) {
            cmd.fields = Collections.singletonList(bad);
            try {
                ConfigField.encode(cmd, json);
                fail("Accepted malformed " + bad.format);
            } catch (org.springframework.web.server.ResponseStatusException expected) {
                assertEquals(400, expected.getRawStatusCode());
            }
        }
        String raw = "  #中文\r\n\t!a:b=c\\";
        cmd.fields = Collections.singletonList(field(" a:b", ConfigField.Format.STRING, raw));
        ConfigField result = ConfigField.decode(ConfigField.encode(cmd, json)).get(0);
        assertEquals(" a:b", result.key);
        assertEquals(raw, result.value);
        Rule rule = new Rule();
        rule.limit = 4;
        assertEquals(4, KaerJson.read(KaerJson.write(rule), Rule.class).limit);
    }

    /** 在事务最后一步制造唯一键冲突，验证审批、计划、快照与发布记录全部回滚。 */
    @Test public void failedReplicationEventRollsBackApprovedRelease() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run("--kaer.release.local-only=true","--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releaseService = ctx.getBean(ReleaseService.class);
            DraftService drafts = ctx.getBean(DraftService.class);
            releaseService.change(SCOPE, "order", publish(0, "3"));
            String id = drafts.create(SCOPE, "order", AUTHOR, publish(1, "5")).get("id");
            // 提前占用修订 2 的日志主键，使审批事务在最后写入复制事件时失败。
            ctx.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).appendEvent(SCOPE, "order", 2L, "{}");
            try {
                drafts.approve(SCOPE, id, REVIEWER);
                fail("Expected duplicate replication revision");
            } catch (org.springframework.dao.DuplicateKeyException expected) {
                assertEquals("SUBMITTED", drafts.list(SCOPE,AUTHOR).get(0).get("state"));
                assertEquals(1, ctx.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).history(SCOPE, "order").size());
                assertEquals(1L, ctx.getBean(SnapshotService.class).target(SCOPE, "order", "node").getVersion());
                assertNull(ctx.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).snapshot(SCOPE, "order", 2L));
            }
        }
    }

    /** 以两个独立数据库模拟机房，核对副本追平后的内容、实例灰度结果和隔离范围。 */
    /** 用独立数据库重启 C；A/B 退出后核对 C 快照。显式停复制模拟 v11 提交后的网络分区。 */
    @Test public void confirmedElevenSurvivesPrimaryLoss() throws Exception {
        String peer=UUID.randomUUID().toString(), admin=UUID.randomUUID().toString();
        Path replicaFile=Files.createTempDirectory("kaer-confirmed").resolve("replica");
        String replicaDb="jdbc:h2:file:"+replicaFile;
        String[] settings={"--kaer.grpc.port=0","--kaer.replica.scope="+SCOPE,"--kaer.replica.token="+peer,
                "--kaer.admins="+SCOPE+"="+admin,"--kaer.clients="+SCOPE+"="+TOKEN,"--spring.datasource.url="+replicaDb};
        SpringApplication replica=new SpringApplication(KaerServer.class);
        replica.setWebApplicationType(WebApplicationType.NONE);
        String id;
        List<String> boot=new ArrayList<>(Arrays.asList(settings));
        boot.add("--kaer.replica.upstream=http://127.0.0.1:1");
        try (ConfigurableApplicationContext c=replica.run(boot.toArray(new String[0]))) {
            id=c.getBean(SiteControl.class).status(SCOPE).targetId;
        }
        ReleaseCommand eleven=publish(10,"eleven");
        String auth="Bearer "+admin;
        try (ConfigurableApplicationContext primary=new SpringApplication(KaerServer.class).run("--server.port=0","--kaer.grpc.port=0",
                "--kaer.replica.required-id="+id,"--kaer.admins="+SCOPE+"="+admin,"--kaer.peers="+SCOPE+"="+peer,
                "--kaer.clients="+SCOPE+"="+TOKEN,"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            ConsoleApi api=primary.getBean(ConsoleApi.class);
            for(int i=0;i<10;i++) assertEquals(202,api.command(auth,SCOPE,"orders",publish(i,String.valueOf(i))).getStatusCodeValue());
            assertNull(primary.getBean(SnapshotService.class).target(SCOPE,"orders","client"));
            boot.set(boot.size()-1,"--kaer.replica.upstream=http://127.0.0.1:"+primary.getEnvironment().getProperty("local.server.port"));
            try (ConfigurableApplicationContext c=replica.run(boot.toArray(new String[0]))) {
                Replication sync=c.getBean(Replication.class);
                sync.stop();
                for(int i=0;i<12;i++) sync.sync();
                assertEquals(10L,primary.getBean(SnapshotService.class).target(SCOPE,"orders","client").getVersion());
                assertEquals(202,api.command(auth,SCOPE,"orders",eleven).getStatusCodeValue());
                assertEquals(10L,primary.getBean(SnapshotService.class).target(SCOPE,"orders","client").getVersion());
                assertEquals(10L,c.getBean(SnapshotService.class).target(SCOPE,"orders","client").getVersion());
                Replication.Receipt forged=new Replication.Receipt();
                forged.dataSetId="orders"; forged.revision=11; forged.replica=id; forged.proof="wrong";
                assertThrows(org.springframework.web.server.ResponseStatusException.class,
                        ()->primary.getBean(Replication.class).receipt("Bearer "+peer,forged));
                // C 已经提交，但模拟回执未送达；下一轮没有新事件也应补报。
                c.getBean(ReleaseService.class).replay(SCOPE,"orders",eleven);
                assertEquals(202,api.command(auth,SCOPE,"orders",eleven).getStatusCodeValue());
                assertEquals(11L,c.getBean(SnapshotService.class).target(SCOPE,"orders","client").getVersion());
                sync.sync();
                assertEquals("CONFIRMED",api.command(auth,SCOPE,"orders",eleven).getBody().get("DURABILITY"));
                assertEquals(200,api.command(auth,SCOPE,"orders",eleven).getStatusCodeValue());
            }
        }
        boot.set(boot.size()-1,"--kaer.replica.upstream=http://127.0.0.1:1");
        try(ConfigurableApplicationContext c=replica.run(boot.toArray(new String[0]))) {
            SnapshotService store=c.getBean(SnapshotService.class);
            assertEquals(11L,store.target(SCOPE,"orders","client").getVersion());
            assertEquals("timeout=eleven",new String(store.content(SCOPE,"orders",11),"UTF-8"));
        }
        Files.deleteIfExists(Paths.get(replicaFile+".mv.db"));
        Files.deleteIfExists(Paths.get(replicaFile+".trace.db"));
        Files.deleteIfExists(replicaFile.getParent());
    }

    @Test public void replicaReplaysCompleteRolloutInOrder() throws Exception {
        Path permit=Files.createTempDirectory("kaer-takeover").resolve("permit.json");
        String secret=UUID.randomUUID().toString();
        SpringApplication app=new SpringApplication(KaerServer.class);
        String css=SCOPE+"=";
        try (ConfigurableApplicationContext primary=app.run("--server.port=0","--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+css+TOKEN,
                "--kaer.failover.scope="+SCOPE,"--kaer.peers="+css+secret,"--kaer.admins="+css+UUID.randomUUID(),"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
            int http=primary.getEnvironment().getProperty("local.server.port",Integer.class);
            ReleaseService source=primary.getBean(ReleaseService.class);
            source.change(SCOPE,"orders",publish(0,"3"));
            ReleaseCommand gray=publish(1,"5"); gray.percentage=25;
            source.change(SCOPE,"orders",gray);
            source.change(SCOPE,"single-ip",publish(0,"old"));
            primary.getBean(meepio.kaer.storage.mapper.InstanceMapper.class).report(reportRow("single-ip","one","boot",1,"127.0.0.1"));
            ReleaseCommand allOnline = publish(1,"new");
            allOnline.grayIps = Collections.singletonList("127.0.0.1");
            source.change(SCOPE,"single-ip",allOnline);
            assertEquals(2L,source.change(SCOPE,"single-ip",allOnline).get("VERSION"));
            assertEquals(2L,primary.getBean(SnapshotService.class).target(SCOPE,"single-ip","future","127.0.0.9").getVersion());
            SpringApplication replica=new SpringApplication(KaerServer.class);
            replica.setWebApplicationType(WebApplicationType.NONE);
            try(ConfigurableApplicationContext follower=replica.run("--kaer.release.local-only=true","--kaer.grpc.port=0","--kaer.clients="+css+TOKEN,
                    "--kaer.admins="+css+UUID.randomUUID(),"--kaer.replica.scope="+SCOPE,"--kaer.replica.token="+secret,
                    "--kaer.failover.scope="+SCOPE,"--kaer.failover.permit-file="+permit,"--kaer.replica.upstream=http://127.0.0.1:"+http,"--spring.datasource.url=jdbc:h2:mem:"+UUID.randomUUID())) {
                await(()->follower.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).history(SCOPE,"orders").size()==2);
                assertArrayEquals(primary.getBean(SnapshotService.class).content(SCOPE,"orders",2),follower.getBean(SnapshotService.class).content(SCOPE,"orders",2));
                assertEquals(primary.getBean(SnapshotService.class).target(SCOPE,"orders","id1"),follower.getBean(SnapshotService.class).target(SCOPE,"orders","id1"));
                assertTrue(follower.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).listDataSets("other/orders/dev").isEmpty());
                await(()->follower.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class).history(SCOPE,"single-ip").size()==2);
                assertEquals(2L,follower.getBean(SnapshotService.class).target(SCOPE,"single-ip","future","127.0.0.9").getVersion());
                // 停止复制后北京又发布一次；上海只能接管到上次成功同步的修订。
                follower.getBean(Replication.class).stop();
                SiteControl oldSite=primary.getBean(SiteControl.class), newSite=follower.getBean(SiteControl.class);
                SiteControl.Decision fence=new SiteControl.Decision();
                fence.reviewed=oldSite.status(SCOPE); fence.reference="INC-42";
                source.change(SCOPE,"single-ip",publish(2,"unreplicated"));
                try { oldSite.transition(SCOPE,"fence",AUTHOR,fence); fail("stale review"); }
                catch (org.springframework.web.server.ResponseStatusException ok) { assertEquals(409,ok.getStatus().value()); }
                source.change(SCOPE,"single-ip",publish(3,"old-r4"));
                String endpoints="127.0.0.1:"+primary.getBean(Distribution.class).listeningPort()
                        +",127.0.0.1:"+follower.getBean(Distribution.class).listeningPort();
                try (KaerClient watch=new KaerClient(new DirectEndpoints(endpoints),TOKEN,"takeover",false,
                        permit.getParent(),(instance,addresses)->{})) {
                    watch.subscribe("single-ip");
                    watch.start(5000,0);
                    assertEquals("old-r4",watch.current("single-ip").get("timeout"));
                    fence.reviewed=oldSite.status(SCOPE);
                    assertEquals("FENCED",oldSite.transition(SCOPE,"fence",AUTHOR,fence).role);
                    try { source.change(SCOPE,"single-ip",publish(4,"blocked")); fail("old primary wrote"); }
                    catch (org.springframework.web.server.ResponseStatusException ok) { assertEquals(409,ok.getStatus().value()); }

                    SiteControl.Decision take=new SiteControl.Decision();
                    take.reviewed=newSite.status(SCOPE); take.reference="INC-42"; take.acceptPossibleLoss=true;
                    assertEquals(Long.valueOf(2),take.reviewed.local.get("single-ip"));
                    try { newSite.transition(SCOPE,"promote",REVIEWER,take); fail("missing permit"); }
                    catch (org.springframework.web.server.ResponseStatusException ok) { assertEquals(409,ok.getStatus().value()); }
                    SiteControl.Permit authorization=new SiteControl.Permit();
                    authorization.scope=SCOPE; authorization.targetId=take.reviewed.targetId;
                    authorization.reference=take.reference; authorization.generation=1;
                    new com.fasterxml.jackson.databind.ObjectMapper().writeValue(permit.toFile(),authorization);
                    assertEquals(1L,newSite.transition(SCOPE,"promote",REVIEWER,take).generation);
                    ReleaseService promoted=follower.getBean(ReleaseService.class);
                    try { promoted.replay(SCOPE,"single-ip",publish(2,"old stream")); fail("late replay"); }
                    catch (org.springframework.web.server.ResponseStatusException ok) { assertEquals(409,ok.getStatus().value()); }
                    promoted.change(SCOPE,"single-ip",publish(2,"new primary"));
                    assertEquals(1L,follower.getBean(SnapshotService.class).target(SCOPE,"single-ip","one").getGeneration());
                    primary.getBean(Distribution.class).stop();
                    await(()->"new primary".equals(watch.current("single-ip").get("timeout")));
                }
                Files.delete(permit);

            }
        }
    }
    /** 暂停与恢复只冻结扩量，不改变任何实例目标，因此不应追加分发游标触发全量核对。 */
    @Test public void pauseAndResumeDoNotAppendDistributionChange() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run("--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            meepio.kaer.storage.mapper.ReleaseMapper mapper = ctx.getBean(meepio.kaer.storage.mapper.ReleaseMapper.class);
            String dataSetId = "pause-resume";
            releases.change(SCOPE, dataSetId, publish(0, "3"));
            ReleaseCommand gray = publish(1, "5");
            gray.percentage = 50;
            releases.change(SCOPE, dataSetId, gray);
            long before = mapper.latestChangeId();

            ReleaseCommand pause = publish(2, "");
            pause.action = "pause";
            releases.change(SCOPE, dataSetId, pause);
            assertEquals(before, mapper.latestChangeId());

            ReleaseCommand resume = publish(3, "");
            resume.action = "resume";
            releases.change(SCOPE, dataSetId, resume);
            assertEquals(before, mapper.latestChangeId());

            ReleaseCommand expand = publish(4, "");
            expand.action = "expand";
            expand.percentage = 80;
            releases.change(SCOPE, dataSetId, expand);
            assertTrue(mapper.latestChangeId() > before);
        }
    }

    /** 重新发布相同正文只改变目标版本，客户端按摘要复用已装入快照，不应重复调用 GetSnapshot。 */
    @Test public void sameDigestTargetSkipsSnapshotFetch() throws Exception {
        Path cache = Files.createTempDirectory("kaer-same-digest-");
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run("--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            String dataSetId = "same-digest";
            releases.change(SCOPE, dataSetId, publish(0, "3"));
            String address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();
            io.micrometer.prometheus.PrometheusMeterRegistry registry =
                    ctx.getBean(io.micrometer.prometheus.PrometheusMeterRegistry.class);
            try (KaerClient client = new KaerClient(new DirectEndpoints(address), TOKEN, "same-digest", false, cache)) {
                client.subscribe(dataSetId);
                client.start(5000, 0);
                KaerConfig config = client.getConfig(dataSetId);
                assertEquals(1L, config.health().installedVersion);
                double fetches = registry.get("kaer.distribution.snapshot.fetches").counter().count();

                releases.change(SCOPE, dataSetId, publish(1, "3"));
                await(() -> config.health().installedVersion == 2 && config.health().isHealthy());
                assertEquals(fetches, registry.get("kaer.distribution.snapshot.fetches").counter().count(), 0.0);
                assertEquals("3", config.getString("timeout", null));
            }
        }
    }

    /** 装配用于验证注解绑定和监听回调的业务 Bean。 */
    @org.springframework.boot.autoconfigure.EnableAutoConfiguration(exclude = org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration.class)
    static class ConsumerConfig {
        @org.springframework.context.annotation.Bean
        public TimeoutPolicy timeoutPolicy(@org.springframework.beans.factory.annotation.Qualifier("kaer:order") KaerConfig order) {
            assertNotNull(order.snapshot());
            return new TimeoutPolicy();
        }

        @org.springframework.context.annotation.Bean
        public Changes changes() { return new Changes(); }
    }
    /** 用于验证 JSON 集合元素能还原为具体业务类型。 */
    public static class Rule { public int limit; }

    /** 同一业务 Bean 同时接收 JSON 列表、字符串字段与另一个配置集的整型 setter 注入。 */
    public static class TimeoutPolicy {
        @meepio.kaer.core.annotation.KaerJsonValue(dataSetId = "order", key = "rules", defaultValue = "[]")
        private volatile List<Rule> rules;
        @meepio.kaer.core.annotation.KaerValue(dataSetId = "order", key = "timeout", defaultValue = "fallback")
        private volatile String value;
        public String timeout() { return value; }
        private volatile int limit;
        @meepio.kaer.core.annotation.KaerValue(dataSetId = "limits", key = "timeout")
        public void setLimit(int limit) { this.limit = limit; }
        public int limit() { return limit; }
    }
    /** 只声明监听方法，纯 Java 和 Spring 使用同一业务类型。 */
    public static class NativeChanges {
        volatile KaerConfigChangedEvent last;
        volatile KaerConfigChangedEvent fromLimits;
        @meepio.kaer.core.annotation.KaerListener(dataSetId = "limits", keys = "timeout")
        private void timeoutFromLimits(KaerConfigChangedEvent event) { fromLimits = event; }

        final java.util.concurrent.atomic.AtomicInteger count = new java.util.concurrent.atomic.AtomicInteger();

        @meepio.kaer.core.annotation.KaerListener(dataSetId = "order", keys = {"timeout", "rules"})
        private void changed(meepio.kaer.core.listener.KaerConfigChangedEvent event) {
            last = event;
            if (event.getDataSetId().equals("order") && event.getKeys().contains("timeout")) count.incrementAndGet();
        }
    }

    /** 分别累计专属监听器与原生 Spring 监听器的触发次数。 */
    public static class Changes {
        final java.util.concurrent.atomic.AtomicInteger timeouts = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger other = new java.util.concurrent.atomic.AtomicInteger();

        @meepio.kaer.core.annotation.KaerListener(dataSetId = "order", keys = "timeout")
        public void timeoutChanged(meepio.kaer.core.listener.KaerConfigChangedEvent event) { timeouts.incrementAndGet(); }

        @org.springframework.context.event.EventListener(condition = "#root.event.keys.contains('other')")
        public void otherChanged(meepio.kaer.spring.KaerConfigChangedEvent event) { other.incrementAndGet(); }
    }
}
