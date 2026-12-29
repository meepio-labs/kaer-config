package meepio.kaer.server.site;

import meepio.kaer.client.DirectEndpoints;
import meepio.kaer.client.KaerClient;
import meepio.kaer.client.KaerConfig;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.api.ApplicationInstances;
import meepio.kaer.server.distribution.Distribution;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.storage.mapper.NotifyRetryMapper;
import meepio.kaer.storage.model.NotifyRetryRow;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** 验证管理后台手动重推：控制面写请求、分发节点认领并下发令牌、客户端本地重试失败回调。 */
public class NotifyRetryIntegrationTest {
    private static final String TOKEN = UUID.randomUUID().toString();
    private static final String SCOPE = "a/orders/prod";

    private static ReleaseCommand publish(long base, String text) {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = base;
        command.reason = "integration";
        command.action = "publish";
        command.content = "timeout=" + text;
        return command;
    }

    @Test public void adminNotifyRetryTriggersClientRetryAndClearsFailure() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        String admin = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + admin,
                "--kaer.distribution.poll-ms=100", "--kaer.distribution.notify-retry-scan-ms=50",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            releases.change(SCOPE, "order", publish(0, "1"));
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + distribution.listeningPort()),
                    TOKEN, "notify-retry-client", false, Files.createTempDirectory("kaer-notify-retry"))) {
                // 关闭自动补偿，只验证管理后台触发的令牌重推。
                client.notifyRetryPolicy(false, 50, 200, 2);
                client.subscribe("order");
                KaerConfig config = client.getConfig("order");
                AtomicBoolean failing = new AtomicBoolean(true);
                AtomicInteger calls = new AtomicInteger();
                config.onChange(event -> {
                    calls.incrementAndGet();
                    if (failing.get()) throw new IllegalStateException("listener failure");
                });
                client.start(5000, 0);
                await(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance='notify-retry-client' "
                        + "AND name='order' AND notify_error='IllegalStateException' AND notify_failed_version=1", Integer.class) == 1);
                String ip = db.queryForObject("SELECT client_ip FROM instance_report "
                        + "WHERE instance='notify-retry-client' AND name='order'", String.class);
                assertFalse(ip.isEmpty());
                failing.set(false);

                ApplicationInstances instances = ctx.getBean(ApplicationInstances.class);
                Map<String, String> command = new HashMap<>();
                command.put("ip", ip);
                Map<String, Object> result = instances.notifyRetry("order", "Bearer " + admin, SCOPE, command);
                assertEquals(1, result.get("requested"));
                await(() -> config.health().notifyError.isEmpty() && calls.get() == 2);
                assertEquals(1, config.health().notifiedVersion);
                assertEquals("1", config.getRequired("timeout"));
                await(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance='notify-retry-client' "
                        + "AND name='order' AND notified=1 AND notify_failed_version=0 AND notify_error=''", Integer.class) == 1);
                await(() -> db.queryForObject("SELECT COUNT(*) FROM notify_retry WHERE scope=? AND name='order' "
                        + "AND status='DELIVERED' AND delivered_by<>''", Integer.class, SCOPE) == 1);
                // 同一请求令牌只触发一次本地重试。
                Thread.sleep(250);
                assertEquals(2, calls.get());

                // 失败状态已经清除后，再点击重新通知会返回冲突，而不是生成空请求。
                ResponseStatusException conflict = assertThrows(ResponseStatusException.class,
                        () -> instances.notifyRetry("order", "Bearer " + admin, SCOPE, command));
                assertEquals(409, conflict.getRawStatusCode());
            }
        }
    }

    @Test public void requestedSessionsAreExpandedAndOfflineInstancesAreRejected() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        String admin = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + admin,
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            releases.change(SCOPE, "order", publish(0, "1"));
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            // 同一 IP 上两个在线失败会话应展开为两条请求；不带失败标记的会话不会被选中。
            insertReport(db, "order", "failed-a", "boot-a", "10.0.0.1", 1, 0, 1, "IllegalStateException", true);
            insertReport(db, "order", "failed-b", "boot-b", "10.0.0.1", 1, 0, 1, "IllegalStateException", true);
            insertReport(db, "order", "healthy", "boot-c", "10.0.0.1", 1, 1, 0, "", true);
            insertReport(db, "order", "offline", "boot-d", "10.0.0.2", 1, 0, 1, "IllegalStateException", false);
            ApplicationInstances instances = ctx.getBean(ApplicationInstances.class);
            Map<String, String> command = new HashMap<>();
            command.put("ip", "10.0.0.1");
            Map<String, Object> result = instances.notifyRetry("order", "Bearer " + admin, SCOPE, command);
            assertEquals(2, result.get("requested"));
            List<String> instancesRequested = db.queryForList(
                    "SELECT instance FROM notify_retry WHERE scope=? AND name='order' ORDER BY instance", String.class, SCOPE);
            assertEquals(2, instancesRequested.size());
            assertTrue(instancesRequested.contains("failed-a"));
            assertTrue(instancesRequested.contains("failed-b"));
            assertTrue(db.queryForObject("SELECT COUNT(*) FROM notify_retry WHERE client_ip='10.0.0.1' AND token<>''", Integer.class) == 2);

            Map<String, String> offline = new HashMap<>();
            offline.put("ip", "10.0.0.2");
            ResponseStatusException failure = assertThrows(ResponseStatusException.class,
                    () -> instances.notifyRetry("order", "Bearer " + admin, SCOPE, offline));
            assertEquals(409, failure.getRawStatusCode());

            // 精确到启动会话时只展开匹配的一条请求。
            Map<String, String> precise = new HashMap<>();
            precise.put("ip", "10.0.0.1");
            precise.put("instance", "failed-b");
            precise.put("boot", "boot-b");
            Map<String, Object> one = instances.notifyRetry("order", "Bearer " + admin, SCOPE, precise);
            assertEquals(1, one.get("requested"));
            assertNotNull(one.get("requestIds"));

            // 验证 MyBatis 字段映射、CAS 认领以及过期/清理 SQL 在 H2 上可执行。
            NotifyRetryMapper mapper = ctx.getBean(NotifyRetryMapper.class);
            List<NotifyRetryRow> pending = mapper.pending(SCOPE, 0L, 20);
            assertEquals(3, pending.size());
            NotifyRetryRow first = pending.get(0);
            assertEquals(SCOPE, first.scope);
            assertEquals("order", first.dataSetId);
            assertNotNull(first.instance);
            assertNotNull(first.boot);
            assertEquals("10.0.0.1", first.clientIp);
            assertNotNull(first.token);
            assertEquals("PENDING", first.status);
            assertTrue(first.requestedAt > 0);
            assertEquals(1, mapper.claim(first.id, "node-test", 10L));
            assertEquals(0, mapper.claim(first.id, "node-test", 10L));
            assertEquals(2, mapper.expire(Long.MAX_VALUE));
            assertEquals(3, mapper.purge(Long.MAX_VALUE));
            assertEquals(0, mapper.pending(SCOPE, 0L, 20).size());
        }
    }

    @Test public void reportReconciliationResendsTargetAndIssuesNotifyToken() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        String admin = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + admin,
                "--kaer.distribution.poll-ms=100", "--kaer.distribution.reconcile-on-report-ms=0",
                "--kaer.distribution.notify-retry-cooldown-ms=0",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            releases.change(SCOPE, "order", publish(0, "1"));
            Distribution distribution = ctx.getBean(Distribution.class);
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress("127.0.0.1", distribution.listeningPort()).usePlaintext().build();
            List<Wire.Target> targets = new CopyOnWriteArrayList<>();
            StreamObserver<Wire.ClientReport> reports = null;
            try {
                Metadata headers = new Metadata();
                headers.put(Rpc.TOKEN, "Bearer " + TOKEN);
                headers.put(Metadata.Key.of("kaer-instance", Metadata.ASCII_STRING_MARSHALLER), "raw-client");
                Channel authorized = ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers));
                reports = ClientCalls.asyncBidiStreamingCall(authorized.newCall(Rpc.WATCH, CallOptions.DEFAULT),
                        new StreamObserver<Wire.Target>() {
                            @Override public void onNext(Wire.Target target) { targets.add(target); }
                            @Override public void onError(Throwable failure) { }
                            @Override public void onCompleted() { }
                        });
                // 首次报告订阅后服务端下发当前目标。
                reports.onNext(report(1, 0, 0, 0, "", "", "", 0));
                await(() -> !targets.isEmpty());
                Wire.Target first = targets.get(0);
                assertEquals(1L, first.getVersion());
                assertTrue(first.getNotifyToken().isEmpty());

                // 客户端报告拉取失败（应用版本仍为 0），下一份报告触发服务端强制重发同一目标。
                reports.onNext(report(2, first.getGeneration(), first.getRevision(), 0,
                        "FAILED", "FETCH_FAILED", "", 0));
                await(() -> targets.size() >= 2);
                assertEquals(first.getVersion(), targets.get(1).getVersion());
                assertTrue(targets.get(1).getNotifyToken().isEmpty());

                // 客户端报告通知回调失败，服务端签发重推令牌触发本地失败回调重试。
                reports.onNext(report(3, first.getGeneration(), first.getRevision(), first.getVersion(),
                        "LOADED", "", "IllegalStateException", first.getVersion()));
                await(() -> targets.size() >= 3 && !targets.get(2).getNotifyToken().isEmpty());
                assertEquals(first.getVersion(), targets.get(2).getVersion());
            } finally {
                if (reports != null) reports.onCompleted();
                channel.shutdownNow();
            }
        }
    }

    @Test public void reportReconciliationAutoRetriesClientAfterCooldown() throws Exception {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        String admin = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN, "--kaer.admins=" + SCOPE + "=" + admin,
                "--kaer.distribution.poll-ms=100", "--kaer.distribution.reconcile-on-report-ms=50",
                "--kaer.distribution.notify-retry-cooldown-ms=0",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            releases.change(SCOPE, "order", publish(0, "1"));
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            try (KaerClient client = new KaerClient(new DirectEndpoints("127.0.0.1:" + distribution.listeningPort()),
                    TOKEN, "auto-reconcile-client", false, Files.createTempDirectory("kaer-auto-reconcile"))) {
                // 关闭客户端本地自动补偿，只由服务端从状态报告中发现通知失败并自动下发重推令牌。
                client.notifyRetryPolicy(false, 50, 200, 2);
                client.subscribe("order");
                KaerConfig config = client.getConfig("order");
                AtomicBoolean failing = new AtomicBoolean(true);
                AtomicInteger calls = new AtomicInteger();
                config.onChange(event -> {
                    calls.incrementAndGet();
                    if (failing.get()) throw new IllegalStateException("listener failure");
                });
                client.start(5000, 0);
                await(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance='auto-reconcile-client' "
                        + "AND name='order' AND notify_error='IllegalStateException'", Integer.class) >= 1);
                failing.set(false);
                // 服务端收到状态报告后按冷却自动签发 notify_token，客户端无需打开本地补偿即可恢复。
                await(() -> config.health().notifyError.isEmpty() && calls.get() >= 2
                        && config.health().notifiedVersion == 1);
                await(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance='auto-reconcile-client' "
                        + "AND name='order' AND notified=1 AND notify_error=''", Integer.class) == 1);
            }
        }
    }

    private static Wire.ClientReport report(long sequence, long generation, long revision, long applied,
                                            String loadState, String error, String notifyError,
                                            long notifyFailedVersion) {
        Wire.Subscription sub = Wire.Subscription.newBuilder()
                .setDataSetId("order")
                .setGeneration(generation)
                .setRevision(revision)
                .setApplied(applied)
                .setFetched(applied)
                .setLoadState(loadState)
                .setError(error)
                .setNotifyError(notifyError)
                .setNotifyFailedVersion(notifyFailedVersion)
                .build();
        return Wire.ClientReport.newBuilder().setInstance("raw-client").setBoot("boot-raw")
                .setSequence(sequence).addSubscriptions(sub).build();
    }

    private static void insertReport(JdbcTemplate db, String dataSetId, String instance, String boot, String ip,
                                     long applied, long notified, long failedVersion, String notifyError, boolean connected) {
        db.update("INSERT INTO instance_report(scope,name,instance,boot,applied,revision,fetched,seq,error,seen,client_ip,"
                        + "connected,notified,notify_error,notify_failed_version,load_state,notification_pending) "
                        + "VALUES(?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP,?,?,?,?,?,?,?)",
                SCOPE, dataSetId, instance, boot, applied, 1L, applied, 1L, "", ip, connected, notified, notifyError,
                failedVersion, "LOADED", false);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(10);
        assertTrue(condition.getAsBoolean());
    }
}
