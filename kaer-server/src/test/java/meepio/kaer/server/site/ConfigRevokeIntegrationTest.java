package meepio.kaer.server.site;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import meepio.kaer.client.ConfigHealth;
import meepio.kaer.client.DirectEndpoints;
import meepio.kaer.client.KaerClient;
import meepio.kaer.client.KaerConfig;
import meepio.kaer.client.KeyChanges;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.distribution.Distribution;
import meepio.kaer.server.draft.ConfigField;
import meepio.kaer.server.draft.DraftService;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.release.SnapshotService;
import meepio.kaer.server.release.TargetPlanCache;
import meepio.kaer.storage.mapper.InstanceMapper;
import meepio.kaer.storage.mapper.ReleaseMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 验证配置集撤销墓碑从控制面、分发面到客户端和本地缓存的完整链路。
 *
 * <p>用例启动真实 Spring 上下文、H2 数据库和 gRPC 端口，覆盖在线撤销通知、恢复发布、
 * 全量回滚、撤销草稿校验、灰度中撤销、交付证明、直连拉取拒绝、离线重启拒绝恢复，
 * 以及 Spring @Value 和 @KaerValue 在撤销后的默认值回退。</p>
 */
public class ConfigRevokeIntegrationTest {
    /** 测试使用的租户、应用和环境隔离范围。 */
    private static final String SCOPE = "a/orders/prod";
    /** 客户端凭证，同一用例内复用以验证离线墓碑。 */
    private static final String TOKEN = UUID.randomUUID().toString();
    /** 测试草稿作者与审核人身份摘要，必须不同以通过审批校验。 */
    private static final String AUTHOR = Rpc.digest(new byte[]{1});
    private static final String REVIEWER = Rpc.digest(new byte[]{2});

    /** 生成发布命令。 */
    private static ReleaseCommand publish(long base, String value) {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = base;
        command.reason = "revoke-integration";
        command.action = "publish";
        command.content = "timeout=" + value;
        return command;
    }

    /** 生成合法的全量撤销命令。 */
    private static ReleaseCommand revoke(long base, String reason) {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = base;
        command.reason = reason;
        command.action = "revoke";
        return command;
    }

    /** 生成携带非法参数的撤销命令，用于验证草稿创建阶段即被拒绝。 */
    private static ReleaseCommand invalidRevoke(long base, String field) {
        ReleaseCommand command = revoke(base, "illegal revoke");
        if ("content".equals(field)) command.content = "timeout=9";
        if ("gray".equals(field)) command.grayIps = Collections.singletonList("127.0.0.1");
        if ("percentage".equals(field)) command.percentage = 50;
        if ("rollback".equals(field)) command.rollbackKeys = Collections.singletonList("timeout");
        if ("source".equals(field)) command.sourceVersion = 1;
        if ("fields".equals(field)) {
            ConfigField item = new ConfigField();
            item.key = "timeout";
            item.format = ConfigField.Format.STRING;
            item.value = "9";
            command.fields = Collections.singletonList(item);
        }
        if ("edits".equals(field)) command.editIds = Collections.singletonList("edit-1");
        return command;
    }

    /** 轮询等待条件成立，统一设置十秒上限避免异步通知场景永久挂起。 */
    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(50);
        if (!condition.getAsBoolean()) fail("timed out waiting for condition");
    }

    /** 断言命令抛出指定 HTTP 状态，便于同时覆盖草稿创建和发布执行两个入口。 */
    private static void expectStatus(int status, ThrowingAction action) throws Exception {
        ResponseStatusException failure = assertThrows(ResponseStatusException.class, action::run);
        assertEquals(status, failure.getRawStatusCode());
    }

    /** 等待客户端进入撤销状态且业务通知已完成。 */
    private static void awaitRevoked(KaerConfig config) throws Exception {
        await(() -> config.health().notifiedRevoked && config.health().isHealthy());
    }

    /** 启动一体化节点，返回已创建的测试上下文。 */
    private static SpringApplication server() {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app;
    }

    /** 在线撤销应清空快照、写墓碑、上报状态，随后可发布或全量回滚恢复，最终离线重启不得复活旧缓存。 */
    @Test public void revokeRestoreAndOfflineRestart() throws Exception {
        Path cache = Files.createTempDirectory("kaer-revoke-offline-");
        SpringApplication app = server();
        String address;
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            SnapshotService snapshots = ctx.getBean(SnapshotService.class);
            InstanceMapper instances = ctx.getBean(InstanceMapper.class);
            address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();
            String dataSetId = "order";
            releases.change(SCOPE, dataSetId, publish(0, "3"));

            CopyOnWriteArrayList<KeyChanges> keyEvents = new CopyOnWriteArrayList<>();
            CopyOnWriteArrayList<KaerConfigChangedEvent> configEvents = new CopyOnWriteArrayList<>();
            try (KaerClient client = new KaerClient(new DirectEndpoints(address), TOKEN, "node1", false, cache)) {
                client.subscribe(dataSetId);
                client.start(8000, 0);
                KaerConfig config = client.getConfig(dataSetId);
                await(() -> config.health().loadState == ConfigHealth.LoadState.LOADED
                        && config.health().installedVersion == 1 && config.health().isHealthy());
                config.onChange("timeout", keyEvents::add);
                config.onChange(configEvents::add);
                await(() -> !keyEvents.isEmpty() && !configEvents.isEmpty());

                Map<String, Object> revoked = releases.change(SCOPE, dataSetId, revoke(1, "maintenance"));
                assertEquals(Long.valueOf(2), revoked.get("REVISION"));
                assertEquals(Long.valueOf(0), revoked.get("VERSION"));
                assertEquals("revoke", revoked.get("ACTION"));

                awaitRevoked(config);
                assertTrue(config.isRevoked());
                assertFalse(config.health().hasSnapshot());
                assertEquals(0L, config.health().installedVersion);
                assertEquals("fallback", config.getString("timeout", "fallback"));
                assertEquals(Optional.empty(), config.find("timeout"));
                assertThrows(IllegalStateException.class, () -> config.getRequired("timeout"));
                assertEquals(KeyChanges.Type.DELETED, keyEvents.get(keyEvents.size() - 1).type);
                assertEquals("3", keyEvents.get(keyEvents.size() - 1).previous);
                assertNull(keyEvents.get(keyEvents.size() - 1).current);
                KaerConfigChangedEvent lastEvent = configEvents.get(configEvents.size() - 1);
                assertEquals(meepio.kaer.core.listener.ConfigChange.Type.DELETED,
                        lastEvent.getChange("timeout").getType());

                Path scopeCache = cache.resolve(Rpc.digest((TOKEN + "/node1").getBytes(StandardCharsets.UTF_8)));
                // 墓碑与普通快照均在独立缓存线程异步落盘，等待墓碑写入且旧缓存删除完成再断言。
                await(() -> Files.exists(scopeCache.resolve("order.tombstone"))
                        && !Files.exists(scopeCache.resolve("order.cache")));
                assertTrue(Files.exists(scopeCache.resolve("order.tombstone")));
                assertFalse(Files.exists(scopeCache.resolve("order.cache")));

                Wire.Target target = snapshots.target(SCOPE, dataSetId, "node1");
                assertTrue(target.getRevoked());
                assertEquals(0, target.getVersion());
                assertEquals("", target.getSha256());
                await(() -> instances.activeReports(SCOPE, dataSetId, 30).stream().anyMatch(row ->
                        "REVOKED".equals(row.get("LOAD_STATE")) && Long.valueOf(0L).equals(row.get("APPLIED"))));

                expectStatus(409, () -> releases.change(SCOPE, dataSetId, revoke(2, "duplicate")));

                releases.change(SCOPE, dataSetId, publish(2, "8"));
                await(() -> config.health().installedVersion == 2 && config.health().isHealthy()
                        && !config.isRevoked() && "8".equals(config.getRequired("timeout")));
                assertTrue(config.health().hasSnapshot());

                releases.change(SCOPE, dataSetId, revoke(3, "second revoke"));
                awaitRevoked(config);

                ReleaseCommand rollback = publish(4, "");
                rollback.action = "rollback";
                rollback.sourceVersion = 1;
                releases.change(SCOPE, dataSetId, rollback);
                await(() -> config.health().installedVersion == 3 && config.health().isHealthy()
                        && !config.isRevoked() && "3".equals(config.getRequired("timeout")));

                releases.change(SCOPE, dataSetId, revoke(5, "final revoke"));
                awaitRevoked(config);
            }
        }

        try (KaerClient offline = new KaerClient(new DirectEndpoints("127.0.0.1:1"), TOKEN, "node1", false, cache)) {
            offline.subscribe("order");
            assertThrows(Exception.class, () -> offline.start(500, 60_000));
            assertNull(offline.current("order"));
            ConfigHealth health = offline.getConfig("order").health();
            assertEquals(ConfigHealth.LoadState.FAILED, health.loadState);
            assertEquals("CACHE_REVOKED", health.lastError);
            assertFalse(health.hasSnapshot());
        }
    }

    /** 灰度中撤销经审批执行后，墓碑覆盖全部实例、交付证明可读、直连拉取返回拒绝，并拒绝部分回滚。 */
    @Test public void grayRevokeValidationApprovalProofAndDirectFetch() throws Exception {
        SpringApplication app = server();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            DraftService drafts = ctx.getBean(DraftService.class);
            SnapshotService snapshots = ctx.getBean(SnapshotService.class);
            ReleaseMapper mapper = ctx.getBean(ReleaseMapper.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            PrometheusMeterRegistry registry = ctx.getBean(PrometheusMeterRegistry.class);
            JdbcTemplate jdbc = ctx.getBean(JdbcTemplate.class);
            String dataSetId = "gray-order";
            releases.change(SCOPE, dataSetId, publish(0, "3"));
            ReleaseCommand gray = publish(1, "5");
            gray.percentage = 25;
            releases.change(SCOPE, dataSetId, gray);

            for (String field : Arrays.asList("content", "gray", "percentage", "rollback", "source", "fields", "edits")) {
                expectStatus(400, () -> drafts.create(SCOPE, dataSetId, AUTHOR, invalidRevoke(2, field)));
                assertTrue("illegal revoke must not persist a draft: " + field, drafts.list(SCOPE, AUTHOR).isEmpty());
            }

            String draftId = drafts.create(SCOPE, dataSetId, AUTHOR, revoke(2, "gray maintenance")).get("id");
            assertEquals(1, drafts.list(SCOPE, AUTHOR).size());
            expectStatus(403, () -> drafts.approve(SCOPE, draftId, AUTHOR));
            Map<String, Object> approved = drafts.approve(SCOPE, draftId, REVIEWER);
            assertEquals(Long.valueOf(3), approved.get("REVISION"));
            assertEquals(Long.valueOf(0), approved.get("VERSION"));
            assertEquals("revoke", approved.get("ACTION"));
            assertEquals("RELEASED", drafts.list(SCOPE, AUTHOR).get(0).get("state"));

            for (String[] instanceAndIp : new String[][]{{"node-a", "127.0.0.1"}, {"node-b", "127.0.0.2"}}) {
                Wire.Target target = snapshots.target(SCOPE, dataSetId, instanceAndIp[0], instanceAndIp[1]);
                assertNotNull(target);
                assertTrue(target.getRevoked());
                assertEquals(3L, target.getRevision());
                assertEquals(0L, target.getVersion());
                assertEquals("", target.getSha256());
            }

            String proof = mapper.proof(SCOPE, dataSetId, 3);
            assertNotNull(proof);
            assertEquals(64, proof.length());
            assertEquals(Boolean.TRUE, jdbc.queryForObject(
                    "SELECT revoked FROM delivery_plan WHERE scope=? AND name=? AND revision=3",
                    Boolean.class, SCOPE, dataSetId));

            ReleaseCommand rollbackKeys = publish(3, "");
            rollbackKeys.action = "rollbackKeys";
            rollbackKeys.rollbackKeys = Collections.singletonList("timeout");
            expectStatus(409, () -> releases.change(SCOPE, dataSetId, rollbackKeys));

            ctx.getBean(TargetPlanCache.class).invalidate(SCOPE, dataSetId);
            Wire.Target request = snapshots.target(SCOPE, dataSetId, "direct-node", "127.0.0.1");
            assertTrue(request.getRevoked());
            double fetchesBefore = registry.get("kaer.distribution.snapshot.fetches").counter().count();
            double failuresBefore = registry.get("kaer.distribution.snapshot.fetch.failures").counter().count();
            double revokedBefore = registry.get("kaer.distribution.snapshot.revoked").counter().count();
            String address = "127.0.0.1:" + distribution.listeningPort();
            ManagedChannel channel = Grpc.newChannelBuilder(address, InsecureChannelCredentials.create()).build();
            try {
                Metadata headers = new Metadata();
                headers.put(Rpc.TOKEN, "Bearer " + TOKEN);
                headers.put(Metadata.Key.of("kaer-instance", Metadata.ASCII_STRING_MARSHALLER), "direct-node");
                Channel intercepted = ClientInterceptors.intercept(channel,
                        MetadataUtils.newAttachHeadersInterceptor(headers));
                StatusRuntimeException failure = assertThrows(StatusRuntimeException.class,
                        () -> ClientCalls.blockingUnaryCall(intercepted, Rpc.FETCH, CallOptions.DEFAULT, request));
                assertEquals(Status.Code.FAILED_PRECONDITION, failure.getStatus().getCode());
                assertTrue(failure.getStatus().getDescription().contains("configuration set revoked"));
            } finally {
                channel.shutdownNow();
                channel.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
            }
            assertEquals(fetchesBefore + 1.0, registry.get("kaer.distribution.snapshot.fetches").counter().count(), 0.0);
            assertEquals(failuresBefore + 1.0, registry.get("kaer.distribution.snapshot.fetch.failures").counter().count(), 0.0);
            assertEquals(revokedBefore + 1.0, registry.get("kaer.distribution.snapshot.revoked").counter().count(), 0.0);
        }
    }

    /** 撤销后 Spring 普通占位符和专属注解应回退默认值，再次发布后恢复实时刷新。 */
    @Test public void springValuesFallBackAndRecoverAroundRevoke() throws Exception {
        Path cache = Files.createTempDirectory("kaer-revoke-spring-");
        SpringApplication app = server();
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            String address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();
            releases.change(SCOPE, "order", publish(0, "3"));

            SpringApplication consumer = new SpringApplication(RevokeConsumer.class);
            consumer.setWebApplicationType(WebApplicationType.NONE);
            try (ConfigurableApplicationContext boot = consumer.run(
                    "--spring.config.import=kaer:order",
                    "--kaer.instance=revoke-spring", "--kaer.endpoints=" + address,
                    "--kaer.token=" + TOKEN, "--kaer.tls=false", "--kaer.cache-dir=" + cache,
                    "--kaer.startup-timeout-ms=8000")) {
                RevokeValues values = boot.getBean(RevokeValues.class);
                assertEquals("3", values.spring());
                assertEquals("3", values.kaer());

                releases.change(SCOPE, "order", revoke(1, "spring maintenance"));
                await(() -> "fallback".equals(values.spring()) && "default".equals(values.kaer()));

                releases.change(SCOPE, "order", publish(2, "8"));
                await(() -> "8".equals(values.spring()) && "8".equals(values.kaer()));
            }
        }
    }

    /** 仅装配 Starter 和用于观察属性回退的 Bean，无需消费者数据源。 */
    @EnableAutoConfiguration(exclude = DataSourceAutoConfiguration.class)
    static class RevokeConsumer {
        @Bean
        public RevokeValues revokeValues() { return new RevokeValues(); }
    }

    /** 同时观察 Spring 合并环境和 Kaer 专属注解在撤销前后的取值。 */
    public static class RevokeValues {
        @Value("${[order].timeout:fallback}")
        private volatile String spring;
        @meepio.kaer.core.annotation.KaerValue(dataSetId = "order", key = "timeout", defaultValue = "default")
        private volatile String kaer;
        public String spring() { return spring; }
        public String kaer() { return kaer; }
    }

    /** 允许断言辅助方法调用带受检异常的发布或草稿方法。 */
    private interface ThrowingAction {
        void run() throws Exception;
    }
}
