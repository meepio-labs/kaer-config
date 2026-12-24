package meepio.kaer.server.instance;

import io.micrometer.core.instrument.MeterRegistry;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.storage.mapper.InstanceMapper;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** 验证 Watch 关闭后的快速下线在单会话、共享地址和重连场景下的数据库状态转换。 */
public class PresenceDisconnectIntegrationTest {
    private static final String SCOPE = "a/orders/prod";
    private static final String IP = "10.0.0.8";

    @Test
    public void singleSessionDisconnectMarksSessionAndAddressOffline() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            PresenceService presence = ctx.getBean(PresenceService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);

            report(presence, "instance-a", "boot-a", 1L, IP, "orders");
            assertSession(db, "instance-a", "boot-a", "orders", true);
            assertAddress(db, IP, "orders", true);

            double disconnectsBefore = registry.get("kaer.instance.presence.disconnects").counter().count();
            presence.disconnect(SCOPE, IP, "instance-a", "boot-a", 1L, Arrays.asList("orders"));

            assertSession(db, "instance-a", "boot-a", "orders", false);
            assertAddress(db, IP, "orders", false);
            assertEquals(1, eventCount(db, IP, "orders", "OFFLINE", "DISCONNECT"));
            assertEquals(1.0, registry.get("kaer.instance.presence.disconnects").counter().count() - disconnectsBefore, 0.0);
            assertEquals(1.0, registry.get("kaer.instance.presence.disconnects.offline").counter().count(), 0.0);
            assertEquals(0.0, registry.get("kaer.instance.presence.disconnects.skipped").counter().count(), 0.0);
            assertTrue(ctx.getBean(InstanceMapper.class).activeReports(SCOPE, "orders", 30).isEmpty());
            assertEquals(1, ctx.getBean(InstanceMapper.class).offlineReports(SCOPE, "orders", 30, 0).size());
        }
    }

    @Test
    public void sharedAddressRemainsOnlineUntilLastSessionDisconnects() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            PresenceService presence = ctx.getBean(PresenceService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);

            report(presence, "instance-a", "boot-a", 1L, IP, "orders");
            report(presence, "instance-b", "boot-b", 1L, IP, "orders");

            presence.disconnect(SCOPE, IP, "instance-a", "boot-a", 1L, Arrays.asList("orders"));
            assertSession(db, "instance-a", "boot-a", "orders", false);
            assertSession(db, "instance-b", "boot-b", "orders", true);
            assertAddress(db, IP, "orders", true);
            assertEquals(0, eventCount(db, IP, "orders", "OFFLINE", "DISCONNECT"));
            assertEquals(1.0, registry.get("kaer.instance.presence.disconnects.skipped").counter().count(), 0.0);

            presence.disconnect(SCOPE, IP, "instance-b", "boot-b", 1L, Arrays.asList("orders"));
            assertSession(db, "instance-b", "boot-b", "orders", false);
            assertAddress(db, IP, "orders", false);
            assertEquals(1, eventCount(db, IP, "orders", "OFFLINE", "DISCONNECT"));
        }
    }

    @Test
    public void staleDisconnectCannotMarkReconnectedSessionOffline() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            PresenceService presence = ctx.getBean(PresenceService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);

            report(presence, "instance-a", "boot-a", 1L, IP, "orders");
            report(presence, "instance-a", "boot-a", 2L, IP, "orders");

            // 旧连接以较小序号关闭时，不能覆盖同 boot 新连接已经上报的更高序号。
            presence.disconnect(SCOPE, IP, "instance-a", "boot-a", 1L, Arrays.asList("orders"));
            assertSession(db, "instance-a", "boot-a", "orders", true);
            assertAddress(db, IP, "orders", true);

            presence.disconnect(SCOPE, IP, "instance-a", "boot-a", 2L, Arrays.asList("orders"));
            assertSession(db, "instance-a", "boot-a", "orders", false);
            assertAddress(db, IP, "orders", false);
        }
    }

    @Test
    public void disconnectUpdatesEachDatasetIndependently() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            PresenceService presence = ctx.getBean(PresenceService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);

            report(presence, "instance-a", "boot-a", 1L, IP, "alpha", "beta");
            report(presence, "instance-b", "boot-b", 1L, IP, "alpha");

            presence.disconnect(SCOPE, IP, "instance-a", "boot-a", 1L, Arrays.asList("beta", "alpha"));

            assertSession(db, "instance-a", "boot-a", "alpha", false);
            assertSession(db, "instance-a", "boot-a", "beta", false);
            assertSession(db, "instance-b", "boot-b", "alpha", true);
            assertAddress(db, IP, "alpha", true);
            assertAddress(db, IP, "beta", false);
            assertEquals(0, eventCount(db, IP, "alpha", "OFFLINE", "DISCONNECT"));
            assertEquals(1, eventCount(db, IP, "beta", "OFFLINE", "DISCONNECT"));
        }
    }

    @Test
    public void disconnectWithoutClientIpStillReleasesSession() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            PresenceService presence = ctx.getBean(PresenceService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);

            report(presence, "instance-a", "boot-a", 1L, null, "orders");
            assertSession(db, "instance-a", "boot-a", "orders", true);

            presence.disconnect(SCOPE, null, "instance-a", "boot-a", 1L, Arrays.asList("orders"));
            assertSession(db, "instance-a", "boot-a", "orders", false);
        }
    }

    @Test
    public void reportBatchPersistsMultipleInstancesAndKeepsDuplicateAndGenerationRules() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            PresenceService presence = ctx.getBean(PresenceService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);

            List<PresenceService.IncomingReport> firstBatch = Arrays.asList(
                    new PresenceService.IncomingReport(SCOPE, IP,
                            report("instance-a", "boot-a", 1L, 1L, 0L, "orders", "billing")),
                    new PresenceService.IncomingReport(SCOPE, IP,
                            report("instance-b", "boot-b", 1L, 1L, 0L, "orders")));
            double receivedBefore = registry.get("kaer.instance.reports.received").counter().count();
            presence.reportBatch(firstBatch);

            assertEquals(receivedBefore + 2.0,
                    registry.get("kaer.instance.reports.received").counter().count(), 0.0);
            assertSession(db, "instance-a", "boot-a", "orders", true);
            assertSession(db, "instance-a", "boot-a", "billing", true);
            assertSession(db, "instance-b", "boot-b", "orders", true);
            assertAddress(db, IP, "orders", true);
            assertAddress(db, IP, "billing", true);

            // 同 boot 的重复序号仍必须被批量路径拒绝，不能覆盖状态或推进版本。
            double duplicatesBefore = registry.get("kaer.instance.reports.duplicates").counter().count();
            presence.reportBatch(Arrays.asList(new PresenceService.IncomingReport(SCOPE, IP,
                    report("instance-a", "boot-a", 1L, 9L, 0L, "orders", "billing"))));
            // 报告中包含 orders、billing 两个订阅，每个订阅都判定为重复。
            assertEquals(duplicatesBefore + 2.0,
                    registry.get("kaer.instance.reports.duplicates").counter().count(), 0.0);
            assertEquals(Long.valueOf(1L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance='instance-a' AND boot='boot-a' AND name='orders'",
                    Long.class));

            // 状态变化的更高序号走完整 upsert，多个配置集一起更新。
            presence.reportBatch(Arrays.asList(new PresenceService.IncomingReport(SCOPE, IP,
                    report("instance-a", "boot-a", 2L, 5L, 0L, "orders", "billing"))));
            assertEquals(Long.valueOf(2L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance='instance-a' AND boot='boot-a' AND name='billing'",
                    Long.class));
            assertEquals(Long.valueOf(5L), db.queryForObject(
                    "SELECT applied FROM instance_report WHERE instance='instance-a' AND boot='boot-a' AND name='billing'",
                    Long.class));

            // 站点代次为 0 时，携带旧代次 1 的报告必须被跳过且不修改会话。
            double staleBefore = registry.get("kaer.instance.reports.stale.generations").counter().count();
            presence.reportBatch(Arrays.asList(new PresenceService.IncomingReport(SCOPE, IP,
                    report("instance-b", "boot-b", 2L, 7L, 1L, "orders"))));
            assertEquals(staleBefore + 1.0,
                    registry.get("kaer.instance.reports.stale.generations").counter().count(), 0.0);
            assertEquals(Long.valueOf(1L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance='instance-b' AND boot='boot-b' AND name='orders'",
                    Long.class));
        }
    }

    private static ConfigurableApplicationContext startContext() {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=test-client-token-0001",
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--kaer.instance-active-seconds=30",
                "--kaer.instance-scan-ms=600000",
                "--kaer.instance-scan-initial-delay-ms=600000",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID());
    }

    private static void report(PresenceService presence, String instance, String boot, long sequence,
                               String ip, String... dataSetIds) {
        presence.report(SCOPE, ip, report(instance, boot, sequence, 1L, 0L, dataSetIds));
    }

    private static Wire.ClientReport report(String instance, String boot, long sequence, long applied,
                                            long generation, String... dataSetIds) {
        Wire.ClientReport.Builder report = Wire.ClientReport.newBuilder()
                .setInstance(instance).setBoot(boot).setSequence(sequence);
        for (String dataSetId : dataSetIds) {
            report.addSubscriptions(Wire.Subscription.newBuilder()
                    .setDataSetId(dataSetId).setRevision(applied).setFetched(applied).setApplied(applied)
                    .setGeneration(generation).build());
        }
        return report.build();
    }

    private static void assertSession(JdbcTemplate db, String instance, String boot, String dataSetId,
                                      boolean connected) {
        assertEquals(Boolean.valueOf(connected), db.queryForObject(
                "SELECT connected FROM instance_report WHERE scope=? AND name=? AND instance=? AND boot=?",
                Boolean.class, SCOPE, dataSetId, instance, boot));
    }

    private static void assertAddress(JdbcTemplate db, String ip, String dataSetId, boolean online) {
        assertEquals(Boolean.valueOf(online), db.queryForObject(
                "SELECT online FROM subscription_ip WHERE scope=? AND name=? AND ip=?",
                Boolean.class, SCOPE, dataSetId, ip));
    }

    private static int eventCount(JdbcTemplate db, String ip, String dataSetId, String type, String reason) {
        return db.queryForObject("SELECT COUNT(*) FROM subscription_ip_event "
                        + "WHERE scope=? AND name=? AND ip=? AND event_type=? AND reason=?",
                Integer.class, SCOPE, dataSetId, ip, type, reason);
    }
}
