package meepio.kaer.server.instance;

import meepio.kaer.server.KaerServer;
import meepio.kaer.server.api.WatchSessionsApi;
import meepio.kaer.storage.mapper.WatchSessionMapper;
import meepio.kaer.storage.model.WatchSessionTouch;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** 验证 Watch 会话目录在 H2 上的创建、上报刷新、关闭、异常收敛、清理和分页过滤。 */
public class WatchSessionServiceIntegrationTest {
    @Test
    public void openTouchCloseAndLateOpenKeepFirstLifecycleState() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            WatchSessionService service = ctx.getBean(WatchSessionService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            String scope = "a/watch/open";

            service.open("session-open", scope, "instance-a", "10.0.0.1", "node-a");
            assertLifecycle(db, "session-open", true, "", null, "");

            assertEquals(1, service.report("session-open", scope, "instance-a", "10.0.0.1", "node-a", "boot-a"));
            assertLifecycle(db, "session-open", true, "boot-a", null, "");

            assertEquals(1, service.close("session-open", scope, "instance-a", "10.0.0.1", "node-a",
                    "boot-a", "COMPLETED"));
            assertLifecycle(db, "session-open", false, "boot-a", Boolean.TRUE, "COMPLETED");

            // 重复关闭和晚到的 open 都不能刷新首次关闭时间与关闭原因。
            assertEquals(0, service.close("session-open", scope, "instance-a", "10.0.0.1", "node-a",
                    "boot-a", "SHUTDOWN"));
            service.open("session-open", scope, "instance-a", "10.0.0.1", "node-a");
            assertLifecycle(db, "session-open", false, "boot-a", Boolean.TRUE, "COMPLETED");

            // 尚未写入 open 就关闭时必须留下关闭行，后续晚到的 open 也不能将其复活。
            assertEquals(1, service.close("session-late", scope, "instance-b", "10.0.0.2", "node-b",
                    "boot-b", "CLIENT_ERROR"));
            assertLifecycle(db, "session-late", false, "boot-b", Boolean.TRUE, "CLIENT_ERROR");
            service.open("session-late", scope, "instance-b", "10.0.0.2", "node-b");
            assertLifecycle(db, "session-late", false, "boot-b", Boolean.TRUE, "CLIENT_ERROR");
            assertNull(db.queryForObject(
                    "SELECT last_report_at FROM watch_session WHERE session_id='session-late'", Object.class));
        }
    }

    @Test
    public void reportBeforeOpenCreatesOnlineSessionAndClosedSessionStaysOffline() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            WatchSessionService service = ctx.getBean(WatchSessionService.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            String scope = "a/watch/race";

            // 首次报告先于异步 open 落库时，直接建立在线会话并保留 boot 与最近上报时间。
            assertEquals(1, service.report("session-early", scope, "instance-early", "10.0.0.1",
                    "node-early", "boot-early"));
            assertLifecycle(db, "session-early", true, "boot-early", null, "");
            assertNotNull(db.queryForObject(
                    "SELECT last_report_at FROM watch_session WHERE session_id='session-early'", Object.class));

            // 晚到的 open 不得覆盖已经写入的 boot 和最近上报时间。
            service.open("session-early", scope, "instance-early", "10.0.0.1", "node-early");
            assertLifecycle(db, "session-early", true, "boot-early", null, "");
            assertNotNull(db.queryForObject(
                    "SELECT last_report_at FROM watch_session WHERE session_id='session-early'", Object.class));

            // 会话关闭后的晚到报告不能将其重新写成在线，也不能改写最近上报字段。
            Object reportedAt = db.queryForObject(
                    "SELECT last_report_at FROM watch_session WHERE session_id='session-early'", Object.class);
            assertEquals(1, service.close("session-early", scope, "instance-early", "10.0.0.1",
                    "node-early", "boot-early", "CANCEL"));
            assertEquals(0, service.report("session-early", scope, "instance-early", "10.0.0.1",
                    "node-early", "boot-late"));
            assertLifecycle(db, "session-early", false, "boot-early", Boolean.TRUE, "CANCEL");
            assertEquals(reportedAt, db.queryForObject(
                    "SELECT last_report_at FROM watch_session WHERE session_id='session-early'", Object.class));
        }
    }

    @Test
    public void batchTouchAndListFiltersReturnCurrentDirectoryView() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            WatchSessionService service = ctx.getBean(WatchSessionService.class);
            WatchSessionMapper mapper = ctx.getBean(WatchSessionMapper.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            String scope = "a/watch/list";

            service.open("session-a", scope, "instance-a", "10.0.0.1", "node-a");
            service.open("session-b", scope, "instance-b", "10.0.0.2", "node-b");
            service.open("session-c", scope, "instance-c", "10.0.0.3", "node-c");
            assertEquals(2, service.reportBatch(Arrays.asList(
                    new WatchSessionTouch("session-a", "boot-a"),
                    new WatchSessionTouch("session-b", "boot-b"))));
            assertEquals("boot-a", db.queryForObject(
                    "SELECT boot FROM watch_session WHERE session_id='session-a'", String.class));
            assertNotNull(db.queryForObject(
                    "SELECT last_report_at FROM watch_session WHERE session_id='session-a'", Object.class));
            assertReport(db, scope, "orders", "instance-a", "boot-a");
            assertReport(db, scope, "billing", "instance-b", "boot-b");

            List<Map<String, Object>> firstPage = mapper.list(scope, null, null, null, true, 90, 2, 0);
            List<Map<String, Object>> secondPage = mapper.list(scope, null, null, null, true, 90, 2, 2);
            assertEquals(2, firstPage.size());
            assertEquals(1, secondPage.size());

            List<Map<String, Object>> byInstance = mapper.list(scope, null, "instance-a", null, true, 90, 10, 0);
            assertEquals(1, byInstance.size());
            assertEquals("session-a", value(byInstance.get(0), "SESSION_ID"));
            assertEquals("ONLINE", value(byInstance.get(0), "STATUS"));

            List<Map<String, Object>> byNode = mapper.list(scope, null, null, "node-b", true, 90, 10, 0);
            assertEquals(1, byNode.size());
            assertEquals("session-b", value(byNode.get(0), "SESSION_ID"));

            List<Map<String, Object>> byDataSet = mapper.list(scope, "orders", null, null, true, 90, 10, 0);
            assertEquals(1, byDataSet.size());
            assertEquals("session-a", value(byDataSet.get(0), "SESSION_ID"));
        }
    }

    @Test
    public void staleScanPurgeAndActiveOnlyViewSeparateOnlineFromHistory() {
        try (ConfigurableApplicationContext ctx = startContext()) {
            WatchSessionService service = ctx.getBean(WatchSessionService.class);
            WatchSessionMapper mapper = ctx.getBean(WatchSessionMapper.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            String scope = "a/watch/stale";

            service.open("session-stale", scope, "instance-a", "10.0.0.1", "node-a");
            service.open("session-fresh", scope, "instance-b", "10.0.0.2", "node-b");
            service.report("session-stale", scope, "instance-a", "10.0.0.1", "node-a", "boot-a");
            service.report("session-fresh", scope, "instance-b", "10.0.0.2", "node-b", "boot-b");
            db.update("UPDATE watch_session SET opened_at=TIMESTAMPADD(SECOND,-180,CURRENT_TIMESTAMP), "
                    + "last_report_at=TIMESTAMPADD(SECOND,-120,CURRENT_TIMESTAMP) WHERE session_id='session-stale'");

            assertEquals(1, service.closeStale(60));
            assertLifecycle(db, "session-stale", false, "boot-a", Boolean.TRUE, "STALE");
            assertLifecycle(db, "session-fresh", true, "boot-b", null, "");
            assertEquals(1, mapper.list(scope, null, null, null, true, 60, 10, 0).size());
            List<Map<String, Object>> all = mapper.list(scope, null, null, null, false, 60, 10, 0);
            assertEquals(2, all.size());
            assertTrue(all.stream().anyMatch(row -> "OFFLINE".equals(value(row, "STATUS"))
                    && "session-stale".equals(value(row, "SESSION_ID"))));

            service.close("session-old", scope, "instance-c", "10.0.0.3", "node-c", "boot-c", "COMPLETED");
            db.update("UPDATE watch_session SET closed_at=TIMESTAMPADD(DAY,-40,CURRENT_TIMESTAMP) "
                    + "WHERE session_id='session-old'");
            assertEquals(1, service.purgeClosed(30));
            assertEquals(Integer.valueOf(0), db.queryForObject(
                    "SELECT COUNT(*) FROM watch_session WHERE session_id='session-old'", Integer.class));
        }
    }

    @Test
    public void apiListsSessionsWithPaginationFiltersAndScopeAuthorization() {
        String admin = "watch-admin-token-0001";
        try (ConfigurableApplicationContext ctx = startContext(admin)) {
            WatchSessionService service = ctx.getBean(WatchSessionService.class);
            WatchSessionsApi api = ctx.getBean(WatchSessionsApi.class);
            String scope = "a/watch/prod";
            for (int i = 1; i <= 6; i++) {
                service.open("session-" + i, scope, "instance-" + i, "10.0.0." + i, "node-" + i);
            }

            Map<String, Object> first = api.list("Bearer " + admin, scope, 1, 5,
                    null, null, null, true);
            assertEquals(1, first.get("page"));
            assertEquals(5, first.get("pageSize"));
            assertEquals(90, first.get("activeSeconds"));
            assertEquals(Boolean.TRUE, first.get("hasMore"));
            assertEquals(5, ((List<?>) first.get("items")).size());

            Map<String, Object> second = api.list("Bearer " + admin, scope, 2, 5,
                    null, null, null, true);
            assertEquals(Boolean.FALSE, second.get("hasMore"));
            assertEquals(1, ((List<?>) second.get("items")).size());

            Map<String, Object> filtered = api.list("Bearer " + admin, scope, 1, 5,
                    null, "instance-2", "node-2", true);
            assertEquals(1, ((List<?>) filtered.get("items")).size());

            assertEquals(400, assertThrows(ResponseStatusException.class,
                    () -> api.list("Bearer " + admin, scope, 0, 10,
                            null, null, null, true)).getRawStatusCode());
            assertEquals(400, assertThrows(ResponseStatusException.class,
                    () -> api.list("Bearer " + admin, scope, 1, 7,
                            null, null, null, true)).getRawStatusCode());
            assertEquals(400, assertThrows(ResponseStatusException.class,
                    () -> api.list("Bearer " + admin, scope, 1, 10,
                            null, "bad instance!", null, true)).getRawStatusCode());
            assertEquals(403, assertThrows(ResponseStatusException.class,
                    () -> api.list("Bearer " + admin, "a/watch/other", 1, 10,
                            null, null, null, true)).getRawStatusCode());
        }
    }

    private static ConfigurableApplicationContext startContext() {
        return startContext(UUID.randomUUID().toString());
    }

    private static ConfigurableApplicationContext startContext(String admin) {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.clients=a/watch/prod=test-client-token-0001",
                "--kaer.admins=a/watch/prod=" + admin,
                "--kaer.instance-scan-ms=600000",
                "--kaer.instance-scan-initial-delay-ms=600000",
                "--kaer.watch-session.scan-ms=600000",
                "--kaer.watch-session.scan-initial-delay-ms=600000",
                "--kaer.watch-session.cleanup-delay-ms=600000",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    }

    private static void assertLifecycle(JdbcTemplate db, String sessionId, boolean connected, String boot,
                                        Boolean closed, String reason) {
        Map<String, Object> row = db.queryForMap(
                "SELECT connected,boot,closed_at,close_reason FROM watch_session WHERE session_id=?", sessionId);
        assertEquals(Boolean.valueOf(connected), row.get("CONNECTED"));
        assertEquals(boot, row.get("BOOT"));
        assertEquals(reason, row.get("CLOSE_REASON"));
        if (closed == null) assertNull(row.get("CLOSED_AT"));
        else assertNotNull(row.get("CLOSED_AT"));
    }

    private static void assertReport(JdbcTemplate db, String scope, String dataSetId, String instance, String boot) {
        db.update("INSERT INTO instance_report(scope,name,instance,boot,applied,revision,fetched,seq,error,seen,connected) "
                        + "VALUES(?,?,?,?,0,0,0,0,'',CURRENT_TIMESTAMP,TRUE)",
                scope, dataSetId, instance, boot);
    }

    private static Object value(Map<String, Object> row, String key) {
        if (row.containsKey(key)) return row.get(key);
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) return entry.getValue();
        }
        return null;
    }
}
