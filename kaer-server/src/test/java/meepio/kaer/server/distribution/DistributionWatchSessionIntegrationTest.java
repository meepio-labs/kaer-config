package meepio.kaer.server.distribution;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** 验证真实 Watch 流生命周期会写入独立的会话目录，并保留每次关闭的原因。 */
public class DistributionWatchSessionIntegrationTest {
    /** 测试使用的隔离范围。 */
    private static final String SCOPE = "a/watch-session/it";
    /** 显式配置的分发节点标识。 */
    private static final String NODE_ID = "node-watch-session-it";

    @Test
    public void watchReportRefreshesBootAndLastReportTime() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            ManagedChannel channel = channel(ctx);
            try {
                String instance = "instance-report-directory";
                WatchStream watch = openWatch(channel, token, instance);
                Map<String, Object> opened = awaitOpen(db, instance);
                assertEquals(Boolean.TRUE, value(opened, "CONNECTED"));
                assertEquals("", value(opened, "BOOT"));
                assertNull(value(opened, "LAST_REPORT_AT"));
                assertEquals(NODE_ID, value(opened, "NODE_ID"));

                report(watch, instance, "boot-directory", 1L, "orders");
                await("watch session report refresh", () -> {
                    Map<String, Object> row = session(db, instance);
                    return row != null && "boot-directory".equals(value(row, "BOOT"))
                            && value(row, "LAST_REPORT_AT") != null;
                });
                Map<String, Object> reported = session(db, instance);
                assertNotNull(reported);
                assertEquals(Boolean.TRUE, value(reported, "CONNECTED"));
                assertEquals("boot-directory", value(reported, "BOOT"));
                assertEquals(NODE_ID, value(reported, "NODE_ID"));
                watch.complete();
                awaitClosed(db, instance, "COMPLETED");
            } finally {
                close(channel);
            }
        }
    }

    @Test
    public void watchCloseReasonsDistinguishCompletedCancelAndClientError() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            ManagedChannel channel = channel(ctx);
            try {
                String completedInstance = "instance-completed";
                WatchStream completed = openWatch(channel, token, completedInstance);
                awaitOpen(db, completedInstance);
                completed.complete();
                awaitClosed(db, completedInstance, "COMPLETED");
                await("downstream completed after watch completion", completed.completed::get);

                String cancelledInstance = "instance-cancelled";
                WatchStream cancelled = openWatch(channel, token, cancelledInstance);
                awaitOpen(db, cancelledInstance);
                cancelled.cancel();
                awaitClosed(db, cancelledInstance, "CANCEL");

                // gRPC 服务端无法区分客户端主动取消与客户端侧 onError，两者都以取消回调到达，统一记录 CANCEL。
                String clientErrorInstance = "instance-client-error";
                WatchStream clientError = openWatch(channel, token, clientErrorInstance);
                awaitOpen(db, clientErrorInstance);
                clientError.fail();
                awaitClosed(db, clientErrorInstance, "CANCEL");
            } finally {
                close(channel);
            }
        }
    }

    @Test
    public void shutdownStillPersistsWatchSessionClose() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            ManagedChannel channel = channel(ctx);
            try {
                String instance = "instance-shutdown";
                openWatch(channel, token, instance);
                awaitOpen(db, instance);

                distribution.stop();

                awaitClosed(db, instance, "SHUTDOWN");
            } finally {
                close(channel);
            }
        }
    }

    private static ConfigurableApplicationContext startContext(String token) {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.node.id=" + NODE_ID,
                "--kaer.clients=" + SCOPE + "=" + token,
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--kaer.distribution.poll-ms=600000",
                "--kaer.distribution.watch-idle-ms=600000",
                "--kaer.instance-scan-ms=600000",
                "--kaer.instance-scan-initial-delay-ms=600000",
                "--kaer.watch-session.scan-ms=600000",
                "--kaer.watch-session.scan-initial-delay-ms=600000",
                "--kaer.watch-session.cleanup-delay-ms=600000",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    }

    private static ManagedChannel channel(ConfigurableApplicationContext ctx) {
        String address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();
        return Grpc.newChannelBuilder(address, InsecureChannelCredentials.create()).build();
    }

    private static WatchStream openWatch(ManagedChannel channel, String token, String instance) {
        Metadata metadata = new Metadata();
        metadata.put(Rpc.TOKEN, "Bearer " + token);
        metadata.put(Metadata.Key.of("kaer-instance", Metadata.ASCII_STRING_MARSHALLER), instance);
        Channel intercepted = ClientInterceptors.intercept(channel,
                MetadataUtils.newAttachHeadersInterceptor(metadata));
        WatchStream watch = new WatchStream();
        watch.upstream = ClientCalls.asyncBidiStreamingCall(
                intercepted.newCall(Rpc.WATCH, CallOptions.DEFAULT), watch.downstream);
        return watch;
    }

    private static void report(WatchStream watch, String instance, String boot, long sequence, String dataSetId) {
        watch.upstream.onNext(Wire.ClientReport.newBuilder()
                .setInstance(instance).setBoot(boot).setSequence(sequence)
                .addSubscriptions(Wire.Subscription.newBuilder().setDataSetId(dataSetId).build())
                .build());
    }

    private static Map<String, Object> awaitOpen(JdbcTemplate db, String instance) throws Exception {
        await("watch session open for " + instance, () -> session(db, instance) != null);
        return session(db, instance);
    }

    private static Map<String, Object> awaitClosed(JdbcTemplate db, String instance, String reason) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        Map<String, Object> row = null;
        while (true) {
            row = session(db, instance);
            if (row != null && Boolean.FALSE.equals(value(row, "CONNECTED"))
                    && reason.equals(value(row, "CLOSE_REASON"))) {
                assertNotNull(value(row, "CLOSED_AT"));
                return row;
            }
            if (System.nanoTime() >= deadline) {
                fail("timed out waiting for watch session close " + reason + " for " + instance
                        + ", actual=" + row);
            }
            Thread.sleep(20L);
        }
    }

    private static Map<String, Object> session(JdbcTemplate db, String instance) {
        List<Map<String, Object>> rows = db.queryForList(
                "SELECT session_id,boot,connected,node_id,last_report_at,closed_at,close_reason "
                        + "FROM watch_session WHERE scope=? AND instance=? ORDER BY opened_at DESC",
                SCOPE, instance);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private static Object value(Map<String, Object> row, String key) {
        if (row.containsKey(key)) return row.get(key);
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) return entry.getValue();
        }
        return null;
    }

    private static void await(String description, BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("timed out waiting for " + description);
            Thread.sleep(20L);
        }
    }

    private static void close(ManagedChannel channel) {
        channel.shutdownNow();
        try {
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class WatchStream {
        final AtomicBoolean completed = new AtomicBoolean();
        final StreamObserver<Wire.Target> downstream = new StreamObserver<Wire.Target>() {
            @Override public void onNext(Wire.Target value) { }
            @Override public void onError(Throwable t) { }
            @Override public void onCompleted() { completed.set(true); }
        };
        StreamObserver<Wire.ClientReport> upstream;

        void complete() {
            upstream.onCompleted();
        }

        void cancel() {
            ((ClientCallStreamObserver<Wire.ClientReport>) upstream).cancel("test cancel", null);
        }

        void fail() {
            upstream.onError(Status.ABORTED.withDescription("test client error").asRuntimeException());
        }
    }
}
