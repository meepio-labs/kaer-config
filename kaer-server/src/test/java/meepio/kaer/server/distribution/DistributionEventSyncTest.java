package meepio.kaer.server.distribution;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Context;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.MeterRegistry;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.event.DistributionChangeBus;
import meepio.kaer.server.event.DistributionChangeEvent;
import meepio.kaer.server.event.DistributionEventSync;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** 验证可选跨节点事件同步的事务提交时机、令牌校验、本机总线唤醒和数据库轮询兜底边界。 */
public class DistributionEventSyncTest {
    /** 测试使用的隔离范围。 */
    private static final String SCOPE = "a/event/prod";
    /** 事件接收共享令牌。 */
    private static final String EVENT_TOKEN = "event-sync-token-0123456789";

    /** 对端接收到的请求记录。 */
    private static final class Received {
        final String token;
        final String body;

        Received(String token, String body) {
            this.token = token;
            this.body = body;
        }
    }

    /** 启动真实服务上下文，按测试需要选择 Web 或非 Web 模式。 */
    private static ConfigurableApplicationContext startContext(WebApplicationType type, String... extraArgs) {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(type);
        List<String> arguments = new ArrayList<>();
        arguments.add("--server.port=0");
        arguments.add("--kaer.release.local-only=true");
        arguments.add("--kaer.grpc.port=0");
        arguments.add("--kaer.clients=" + SCOPE + "=" + UUID.randomUUID());
        arguments.add("--kaer.admins=" + SCOPE + "=" + UUID.randomUUID());
        arguments.add("--kaer.distribution.poll-ms=600000");
        arguments.add("--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID());
        Collections.addAll(arguments, extraArgs);
        return app.run(arguments.toArray(new String[0]));
    }

    /** 发布指定修订之上的一份配置。 */
    private static void publishVersion(ReleaseService releases, long baseRevision, String dataSetId,
                                       String content) throws Exception {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = baseRevision;
        command.reason = "event-sync";
        command.action = "publish";
        command.content = content;
        releases.change(SCOPE, dataSetId, command);
    }

    /** 读取请求体全部字节。 */
    private static byte[] readAll(InputStream input) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        int read;
        while ((read = input.read(buffer)) >= 0) output.write(buffer, 0, read);
        return output.toByteArray();
    }

    /** 发送 JSON 请求并返回响应状态码。 */
    private static int postEvent(int port, String token, String body) throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(
                "http://127.0.0.1:" + port + DistributionEventSync.EVENT_PATH).openConnection();
        connection.setRequestMethod("POST");
        connection.setConnectTimeout(3000);
        connection.setReadTimeout(3000);
        connection.setDoOutput(true);
        connection.setRequestProperty("Content-Type", "application/json");
        if (token != null) connection.setRequestProperty(DistributionEventSync.TOKEN_HEADER, token);
        try (OutputStream output = connection.getOutputStream()) {
            output.write(body.getBytes(StandardCharsets.UTF_8));
        }
        return connection.getResponseCode();
    }

    /** 反射读取私有字段。 */
    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    /** 反射读取 gRPC Context 键。 */
    @SuppressWarnings("unchecked")
    private static Context.Key<String> contextKey(String fieldName) throws Exception {
        return (Context.Key<String>) fieldOf(Distribution.class, null, fieldName);
    }

    /** 读取静态或实例字段，支持测试反射调用。 */
    private static Object fieldOf(Class<?> type, Object target, String name) throws Exception {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    /** 在正确的 gRPC Context 中调用私有 watch 方法打开受控连接。 */
    @SuppressWarnings("unchecked")
    private static StreamObserver<Wire.ClientReport> openWatch(Distribution distribution, String instance,
                                                               ServerCallStreamObserver<Wire.Target> out)
            throws Exception {
        Method method = Distribution.class.getDeclaredMethod("watch", StreamObserver.class);
        method.setAccessible(true);
        AtomicReference<StreamObserver<Wire.ClientReport>> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Context.current().withValue(contextKey("SCOPE"), SCOPE)
                .withValue(contextKey("INSTANCE"), instance)
                .withValue(contextKey("CLIENT_IP"), "127.0.0.1")
                .withValue(contextKey("CREDENTIAL_DIGEST"), "test-digest").run(() -> {
            try {
                result.set((StreamObserver<Wire.ClientReport>) method.invoke(distribution, out));
            } catch (Throwable failure) {
                error.set(failure);
            }
        });
        if (error.get() != null) throw new IllegalStateException(error.get());
        return result.get();
    }

    /** 订阅指定配置集，触发首轮目标下发。 */
    private static void subscribe(StreamObserver<Wire.ClientReport> upstream, String instance, String dataSetId) {
        upstream.onNext(Wire.ClientReport.newBuilder()
                .setInstance(instance).setBoot("boot-" + instance).setSequence(1)
                .addSubscriptions(Wire.Subscription.newBuilder().setDataSetId(dataSetId).build())
                .build());
    }

    /** 最小下行观察者，只记录收到的目标。 */
    private static final class TargetObserver extends ServerCallStreamObserver<Wire.Target> {
        final List<Wire.Target> sent = new CopyOnWriteArrayList<>();

        @Override public void onNext(Wire.Target value) { sent.add(value); }
        @Override public void onError(Throwable t) { }
        @Override public void onCompleted() { }
        @Override public boolean isReady() { return true; }
        @Override public void setOnReadyHandler(Runnable runnable) { }
        @Override public void disableAutoInboundFlowControl() { }
        @Override public void request(int count) { }
        @Override public void setMessageCompression(boolean enable) { }
        @Override public boolean isCancelled() { return false; }
        @Override public void setOnCancelHandler(Runnable runnable) { }
        @Override public void setCompression(String compression) { }
        @Override public void setOnCloseHandler(Runnable runnable) { }
    }

    /** 事务提交后应异步投递到配置的对端节点，回滚事务不得产生事件。 */
    @Test public void publishesAfterCommitToPeerAndSkipsRolledBackTransaction() throws Exception {
        List<Received> received = new CopyOnWriteArrayList<>();
        HttpServer peer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        peer.createContext(DistributionEventSync.EVENT_PATH, exchange -> {
            String token = exchange.getRequestHeaders().getFirst(DistributionEventSync.TOKEN_HEADER);
            String body = new String(readAll(exchange.getRequestBody()), StandardCharsets.UTF_8);
            received.add(new Received(token, body));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        peer.start();
        int peerPort = peer.getAddress().getPort();
        ObjectMapper json = new ObjectMapper();
        try (ConfigurableApplicationContext ctx = startContext(WebApplicationType.NONE,
                "--kaer.distribution.event-sync.enabled=true",
                "--kaer.distribution.event-sync.peers=http://127.0.0.1:" + peerPort,
                "--kaer.distribution.event-sync.token=" + EVENT_TOKEN,
                "--kaer.distribution.event-sync.node-id=event-test-node")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);

            publishVersion(releases, 0, "order", "timeout=1");
            waitUntil(() -> received.size() >= 1);
            Received first = received.get(0);
            assertEquals(EVENT_TOKEN, first.token);
            JsonNode body = json.readTree(first.body);
            assertEquals(SCOPE, body.get("scope").asText());
            assertEquals("order", body.get("dataSetId").asText());
            assertEquals(1L, body.get("revision").asLong());
            assertEquals("event-test-node", body.get("source").asText());
            assertEquals(1.0, registry.get("kaer.distribution.event.sync.published").counter().count(), 0.001);
            assertEquals(1.0, registry.get("kaer.distribution.event.sync.delivered").counter().count(), 0.001);

            // 外层事务回滚时，发布事务的 afterCommit 不应触发，对端不会收到提前唤醒。
            PlatformTransactionManager tx = ctx.getBean(PlatformTransactionManager.class);
            new TransactionTemplate(tx).execute(status -> {
                try {
                    publishVersion(releases, 1, "order", "timeout=2");
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                status.setRollbackOnly();
                return null;
            });
            Thread.sleep(300L);
            assertEquals(1, received.size());
            assertEquals(1.0, registry.get("kaer.distribution.event.sync.published").counter().count(), 0.001);
        } finally {
            peer.stop(0);
        }
    }

    /** 本机事务提交后应通过事件总线立即唤醒订阅连接，不依赖被拉长的数据库轮询周期。 */
    @Test public void localBusWakesSubscriberWithoutDatabasePolling() throws Exception {
        try (ConfigurableApplicationContext ctx = startContext(WebApplicationType.NONE,
                "--kaer.distribution.event-sync.enabled=true",
                "--kaer.distribution.event-sync.token=" + EVENT_TOKEN,
                "--kaer.distribution.event-sync.node-id=local-node")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            publishVersion(releases, 0, "order", "timeout=1");

            TargetObserver observer = new TargetObserver();
            String instance = "instance-event";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, observer);
            subscribe(upstream, instance, "order");
            waitUntil(() -> observer.sent.size() == 1);
            assertEquals(1L, observer.sent.get(0).getVersion());

            double appliedBefore = registry.get("kaer.distribution.event.sync.applied").counter().count();
            publishVersion(releases, 1, "order", "timeout=2");
            waitUntil(() -> observer.sent.size() == 2);
            assertEquals(2L, observer.sent.get(1).getVersion());
            assertEquals("order", observer.sent.get(1).getDataSetId());
            assertTrue(registry.get("kaer.distribution.event.sync.applied").counter().count() >= appliedBefore + 1.0);
        }
    }

    /** 接收端点应拒绝错误令牌和非法字段，正确请求则发布到本机事件总线并计数。 */
    @Test public void receiverEndpointValidatesTokenAndPublishesToBus() throws Exception {
        try (ConfigurableApplicationContext ctx = startContext(WebApplicationType.SERVLET,
                "--server.address=127.0.0.1",
                "--kaer.distribution.event-sync.enabled=true",
                "--kaer.distribution.event-sync.token=" + EVENT_TOKEN)) {
            int port = Integer.parseInt(ctx.getEnvironment().getProperty("local.server.port"));
            DistributionChangeBus bus = ctx.getBean(DistributionChangeBus.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            List<DistributionChangeEvent> events = new CopyOnWriteArrayList<>();
            bus.subscribe(events::add);

            String valid = "{\"scope\":\"a/event/prod\",\"dataSetId\":\"order\",\"revision\":7,"
                    + "\"source\":\"peer-a\",\"emittedAt\":123}";
            assertEquals(401, postEvent(port, "wrong-token", valid));
            assertEquals(401, postEvent(port, null, valid));
            assertEquals(400, postEvent(port, EVENT_TOKEN, ""));
            assertEquals(400, postEvent(port, EVENT_TOKEN,
                    "{\"scope\":\"\",\"dataSetId\":\"order\",\"revision\":1}"));
            assertEquals(400, postEvent(port, EVENT_TOKEN,
                    "{\"scope\":\"a/event/prod\",\"dataSetId\":\"../escape\",\"revision\":1}"));
            assertEquals(400, postEvent(port, EVENT_TOKEN,
                    "{\"scope\":\"a/event/prod\",\"dataSetId\":\"order\",\"revision\":-1}"));
            assertTrue(events.isEmpty());

            assertEquals(200, postEvent(port, EVENT_TOKEN, valid));
            assertEquals(1, events.size());
            assertEquals(SCOPE, events.get(0).scope);
            assertEquals("order", events.get(0).dataSetId);
            assertEquals(7L, events.get(0).revision);
            assertEquals("peer-a", events.get(0).source);
            assertEquals(1.0, registry.get("kaer.distribution.event.sync.received").counter().count(), 0.001);

            // 工作空间级事件使用 "*"，不按配置集标识校验。
            assertEquals(200, postEvent(port, EVENT_TOKEN,
                    "{\"scope\":\"a/event/prod\",\"dataSetId\":\"*\",\"revision\":3}"));
            assertEquals(2, events.size());
            assertEquals("*", events.get(1).dataSetId);
        }
    }

    /** 默认关闭事件同步时接收端点应表现为不存在。 */
    @Test public void disabledReceiverReturnsNotFound() throws Exception {
        try (ConfigurableApplicationContext ctx = startContext(WebApplicationType.SERVLET,
                "--server.address=127.0.0.1")) {
            int port = Integer.parseInt(ctx.getEnvironment().getProperty("local.server.port"));
            assertEquals(404, postEvent(port, EVENT_TOKEN,
                    "{\"scope\":\"a/event/prod\",\"dataSetId\":\"order\",\"revision\":1}"));
        }
    }

    /** 轮询等待异步投递或事件唤醒完成。 */
    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 8000L;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(20L);
        }
        assertTrue("condition not reached before timeout", condition.getAsBoolean());
    }
}
