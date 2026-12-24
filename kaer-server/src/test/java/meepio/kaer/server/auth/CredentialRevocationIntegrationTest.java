package meepio.kaer.server.auth;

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
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.MeterRegistry;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.distribution.Distribution;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import static org.junit.Assert.*;

/**
 * 验证凭证文件变化后分发节点会主动断开被吊销的在线 Watch 连接。
 *
 * <p>用例启动真实的一体化节点和 gRPC 端口，模拟客户端使用客户端令牌建立 Watch；随后从凭证文件移除
 * 该令牌并触发热加载，断言在线流立即收到 UNAUTHENTICATED、在线连接数回落、吊销指标增长，且旧令牌
 * 无法再发起新的 GetSnapshot 请求。</p>
 */
public class CredentialRevocationIntegrationTest {
    /** 测试使用的租户、应用和环境隔离范围。 */
    private static final String SCOPE = "a/revoke/prod";

    /** 携带客户端令牌和实例名的 gRPC 请求头。 */
    private static Metadata metadata(String token, String instance) {
        Metadata headers = new Metadata();
        headers.put(Rpc.TOKEN, "Bearer " + token);
        headers.put(Metadata.Key.of("kaer-instance", Metadata.ASCII_STRING_MARSHALLER), instance);
        return headers;
    }

    /** 轮询等待条件成立，超时后直接失败并给出正在等待的条件提示。 */
    private static void await(String description, BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("timed out waiting for " + description);
            Thread.sleep(20L);
        }
    }

    /** 移除客户端令牌后，已建立的 Watch 必须被强制断开，新请求也必须立即鉴权失败。 */
    @Test public void revokedClientTokenClosesActiveWatch() throws Exception {
        String admin = "admin-token-revoke-it-01";
        String client = "client-token-revoke-it-01";
        Path authFile = Files.createTempFile("kaer-auth-revoke-", ".properties");
        try {
            Files.write(authFile, ("kaer.admins=" + SCOPE + "=" + admin + "\n"
                    + "kaer.clients=" + SCOPE + "=" + client + "\n").getBytes(StandardCharsets.UTF_8));
            SpringApplication app = new SpringApplication(KaerServer.class);
            app.setWebApplicationType(WebApplicationType.NONE);
            try (ConfigurableApplicationContext ctx = app.run(
                    "--kaer.release.local-only=true",
                    "--kaer.grpc.port=0",
                    "--kaer.auth.file=" + authFile,
                    "--kaer.auth.reload-ms=0",
                    "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
                Access access = ctx.getBean(Access.class);
                MeterRegistry registry = ctx.getBean(MeterRegistry.class);
                String address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();
                String instance = "revoke-instance";
                ManagedChannel channel = Grpc.newChannelBuilder(address, InsecureChannelCredentials.create()).build();
                try {
                    Channel intercepted = ClientInterceptors.intercept(channel,
                            MetadataUtils.newAttachHeadersInterceptor(metadata(client, instance)));
                    LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();
                    StreamObserver<Wire.Target> downstream = new StreamObserver<Wire.Target>() {
                        @Override public void onNext(Wire.Target value) { }
                        @Override public void onError(Throwable t) { errors.offer(t); }
                        @Override public void onCompleted() { errors.offer(Status.UNAVAILABLE.asRuntimeException()); }
                    };
                    StreamObserver<Wire.ClientReport> upstream = ClientCalls.asyncBidiStreamingCall(
                            intercepted.newCall(Rpc.WATCH, CallOptions.DEFAULT), downstream);
                    // 发送一次合法实例报告，确认服务端已经完成 Watch 注册并进入在线状态。
                    upstream.onNext(Wire.ClientReport.newBuilder()
                            .setInstance(instance).setBoot("boot-revoke").setSequence(1).build());
                    await("active watch to be registered",
                            () -> registry.get("kaer.distribution.active.watches").gauge().value() >= 1.0);

                    // 从凭证文件移除客户端令牌，仅保留管理员凭证，确保文件整体仍然合法。
                    Files.write(authFile, ("kaer.admins=" + SCOPE + "=" + admin + "\n")
                            .getBytes(StandardCharsets.UTF_8));
                    assertTrue(access.reload());

                    Throwable error = errors.poll(5, TimeUnit.SECONDS);
                    assertNotNull("active watch should receive UNAUTHENTICATED after revocation", error);
                    assertEquals(Status.Code.UNAUTHENTICATED, Status.fromThrowable(error).getCode());
                    await("active watch gauge to return to zero",
                            () -> registry.get("kaer.distribution.active.watches").gauge().value() <= 0.0);
                    assertEquals(1.0, registry.get("kaer.distribution.watches.revoked").counter().count(), 0.001);

                    // 旧令牌不能再发起新请求，拦截器应在进入业务方法前直接返回 UNAUTHENTICATED。
                    try {
                        ClientCalls.blockingUnaryCall(intercepted, Rpc.FETCH, CallOptions.DEFAULT,
                                Wire.Target.getDefaultInstance());
                        fail("revoked token should not be allowed to fetch snapshots");
                    } catch (StatusRuntimeException denied) {
                        assertEquals(Status.Code.UNAUTHENTICATED, denied.getStatus().getCode());
                    }
                } finally {
                    channel.shutdownNow();
                    channel.awaitTermination(5, TimeUnit.SECONDS);
                }
            }
        } finally {
            Files.deleteIfExists(authFile);
        }
    }
}
