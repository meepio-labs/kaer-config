package meepio.kaer.server.distribution;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.Codec;
import io.grpc.DecompressorRegistry;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.micrometer.core.instrument.MeterRegistry;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.release.SnapshotService;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 验证 GetSnapshot 的 gzip 压缩协商与指标计数。
 *
 * <p>测试同时覆盖两类客户端：声明支持 gzip 的新客户端应收到 gzip 编码响应，
 * 未声明支持 gzip 的旧客户端必须自动回退到 identity，保证协议向后兼容。</p>
 */
public class DistributionCompressionTest {
    /** 测试使用的租户、应用和环境隔离范围。 */
    private static final String SCOPE = "a/compression/prod";

    /** 构造携带凭证和实例名的请求元数据。 */
    private static Metadata metadata(String token, String instance) {
        Metadata headers = new Metadata();
        headers.put(Rpc.TOKEN, "Bearer " + token);
        headers.put(Metadata.Key.of("kaer-instance", Metadata.ASCII_STRING_MARSHALLER), instance);
        return headers;
    }

    /** 捕获响应头中的 grpc-encoding，用于断言服务端实际协商的压缩编码。 */
    private static ClientInterceptor captureEncoding(AtomicReference<String> encoding) {
        Metadata.Key<String> key = Metadata.Key.of("grpc-encoding", Metadata.ASCII_STRING_MARSHALLER);
        return new ClientInterceptor() {
            @Override
            public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method,
                    CallOptions callOptions, Channel next) {
                ClientCall<Q, R> call = next.newCall(method, callOptions);
                return new ForwardingClientCall.SimpleForwardingClientCall<Q, R>(call) {
                    @Override
                    public void start(Listener<R> responseListener, Metadata headers) {
                        super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<R>(responseListener) {
                            @Override
                            public void onHeaders(Metadata responseHeaders) {
                                encoding.set(responseHeaders.get(key));
                                super.onHeaders(responseHeaders);
                            }
                        }, headers);
                    }
                };
            }
        };
    }

    @Test
    public void compressesLargeSnapshotAndFallsBackForLegacyClient() throws Exception {
        String token = UUID.randomUUID().toString();
        String admin = UUID.randomUUID().toString();
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + token,
                "--kaer.admins=" + SCOPE + "=" + admin,
                "--kaer.distribution.compression.enabled=true",
                "--kaer.distribution.compression.min-bytes=32",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            StringBuilder content = new StringBuilder();
            for (int i = 0; i < 64; i++) content.append("key").append(i).append("=value-").append(i).append('\n');
            ReleaseCommand command = new ReleaseCommand();
            command.requestId = UUID.randomUUID().toString();
            command.expectedRevision = 0;
            command.reason = "compression";
            command.action = "publish";
            command.content = content.toString();
            ctx.getBean(ReleaseService.class).change(SCOPE, "large", command);
            SnapshotService snapshots = ctx.getBean(SnapshotService.class);
            String address = "127.0.0.1:" + ctx.getBean(Distribution.class).listeningPort();

            Wire.Target modernTarget = snapshots.target(SCOPE, "large", "compression-modern", "");
            AtomicReference<String> modernEncoding = new AtomicReference<>();
            ManagedChannel modernChannel = Grpc.newChannelBuilder(address, InsecureChannelCredentials.create()).build();
            try {
                Channel intercepted = ClientInterceptors.intercept(modernChannel,
                        MetadataUtils.newAttachHeadersInterceptor(metadata(token, "compression-modern")),
                        captureEncoding(modernEncoding));
                Wire.Snapshot snapshot = ClientCalls.blockingUnaryCall(intercepted, Rpc.FETCH, CallOptions.DEFAULT,
                        modernTarget);
                assertEquals(content.toString(), snapshot.getContent().toStringUtf8());
                assertEquals("gzip", modernEncoding.get());
            } finally {
                modernChannel.shutdownNow();
                modernChannel.awaitTermination(5, TimeUnit.SECONDS);
            }

            Wire.Target legacyTarget = snapshots.target(SCOPE, "large", "compression-legacy", "");
            AtomicReference<String> legacyEncoding = new AtomicReference<>();
            ManagedChannelBuilder<?> legacyBuilder = Grpc.newChannelBuilder(address, InsecureChannelCredentials.create());
            // 只声明 identity，模拟不支持 gzip 解码的旧客户端。
            legacyBuilder.decompressorRegistry(DecompressorRegistry.emptyInstance()
                    .with(Codec.Identity.NONE, true));
            ManagedChannel legacyChannel = legacyBuilder.build();
            try {
                Channel intercepted = ClientInterceptors.intercept(legacyChannel,
                        MetadataUtils.newAttachHeadersInterceptor(metadata(token, "compression-legacy")),
                        captureEncoding(legacyEncoding));
                Wire.Snapshot snapshot = ClientCalls.blockingUnaryCall(intercepted, Rpc.FETCH, CallOptions.DEFAULT,
                        legacyTarget);
                assertEquals(content.toString(), snapshot.getContent().toStringUtf8());
                assertEquals("identity", legacyEncoding.get());
            } finally {
                legacyChannel.shutdownNow();
                legacyChannel.awaitTermination(5, TimeUnit.SECONDS);
            }

            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            assertEquals(1.0, registry.get("kaer.distribution.snapshot.compression.used").counter().count(), 0.001);
            assertEquals(1.0, registry.get("kaer.distribution.snapshot.compression.bypassed").counter().count(), 0.001);
            assertTrue(snapshots.content(SCOPE, "large", modernTarget.getVersion()).length > 32);
        }
    }
}
