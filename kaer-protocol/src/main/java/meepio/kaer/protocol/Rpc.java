package meepio.kaer.protocol;

import com.google.protobuf.Message;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.protobuf.ProtoUtils;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** 客户端与服务端共享的 gRPC 方法描述及快照摘要算法，消息布局由 kaer.proto 定义。 */
public final class Rpc {
    /** 与协议定义一致的完整服务名，用于生成 RPC 路径。 */
    public static final String SERVICE = "kaer.v1.Distribution";
    /** Watch 与快照拉取均通过此元数据键传递 Bearer 凭证。 */
    public static final Metadata.Key<String> TOKEN =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    /** 持久双向流，上行发送订阅状态，下行发送实例应获取的版本目标。 */
    public static final MethodDescriptor<Wire.ClientReport, Wire.Target> WATCH =
            method("Watch", MethodDescriptor.MethodType.BIDI_STREAMING,
                    Wire.ClientReport.getDefaultInstance(), Wire.Target.getDefaultInstance());
    /** 单次请求按目标取得全量快照，使用与通知相同的消息身份。 */
    public static final MethodDescriptor<Wire.Target, Wire.Snapshot> FETCH =
            method("GetSnapshot", MethodDescriptor.MethodType.UNARY,
                    Wire.Target.getDefaultInstance(), Wire.Snapshot.getDefaultInstance());

    /** 将 protobuf 默认实例包装为 gRPC 序列化器，保持收发两端的方法名和流类型一致。 */
    private static <Q extends Message, R extends Message> MethodDescriptor<Q,R> method(
            String name, MethodDescriptor.MethodType type, Q request, R response) {
        return MethodDescriptor.<Q,R>newBuilder().setType(type)
                .setFullMethodName(SERVICE + "/" + name)
                .setRequestMarshaller(ProtoUtils.marshaller(request))
                .setResponseMarshaller(ProtoUtils.marshaller(response)).build();
    }

    /** 对传入的原始字节计算 SHA-256，返回固定 64 位小写十六进制字符串。 */
    public static String digest(byte[] bytes) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            StringBuilder result = new StringBuilder(64);
            for (byte b : hash) result.append(String.format("%02x", b));
            return result.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private Rpc() {}
}
