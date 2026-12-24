package meepio.kaer.server.instance;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.util.regex.Pattern;

/**
 * 当前节点的稳定标识。
 *
 * <p>显式配置 {@code kaer.node.id} 时校验字符和长度，非法值直接阻止启动；未配置时退化为主机名，
 * 仅用于 Watch 会话目录、日志与排障，不参与配置一致性判定。</p>
 */
@Component
public class NodeIdentity {
    /** 节点标识最大长度，与 watch_session.node_id 等展示列保持一致。 */
    public static final int MAX_LENGTH = 128;
    /** 允许字母、数字、下划线、点、冒号、@ 和短横线，兼容主机名与部署平台生成的节点名。 */
    private static final Pattern VALID = Pattern.compile("[a-zA-Z0-9_.:@-]{1,128}");

    /** 规范化后的节点标识。 */
    private final String nodeId;

    public NodeIdentity(@Value("${kaer.node.id:}") String configured) {
        String value = configured == null ? "" : configured.trim();
        if (value.isEmpty()) {
            value = fallbackHostName();
        } else if (!VALID.matcher(value).matches()) {
            throw new IllegalArgumentException("kaer.node.id must be 1-" + MAX_LENGTH
                    + " characters of letters, digits, '.', '_', ':', '@' or '-'");
        }
        this.nodeId = value;
    }

    /** 返回当前进程使用的节点标识。 */
    public String nodeId() {
        return nodeId;
    }

    /** 缺省使用主机名；非法字符替换为短横线并截断，保证目录列长度可控。 */
    private static String fallbackHostName() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown";
        }
        String normalized = host == null ? "" : host.trim().replaceAll("[^a-zA-Z0-9_.:@-]", "-");
        if (normalized.isEmpty()) normalized = "unknown";
        return normalized.length() > MAX_LENGTH ? normalized.substring(0, MAX_LENGTH) : normalized;
    }
}
