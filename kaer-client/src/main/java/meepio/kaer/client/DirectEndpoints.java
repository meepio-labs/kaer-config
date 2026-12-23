package meepio.kaer.client;

import java.net.*;
import java.util.*;

/** 解析逗号分隔的直连地址，支持主机名和带方括号的 IPv6 地址。 */
public final class DirectEndpoints implements EndpointProvider {
    /** 构造后只读的端点列表，SDK 按建连策略选择地址。 */
    private final List<InetSocketAddress> addresses;
    private final Set<InetSocketAddress> localAddresses;
    /** 接受逗号分隔的 host:port。将主机名保留到建连时解析，拒绝路径、查询参数或缺失端口的输入。 */
    public DirectEndpoints(String value) {
        this(value, "");
    }

    /** zone@host:port 标记端点机房；与 localZone 相同的端点优先。 */
    public DirectEndpoints(String value, String localZone) {
        Set<InetSocketAddress> local = new HashSet<>();
        Map<InetSocketAddress,String> zones = new HashMap<>();
        List<InetSocketAddress> parsed = new ArrayList<>();
        for (String raw : value.split(",",-1)) {
            String entry = raw.trim();
            int delimiter = entry.indexOf('@');
            String zone = delimiter < 0 ? "" : entry.substring(0, delimiter);
            if (delimiter >= 0 && !zone.matches("[a-zA-Z0-9_.-]+"))
                throw new IllegalArgumentException("invalid endpoint zone");
            URI uri = URI.create("direct://" + entry.substring(delimiter + 1));
            if (uri.getHost()==null || uri.getPort()<1 || uri.getPort()>65535 || uri.getUserInfo()!=null
                    || !uri.getPath().isEmpty() || uri.getQuery()!=null || uri.getFragment()!=null)
                throw new IllegalArgumentException("expected comma-separated host:port endpoints");
            String host = uri.getHost().replace("[","").replace("]","");
            InetSocketAddress address = InetSocketAddress.createUnresolved(host,uri.getPort());
            String previous = zones.put(address,zone);
            if (previous != null && !previous.equals(zone))
                throw new IllegalArgumentException("conflicting zones for " + address);
            parsed.add(address);
            if (!zone.isEmpty() && zone.equals(localZone)) local.add(address);
        }
        localAddresses = Collections.unmodifiableSet(local);
        addresses=Collections.unmodifiableList(parsed);
    }
    @Override
    public boolean isLocal(InetSocketAddress endpoint) { return localAddresses.contains(endpoint); }

    /** 返回解析好的有序直连地址，可由重连循环重复读取。 */
    public List<InetSocketAddress> endpoints() { return addresses; }
}
