package meepio.kaer.server.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 分别从管理、分发和复制凭证中解析授权范围。 */
@Component
public class Access {
    /** 三个索引都以 token 为键、scope 为值，按调用入口选用。 */
    private final Map<String,String> clients, peers;
    private final Map<String,List<String>> admins = new LinkedHashMap<>();
    /** 与审批单使用相同的身份摘要，凭证明文不入库。 */
    public static String actor(String auth) { return meepio.kaer.protocol.Rpc.digest(auth.getBytes(StandardCharsets.UTF_8)); }

    /** 解析部署配置，并检查管理员与客户端的 token 无交集。 */
    public Access(@Value("${kaer.admins}") String admins, @Value("${kaer.clients}") String clients,
                  @Value("${kaer.peers:}") String peers) {
        for (String grant : admins.split(",")) {
            parse(grant).forEach((credential, scope) -> {
                List<String> scopes = this.admins.computeIfAbsent(credential, k -> new ArrayList<>());
                if (!scopes.contains(scope)) scopes.add(scope);
            });
        }
        this.clients = parse(clients);
        this.peers = peers.isEmpty() ? Collections.emptyMap() : parse(peers);
        if (!Collections.disjoint(this.admins.keySet(),this.clients.keySet()))
            throw new IllegalArgumentException("admin and client tokens must be distinct");
    }
    /** 解析 scope=token 列表，检查范围格式、凭证长度和本表唯一性。 */
    private Map<String,String> parse(String entries) {
        Map<String,String> map = new HashMap<>();
        for (String entry : entries.split(",")) {
            String[] pair = entry.trim().split("=",2);
            if (pair.length != 2 || !pair[0].matches("[a-zA-Z0-9_-]+/[a-zA-Z0-9_-]+/[a-zA-Z0-9_-]+")
                    || pair[1].length()<16 || map.put(pair[1],pair[0])!=null)
                throw new IllegalArgumentException("expected unique scope=token entries, tokens at least 16 characters");
        }
        return map;
    }
    /** 选择管理或客户端凭证表，未匹配时返回 null。 */
    public String scope(String header, boolean admin) { return admin ? adminScope(header,null) : lookup(header,clients); }
    /** 登录后返回当前管理身份的工作空间列表；授权列表只读。 */
    public List<String> adminScopes(String header) {
        List<String> grants = lookup(header,admins);
        if (grants == null) throw new org.springframework.web.server.ResponseStatusException(
                org.springframework.http.HttpStatus.UNAUTHORIZED);
        return Collections.unmodifiableList(grants);
    }

    /** 原单环境 HTTP 调用兼容省略 scope，多环境写读均须明确选择。 */
    public String adminScope(String header,String requested) {
        List<String> grants = adminScopes(header);
        if (requested == null && grants.size() == 1) return grants.get(0);
        if (requested == null) throw new org.springframework.web.server.ResponseStatusException(
                org.springframework.http.HttpStatus.BAD_REQUEST,"select a workspace");
        if (!grants.contains(requested)) throw new org.springframework.web.server.ResponseStatusException(
                org.springframework.http.HttpStatus.FORBIDDEN,"workspace access denied");
        return requested;
    }

    /** 仅在机房复制凭证表中查找授权范围。 */
    public String peer(String header) { return lookup(header,peers); }
    /** 提取 Bearer 凭证，按字节比较后返回对应 scope。 */
    private <T> T lookup(String header,Map<String,T> entries) {
        if (header == null || !header.startsWith("Bearer ")) return null;
        byte[] token = header.substring(7).getBytes(StandardCharsets.UTF_8);
        for (Map.Entry<String,T> e : entries.entrySet())
            if (MessageDigest.isEqual(token,e.getKey().getBytes(StandardCharsets.UTF_8))) return e.getValue();
        return null;
    }
}
