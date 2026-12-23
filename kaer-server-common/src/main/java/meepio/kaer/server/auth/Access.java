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
    /** 管理员凭据按 token 聚合，同一 token 可授权多个工作空间；Grant 保存工作空间与可选的展示名。 */
    private final Map<String,List<Grant>> admins = new LinkedHashMap<>();
    /** 与审批单使用相同的身份摘要，凭证明文不入库。 */
    public static String actor(String auth) { return meepio.kaer.protocol.Rpc.digest(auth.getBytes(StandardCharsets.UTF_8)); }

    /** 解析部署配置，并检查管理员与客户端的 token 无交集。 */
    public Access(@Value("${kaer.admins}") String admins, @Value("${kaer.clients}") String clients,
                  @Value("${kaer.peers:}") String peers) {
        for (String grant : admins.split(",")) {
            Map<String,Grant> parsed = parse(grant, true);
            parsed.forEach((credential, entry) -> {
                List<Grant> scopes = this.admins.computeIfAbsent(credential, k -> new ArrayList<>());
                boolean exists = false;
                for (Grant existing : scopes) if (existing.scope.equals(entry.scope)) exists = true;
                if (!exists) scopes.add(entry);
            });
        }
        this.clients = scopes(parse(clients, false));
        this.peers = peers.isEmpty() ? Collections.emptyMap() : scopes(parse(peers, false));
        if (!Collections.disjoint(this.admins.keySet(),this.clients.keySet()))
            throw new IllegalArgumentException("admin and client tokens must be distinct");
    }
    /** 把解析结果收敛为 token 到工作空间映射，客户端与复制凭证不支持展示名。 */
    private static Map<String,String> scopes(Map<String,Grant> grants) {
        Map<String,String> result = new HashMap<>();
        grants.forEach((token, grant) -> result.put(token, grant.scope));
        return result;
    }
    /**
     * 解析 scope=token 列表。管理员条目允许写成 scope/operator=token，operator 是审计展示名。
     * 检查范围格式、凭证长度和本表唯一性。
     */
    private Map<String,Grant> parse(String entries, boolean allowOperator) {
        Map<String,Grant> map = new HashMap<>();
        for (String entry : entries.split(",")) {
            String[] pair = entry.trim().split("=",2);
            if (pair.length != 2)
                throw new IllegalArgumentException("expected unique scope=token entries, tokens at least 16 characters");
            String[] parts = pair[0].split("/", -1);
            if (parts.length < 3 || (parts.length > 3 && (!allowOperator || parts.length != 4))
                    || !parts[0].matches("[a-zA-Z0-9_-]+") || !parts[1].matches("[a-zA-Z0-9_-]+")
                    || !parts[2].matches("[a-zA-Z0-9_-]+")
                    || (parts.length == 4 && !parts[3].matches("[a-zA-Z0-9_.@-]{1,64}"))
                    || pair[1].length()<16 || map.containsKey(pair[1]))
                throw new IllegalArgumentException("expected unique scope=token entries, tokens at least 16 characters");
            String scope = parts.length == 3 ? pair[0] : parts[0] + "/" + parts[1] + "/" + parts[2];
            String operator = parts.length == 4 ? parts[3] : "";
            map.put(pair[1], new Grant(scope, operator));
        }
        return map;
    }
    /** 选择管理或客户端凭证表，未匹配时返回 null。 */
    public String scope(String header, boolean admin) { return admin ? adminScope(header,null) : lookup(header,clients); }
    /** 登录后返回当前管理身份的工作空间列表；授权列表只读。 */
    public List<String> adminScopes(String header) {
        List<Grant> grants = lookup(header,admins);
        if (grants == null) throw new org.springframework.web.server.ResponseStatusException(
                org.springframework.http.HttpStatus.UNAUTHORIZED);
        List<String> scopes = new ArrayList<>(grants.size());
        for (Grant grant : grants) scopes.add(grant.scope);
        return Collections.unmodifiableList(scopes);
    }

    /** 返回当前管理凭证的审计展示名；未配置展示名时退回凭证摘要，保证历史数据仍能区分操作者。 */
    public String operator(String header) {
        return operator(header, null);
    }

    /**
     * 按指定工作空间选择审计展示名。同一凭证授权多个工作空间时，只取当前工作空间对应的展示名，
     * 避免把另一个工作空间配置的展示名写入本次发布记录；匹配条目未配置展示名时仍退回凭证摘要。
     */
    public String operator(String header, String scope) {
        List<Grant> grants = lookup(header, admins);
        if (grants != null) {
            for (Grant grant : grants) {
                if (scope != null && !scope.equals(grant.scope)) continue;
                if (grant.operator != null && !grant.operator.isEmpty()) return grant.operator;
            }
        }
        return actor(header);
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

    /** 一条管理员授权条目，包含可访问的工作空间和可选的审计展示名。 */
    private static final class Grant {
        /** 工作空间标识，格式为 租户/应用/环境。 */
        final String scope;
        /** 写入发布记录的展示名，未配置时为空。 */
        final String operator;

        Grant(String scope, String operator) {
            this.scope = scope;
            this.operator = operator;
        }
    }
}
