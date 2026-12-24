package meepio.kaer.server.auth;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.annotation.PreDestroy;
import meepio.kaer.protocol.Rpc;
import meepio.kaer.server.observability.KaerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

/**
 * 管理端、客户端分发与机房复制凭证的统一解析和鉴权入口。
 *
 * <p>凭证既可以由 Spring 属性直接注入，也可以放到独立的 Properties 文件中并定时热加载。
 * 每次加载都先完整解析并校验，再通过 volatile 引用整体替换不可变快照，保证并发请求不会读到
 * 一半新、一半旧的授权表。客户端凭证被移除或授权范围发生变化时，会通知已注册的吊销监听器，
 * 让分发节点立即中断旧连接，强制客户端使用新凭证重新建立 Watch 流。</p>
 */
@Component
public class Access {
    /** 记录凭证重载失败原因；日志只输出路径或内容摘要，不输出凭证明文。 */
    private static final Logger LOG = LoggerFactory.getLogger(Access.class);

    /** 内联配置的管理端凭证，作为文件缺少对应条目时的兜底。 */
    private final String inlineAdmins;
    /** 内联配置的客户端凭证，作为文件缺少对应条目时的兜底。 */
    private final String inlineClients;
    /** 内联配置的机房复制凭证，作为文件缺少对应条目时的兜底。 */
    private final String inlinePeers;
    /** 外部凭证文件路径；空字符串表示只使用内联配置。 */
    private final String authFile;
    /** 最近一次成功应用的不可变凭证快照，读写都通过 volatile 引用整体切换。 */
    private volatile Snapshot snapshot;
    /** 最近一次成功应用的凭证文件内容摘要，用于跳过没有变化的定时轮询。 */
    private String appliedFileDigest;
    /** 最近一次失败指纹，用于相同错误不重复刷告警日志和失败指标。 */
    private String lastFailureDigest;
    /** 串行化手动和定时重载，避免两个线程同时比较并替换快照。 */
    private final Object reloadLock = new Object();
    /** 凭证重载指标；不启动 Spring 的独立构造或单测场景允许为空。 */
    private final KaerMetrics metrics;
    /** 凭证吊销监听器，通常由分发节点注册并在停机时注销。 */
    private final List<RevocationListener> revocationListeners = new CopyOnWriteArrayList<>();
    /** 定时热加载调度器；仅在配置文件存在且 reload-ms 大于 0 时创建。 */
    private final ScheduledExecutorService reloadScheduler;
    /** 是否已进入停机流程；停止后拒绝新的手动和定时重载。 */
    private volatile boolean stopped;

    /** 使用内联凭证构造，不启用文件热加载，兼容已有测试和嵌入式调用。 */
    public Access(String admins, String clients, String peers) {
        this(admins, clients, peers, "", 0L, null);
    }

    /** 使用内联凭证和可选凭证文件构造，便于不启动 Spring 的测试直接验证热加载。 */
    public Access(String admins, String clients, String peers, String authFile, long reloadMillis) {
        this(admins, clients, peers, authFile, reloadMillis, null);
    }

    /**
     * Spring 构造入口：优先加载 kaer.auth.file，读取或校验失败时直接阻止进程启动。
     *
     * <p>三个凭证属性都提供空默认值，避免控制面、分发面拆分部署时因缺少另一角色的配置而报占位符错误；
     * 真正全部为空时仍会在下方显式失败，不会带着无人可用的配置启动。</p>
     */
    @Autowired
    public Access(@Value("${kaer.admins:}") String admins,
                  @Value("${kaer.clients:}") String clients,
                  @Value("${kaer.peers:}") String peers,
                  @Value("${kaer.auth.file:}") String authFile,
                  @Value("${kaer.auth.reload-ms:5000}") long reloadMillis,
                  KaerMetrics metrics) {
        this.inlineAdmins = normalize(admins);
        this.inlineClients = normalize(clients);
        this.inlinePeers = normalize(peers);
        this.authFile = normalize(authFile);
        this.metrics = metrics;
        if (!this.authFile.isEmpty()) {
            byte[] content;
            try {
                content = Files.readAllBytes(Paths.get(this.authFile));
            } catch (IOException | RuntimeException e) {
                if (metrics != null) metrics.authReloadFailed();
                throw new IllegalArgumentException("credential file is not readable: " + this.authFile, e);
            }
            Snapshot loaded;
            try {
                loaded = parseFile(content);
            } catch (RuntimeException e) {
                if (metrics != null) metrics.authReloadFailed();
                throw new IllegalArgumentException("credential file is invalid: " + this.authFile, e);
            }
            this.snapshot = loaded;
            this.appliedFileDigest = Rpc.digest(content);
            if (metrics != null) metrics.authReloadSucceeded();
        } else {
            // 未配置文件时直接解析内联凭证；全部为空或格式非法会在解析阶段抛出异常。
            this.snapshot = parseSnapshot(this.inlineAdmins, this.inlineClients, this.inlinePeers);
        }
        this.reloadScheduler = startReloadScheduler(this.authFile, reloadMillis);
    }

    /** 与审批单使用相同的身份摘要，凭证明文不入库。 */
    public static String actor(String auth) {
        return Rpc.digest(auth.getBytes(StandardCharsets.UTF_8));
    }

    /** 计算凭证令牌本身的 SHA-256 摘要，供连接上下文和吊销通知之间匹配，避免传递明文。 */
    public static String tokenDigest(String token) {
        return Rpc.digest(token.getBytes(StandardCharsets.UTF_8));
    }

    /** 从 Authorization 请求头提取 Bearer 令牌并计算摘要；缺失或格式不符时返回 null。 */
    public static String bearerDigest(String header) {
        if (header == null || !header.startsWith("Bearer ")) return null;
        String token = header.substring(7);
        if (token.isEmpty()) return null;
        return tokenDigest(token);
    }

    /**
     * 立即读取凭证文件并尝试应用新快照。
     *
     * @return 本次是否安装了新的有效凭证快照；文件未变化、加载失败或未配置文件时返回 false
     */
    public boolean reload() {
        if (authFile.isEmpty()) return false;
        Set<String> revoked;
        synchronized (reloadLock) {
            if (stopped) return false;
            byte[] content;
            try {
                content = Files.readAllBytes(Paths.get(authFile));
            } catch (IOException | RuntimeException e) {
                recordFailure("read:" + authFile + ":" + e.getClass().getName() + ":" + e.getMessage());
                return false;
            }
            String digest = Rpc.digest(content);
            if (digest.equals(appliedFileDigest)) {
                // 文件恢复到上次成功应用的内容时只恢复健康状态，不再重复替换快照和计入成功轮次。
                if (lastFailureDigest != null) {
                    lastFailureDigest = null;
                    recordSuccess();
                }
                return false;
            }
            Snapshot next;
            try {
                next = parseFile(content);
            } catch (RuntimeException e) {
                recordFailure("content:" + digest + ":" + e.getMessage());
                return false;
            }
            Snapshot previous = snapshot;
            revoked = revokedClientDigests(previous.clients, next.clients);
            // 所有字段都已在局部变量中完成解析和校验，这里一次性替换 volatile 引用。
            snapshot = next;
            appliedFileDigest = digest;
            lastFailureDigest = null;
            recordSuccess();
        }
        // 吊销回调可能触发行锁、网络写入或监听器逻辑，必须放到重载锁之外执行。
        notifyRevoked(revoked);
        return true;
    }

    /** 注册凭证吊销监听器；监听器实现必须轻量、线程安全且不能阻塞重载线程。 */
    public void addRevocationListener(RevocationListener listener) {
        if (listener != null) revocationListeners.add(listener);
    }

    /** 注销凭证吊销监听器；重复注销安全。 */
    public void removeRevocationListener(RevocationListener listener) {
        if (listener != null) revocationListeners.remove(listener);
    }

    /** 停机时关闭定时热加载线程，已完成的快照保持可读。 */
    @PreDestroy
    public void stop() {
        stopped = true;
        ScheduledExecutorService scheduler = reloadScheduler;
        if (scheduler != null) scheduler.shutdownNow();
    }

    /** 选择管理或客户端凭证表，未匹配时返回 null。 */
    public String scope(String header, boolean admin) {
        Snapshot current = snapshot;
        if (!admin) return lookup(header, current.clients);
        return adminScope(current, header, null);
    }

    /** 登录后返回当前管理身份的工作空间列表；授权列表只读。 */
    public List<String> adminScopes(String header) {
        return adminScopes(snapshot, header);
    }

    /** 在已读取的固定快照上解析管理身份，保证同一次鉴权不会跨两个版本。 */
    private static List<String> adminScopes(Snapshot current, String header) {
        List<Grant> grants = lookup(header, current.admins);
        if (grants == null) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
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
        Snapshot current = snapshot;
        List<Grant> grants = lookup(header, current.admins);
        if (grants != null) {
            for (Grant grant : grants) {
                if (scope != null && !scope.equals(grant.scope)) continue;
                if (grant.operator != null && !grant.operator.isEmpty()) return grant.operator;
            }
        }
        return actor(header);
    }

    /** 原单环境 HTTP 调用兼容省略 scope，多环境写读均须明确选择。 */
    public String adminScope(String header, String requested) {
        return adminScope(snapshot, header, requested);
    }

    /** 在固定快照上完成工作空间选择，避免鉴权和审计读到不同凭证版本。 */
    private static String adminScope(Snapshot current, String header, String requested) {
        List<String> grants = adminScopes(current, header);
        if (requested == null && grants.size() == 1) return grants.get(0);
        if (requested == null) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "select a workspace");
        if (!grants.contains(requested)) throw new ResponseStatusException(HttpStatus.FORBIDDEN, "workspace access denied");
        return requested;
    }

    /** 仅在机房复制凭证表中查找授权范围。 */
    public String peer(String header) {
        return lookup(header, snapshot.peers);
    }

    /** 提取 Bearer 凭证，按字节比较后返回对应 scope。 */
    private static <T> T lookup(String header, Map<String, T> entries) {
        if (header == null || !header.startsWith("Bearer ")) return null;
        byte[] token = header.substring(7).getBytes(StandardCharsets.UTF_8);
        for (Map.Entry<String, T> entry : entries.entrySet()) {
            if (MessageDigest.isEqual(token, entry.getKey().getBytes(StandardCharsets.UTF_8))) return entry.getValue();
        }
        return null;
    }

    /** 创建定时热加载调度器；单线程守护线程避免与业务线程争抢或阻止 JVM 退出。 */
    private ScheduledExecutorService startReloadScheduler(String path, long reloadMillis) {
        if (path.isEmpty() || reloadMillis <= 0) return null;
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "kaer-auth-reload");
            thread.setDaemon(true);
            return thread;
        });
        // 最小 100 毫秒，防止误配成 1 毫秒导致持续读盘和刷日志。
        long interval = Math.max(100L, reloadMillis);
        scheduler.scheduleWithFixedDelay(this::runScheduledReload, interval, interval, TimeUnit.MILLISECONDS);
        return scheduler;
    }

    /** 执行一轮定时重载；捕获运行时异常，避免一次意外异常终止整个定时任务。 */
    private void runScheduledReload() {
        try {
            reload();
        } catch (RuntimeException e) {
            LOG.warn("scheduled credential reload failed unexpectedly", e);
        }
    }

    /** 记录一次失败；相同指纹只计数和告警一次，直到文件内容或错误类型发生变化。 */
    private void recordFailure(String fingerprint) {
        if (fingerprint.equals(lastFailureDigest)) return;
        lastFailureDigest = fingerprint;
        if (metrics != null) metrics.authReloadFailed();
        LOG.warn("credential reload failed, keeping previous snapshot: {}", fingerprint);
    }

    /** 记录一次成功重载，更新成功计数和最近成功时间。 */
    private void recordSuccess() {
        if (metrics != null) metrics.authReloadSucceeded();
    }

    /** 比较前后客户端凭证表，找出被移除或授权范围发生变化的令牌摘要。 */
    private static Set<String> revokedClientDigests(Map<String, String> previous, Map<String, String> current) {
        Set<String> revoked = new LinkedHashSet<>();
        for (Map.Entry<String, String> entry : previous.entrySet()) {
            String nextScope = current.get(entry.getKey());
            if (nextScope == null || !nextScope.equals(entry.getValue())) {
                revoked.add(tokenDigest(entry.getKey()));
            }
        }
        return revoked;
    }

    /** 逐个通知吊销监听器；单个监听器失败不影响其余监听器的通知结果。 */
    private void notifyRevoked(Set<String> revoked) {
        if (revoked == null || revoked.isEmpty()) return;
        Set<String> readOnly = Collections.unmodifiableSet(new LinkedHashSet<>(revoked));
        for (RevocationListener listener : revocationListeners) {
            try {
                listener.onCredentialsRevoked(readOnly);
            } catch (RuntimeException e) {
                LOG.warn("credential revocation listener failed", e);
            }
        }
    }

    /** 解析凭证文件内容为完整快照；任何格式错误都在这里抛出，不会污染当前快照。 */
    private Snapshot parseFile(byte[] content) {
        String text = new String(content, StandardCharsets.UTF_8);
        // 兼容 Windows 编辑器写入的 UTF-8 BOM，避免第一个属性名带上不可见字符。
        if (!text.isEmpty() && text.charAt(0) == '\uFEFF') text = text.substring(1);
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(text));
        } catch (IOException e) {
            throw new IllegalArgumentException("credential file could not be parsed", e);
        }
        String admins = resolve(properties, "kaer.admins", "admins", inlineAdmins);
        String clients = resolve(properties, "kaer.clients", "clients", inlineClients);
        String peers = resolve(properties, "kaer.peers", "peers", inlinePeers);
        return parseSnapshot(admins, clients, peers);
    }

    /** 按“完整键优先、短键次之、内联配置兜底”的优先级读取单个凭证属性。 */
    private static String resolve(Properties properties, String qualifiedKey, String shortKey, String fallback) {
        String value = properties.getProperty(qualifiedKey);
        if (!isBlank(value)) return value.trim();
        value = properties.getProperty(shortKey);
        if (!isBlank(value)) return value.trim();
        return fallback;
    }

    /** 解析管理、客户端和复制三类凭证，并校验全局约束。 */
    private static Snapshot parseSnapshot(String admins, String clients, String peers) {
        Map<String, List<Grant>> adminGrants = parseAdmins(admins);
        Map<String, String> clientScopes = parseScoped(clients, "client");
        Map<String, String> peerScopes = parseScoped(peers, "peer");
        if (adminGrants.isEmpty() && clientScopes.isEmpty() && peerScopes.isEmpty()) {
            throw new IllegalArgumentException("at least one admin, client or peer credential must be configured");
        }
        if (!Collections.disjoint(adminGrants.keySet(), clientScopes.keySet())) {
            throw new IllegalArgumentException("admin and client tokens must be distinct");
        }
        return new Snapshot(adminGrants, clientScopes, peerScopes);
    }

    /** 解析管理员凭据；同一 token 可出现在多个条目中，从而授权多个工作空间。 */
    private static Map<String, List<Grant>> parseAdmins(String entries) {
        Map<String, List<Grant>> result = new LinkedHashMap<>();
        if (isBlank(entries)) return Collections.emptyMap();
        for (String entry : entries.split(",")) {
            Map<String, Grant> parsed = parse(entry, true, "admin");
            parsed.forEach((token, grant) -> {
                List<Grant> grants = result.computeIfAbsent(token, key -> new ArrayList<>());
                for (Grant existing : grants) {
                    if (existing.scope.equals(grant.scope)) return;
                }
                grants.add(grant);
            });
        }
        Map<String, List<Grant>> frozen = new LinkedHashMap<>();
        result.forEach((token, grants) -> frozen.put(token, Collections.unmodifiableList(new ArrayList<>(grants))));
        return Collections.unmodifiableMap(frozen);
    }

    /** 解析客户端或机房复制凭据，收敛为 token 到工作空间的只读映射。 */
    private static Map<String, String> parseScoped(String entries, String kind) {
        if (isBlank(entries)) return Collections.emptyMap();
        Map<String, Grant> grants = parse(entries, false, kind);
        Map<String, String> result = new LinkedHashMap<>();
        grants.forEach((token, grant) -> result.put(token, grant.scope));
        return Collections.unmodifiableMap(result);
    }

    /**
     * 解析 scope=token 列表。管理员条目允许写成 scope/operator=token，operator 是审计展示名。
     * 检查范围格式、凭证长度和本表唯一性；错误信息不包含凭证明文。
     */
    private static Map<String, Grant> parse(String entries, boolean allowOperator, String kind) {
        Map<String, Grant> map = new HashMap<>();
        for (String entry : entries.split(",")) {
            String[] pair = entry.trim().split("=", 2);
            if (pair.length != 2) throw invalidCredential(kind);
            String[] parts = pair[0].split("/", -1);
            if (parts.length < 3 || (parts.length > 3 && (!allowOperator || parts.length != 4))
                    || !parts[0].matches("[a-zA-Z0-9_-]+") || !parts[1].matches("[a-zA-Z0-9_-]+")
                    || !parts[2].matches("[a-zA-Z0-9_-]+")
                    || (parts.length == 4 && !parts[3].matches("[a-zA-Z0-9_.@-]{1,64}"))
                    || pair[1].length() < 16 || map.containsKey(pair[1])) {
                throw invalidCredential(kind);
            }
            String scope = parts.length == 3 ? pair[0] : parts[0] + "/" + parts[1] + "/" + parts[2];
            String operator = parts.length == 4 ? parts[3] : "";
            map.put(pair[1], new Grant(scope, operator));
        }
        return map;
    }

    /** 生成不暴露凭证内容的格式错误提示。 */
    private static IllegalArgumentException invalidCredential(String kind) {
        return new IllegalArgumentException("invalid " + kind
                + " credential entry: expected unique scope=token entries, tokens at least 16 characters");
    }

    /** 去除属性值首尾空白；null 视为空串。 */
    private static String normalize(String value) {
        return value == null ? "" : value.trim();
    }

    /** 判断属性值是否为空白。 */
    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    /** 客户端凭证被移除或授权范围变化时的回调；实现必须轻量且线程安全。 */
    public interface RevocationListener {
        /**
         * 通知一批已吊销的凭证摘要。
         *
         * @param credentialDigests 被吊销令牌的 SHA-256 摘要集合，只读，不包含凭证明文
         */
        void onCredentialsRevoked(Set<String> credentialDigests);
    }

    /** 全部授权表的不可变快照；一次鉴权只读取一个快照引用。 */
    private static final class Snapshot {
        /** 管理员 token 到授权条目的映射，只读。 */
        final Map<String, List<Grant>> admins;
        /** 客户端 token 到工作空间的映射，只读。 */
        final Map<String, String> clients;
        /** 机房复制 token 到工作空间的映射，只读。 */
        final Map<String, String> peers;

        Snapshot(Map<String, List<Grant>> admins, Map<String, String> clients, Map<String, String> peers) {
            this.admins = admins;
            this.clients = clients;
            this.peers = peers;
        }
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
