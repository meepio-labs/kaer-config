package meepio.kaer.server.auth;

import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import meepio.kaer.server.observability.KaerMetrics;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

/**
 * 验证凭证文件热加载、原子快照替换、在线会话吊销摘要和重载失败语义。
 *
 * <p>测试只使用临时目录中的虚构凭证，重点确认以下约束：
 * 文件值可以覆盖内联值，缺少或空白条目回退内联值；新文件解析失败时保留旧快照；
 * 相同失败内容不会重复增加告警指标；客户端凭证被移除或授权范围变化时只产生摘要通知，不泄露明文。</p>
 */
public class AccessReloadTest {
    /** 每个用例独立的临时凭证文件目录，用例结束后自动清理。 */
    @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

    /** 文件中的完整键优先于短键，空白值回退短键和内联配置。 */
    @Test public void fileValuesOverrideInlineAndSupportShortKeys() throws Exception {
        String inlineAdmin = "admin-token-inline-0001";
        String inlineClient = "client-token-inline-0001";
        String fileClient = "client-token-file-000001";
        String shortClient = "client-token-short-00001";
        String scope = "a/orders/prod";
        Path file = writeFile("kaer.admins=" + scope + "/ops=" + inlineAdmin + "\n"
                + "kaer.clients=" + scope + "=" + fileClient + "\n"
                + "clients=" + scope + "=" + shortClient + "\n");

        Access access = new Access("", scope + "=" + inlineClient, "", file.toString(), 0L);
        try {
            // 完整键 kaer.clients 优先于短键 clients，内联客户端令牌不应生效。
            assertEquals(scope, access.scope("Bearer " + fileClient, false));
            assertNull(access.scope("Bearer " + shortClient, false));
            assertNull(access.scope("Bearer " + inlineClient, false));

            // 删除完整键后应使用短键 clients。
            overwrite(file, "admins=" + scope + "/ops=" + inlineAdmin + "\n"
                    + "clients=" + scope + "=" + shortClient + "\n");
            assertTrue(access.reload());
            assertEquals(scope, access.scope("Bearer " + shortClient, false));
            assertNull(access.scope("Bearer " + fileClient, false));

            // 短键显式留空时回退到内联客户端配置，而不是把客户端凭证清空。
            overwrite(file, "clients=   \n");
            assertTrue(access.reload());
            assertEquals(scope, access.scope("Bearer " + inlineClient, false));
            assertNull(access.scope("Bearer " + shortClient, false));
        } finally {
            access.stop();
        }
    }

    /** 重载期间并发读取只能看到完整的旧快照或完整的新快照，不能读到部分拼装的授权表。 */
    @Test public void concurrentReadsObserveWholeSnapshots() throws Exception {
        String admin = "admin-token-concurrent-01";
        String client = "client-token-concurrent-1";
        String dev = "a/snap/dev";
        String test = "a/snap/test";
        // 快照 A 的管理员同时拥有 dev 和 test，快照 B 只拥有 dev；客户端 scope 也随快照同步切换。
        Path snapshotA = writeFile("kaer.admins=" + dev + "=" + admin + "," + test + "=" + admin + "\n"
                + "kaer.clients=" + dev + "=" + client + "\n");
        Path snapshotB = writeFile("kaer.admins=" + dev + "=" + admin + "\n"
                + "kaer.clients=" + test + "=" + client + "\n");
        Path active = temporaryFolder.newFile("active.properties").toPath();
        overwrite(active, new String(Files.readAllBytes(snapshotA), StandardCharsets.UTF_8));

        Access access = new Access("", "", "", active.toString(), 0L);
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(4);
        List<Thread> readers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Thread reader = new Thread(() -> {
                started.countDown();
                try {
                    while (running.get()) {
                        List<String> scopes = access.adminScopes("Bearer " + admin);
                        if (!scopes.equals(Arrays.asList(dev, test)) && !scopes.equals(Collections.singletonList(dev))) {
                            throw new AssertionError("unexpected admin scopes: " + scopes);
                        }
                        String clientScope = access.scope("Bearer " + client, false);
                        if (!dev.equals(clientScope) && !test.equals(clientScope)) {
                            throw new AssertionError("unexpected client scope: " + clientScope);
                        }
                    }
                } catch (Throwable error) {
                    failure.compareAndSet(null, error);
                }
            }, "access-reader-" + i);
            readers.add(reader);
            reader.start();
        }
        try {
            assertTrue(started.await(2, TimeUnit.SECONDS));
            String aText = new String(Files.readAllBytes(snapshotA), StandardCharsets.UTF_8);
            String bText = new String(Files.readAllBytes(snapshotB), StandardCharsets.UTF_8);
            for (int i = 0; i < 40; i++) {
                overwrite(active, i % 2 == 0 ? bText : aText);
                assertTrue(access.reload());
            }
        } finally {
            running.set(false);
            for (Thread reader : readers) reader.join(2000);
            access.stop();
        }
        if (failure.get() != null) throw new AssertionError("concurrent read observed an invalid snapshot", failure.get());
    }

    /** 客户端令牌被移除或授权范围变化时产生摘要通知；新增令牌和管理端变更不触发吊销。 */
    @Test public void reloadNotifiesRevokedClientDigits() throws Exception {
        String admin = "admin-token-revoke-00001";
        String tokenRemoved = "client-token-removed-001";
        String tokenScoped = "client-token-scoped-0001";
        String tokenAdded = "client-token-added-00001";
        String dev = "a/orders/dev";
        String prod = "a/orders/prod";
        String test = "a/orders/test";
        Path file = writeFile("kaer.admins=" + dev + "=" + admin + "\n"
                + "kaer.clients=" + dev + "=" + tokenRemoved + "," + prod + "=" + tokenScoped + "\n");
        Access access = new Access("", "", "", file.toString(), 0L);
        List<Set<String>> notifications = new CopyOnWriteArrayList<>();
        access.addRevocationListener(notifications::add);
        try {
            // 移除 tokenRemoved，并把 tokenScoped 从 prod 改到 test；两者都应被吊销。
            overwrite(file, "kaer.admins=" + dev + "=" + admin + "\n"
                    + "kaer.clients=" + test + "=" + tokenScoped + "\n");
            assertTrue(access.reload());
            assertEquals(1, notifications.size());
            Set<String> expected = new LinkedHashSet<>(Arrays.asList(
                    Access.tokenDigest(tokenRemoved), Access.tokenDigest(tokenScoped)));
            assertEquals(expected, notifications.get(0));
            // 通知里只允许存在摘要，不能出现凭证明文。
            for (String digest : notifications.get(0)) {
                assertFalse(digest.contains(tokenRemoved));
                assertFalse(digest.contains(tokenScoped));
            }

            // 新增令牌不吊销现有客户端连接，也不应产生新的吊销通知。
            overwrite(file, "kaer.admins=" + dev + "=" + admin + "\n"
                    + "kaer.clients=" + test + "=" + tokenScoped + "," + prod + "=" + tokenAdded + "\n");
            assertTrue(access.reload());
            assertEquals(1, notifications.size());

            // 管理端与复制凭据变化不影响客户端 Watch，不触发吊销。
            overwrite(file, "kaer.admins=" + test + "=" + "admin-token-revoke-00002" + "\n"
                    + "kaer.peers=" + prod + "=" + "peer-token-revoke-000001" + "\n"
                    + "kaer.clients=" + test + "=" + tokenScoped + "," + prod + "=" + tokenAdded + "\n");
            assertTrue(access.reload());
            assertEquals(1, notifications.size());
        } finally {
            access.stop();
        }
    }

    /** 非法重载保留旧快照，相同失败内容只计一次指标，成功后恢复失败去重状态。 */
    @Test public void invalidReloadKeepsSnapshotAndDeduplicatesFailures() throws Exception {
        String admin = "admin-token-metrics-0001";
        String oldClient = "client-token-old-0000001";
        String newClient = "client-token-new-0000001";
        String scope = "a/orders/prod";
        Path file = writeFile("kaer.admins=" + scope + "=" + admin + "\n"
                + "kaer.clients=" + scope + "=" + oldClient + "\n");
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        KaerMetrics metrics = new KaerMetrics(registry);
        Access access = new Access("", "", "", file.toString(), 0L, metrics);
        try {
            assertEquals(1.0, registry.get("kaer.auth.reloads.succeeded").counter().count(), 0.0);

            // 第一次非法内容：解析失败，旧快照继续可用，指标累计一次。
            overwrite(file, "kaer.clients=invalid-without-equals\n");
            assertFalse(access.reload());
            assertEquals(scope, access.scope("Bearer " + oldClient, false));
            assertEquals(1.0, registry.get("kaer.auth.reloads.failed").counter().count(), 0.0);

            // 相同非法内容再次重载：不重复刷失败次数和最近失败时间。
            long firstFailureTimestamp = (long) registry.get("kaer.auth.reload.last.failure.timestamp.seconds").gauge().value();
            Thread.sleep(20L);
            assertFalse(access.reload());
            assertEquals(1.0, registry.get("kaer.auth.reloads.failed").counter().count(), 0.0);
            assertEquals(firstFailureTimestamp,
                    (long) registry.get("kaer.auth.reload.last.failure.timestamp.seconds").gauge().value());

            // 不同的非法内容构成新的失败指纹，应再次计数。
            overwrite(file, "kaer.clients=invalid-again\n");
            assertFalse(access.reload());
            assertEquals(2.0, registry.get("kaer.auth.reloads.failed").counter().count(), 0.0);

            // 恢复为合法内容后快照切换成功，旧令牌失效、新令牌生效。
            overwrite(file, "kaer.admins=" + scope + "=" + admin + "\n"
                    + "kaer.clients=" + scope + "=" + newClient + "\n");
            assertTrue(access.reload());
            assertNull(access.scope("Bearer " + oldClient, false));
            assertEquals(scope, access.scope("Bearer " + newClient, false));
            assertEquals(2.0, registry.get("kaer.auth.reloads.succeeded").counter().count(), 0.0);
            assertTrue((long) registry.get("kaer.auth.reload.last.success.timestamp.seconds").gauge().value() > 0L);

            // 成功恢复后再出现非法内容，应重新计为一次失败，而不是被历史指纹吞掉。
            overwrite(file, "kaer.clients=invalid-without-equals\n");
            assertFalse(access.reload());
            assertEquals(3.0, registry.get("kaer.auth.reloads.failed").counter().count(), 0.0);
        } finally {
            access.stop();
        }
    }

    /** 三类凭证全部为空时启动阶段直接失败；配置文件不可读同样快速失败。 */
    @Test public void emptyCredentialsAndMissingFileFailFast() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new Access("", "", ""));
        Path missing = temporaryFolder.getRoot().toPath().resolve("missing.properties");
        assertThrows(IllegalArgumentException.class,
                () -> new Access("", "", "", missing.toString(), 0L));
    }

    /** 开启定时重载后，文件变化会在轮询间隔内自动生效，停止后拒绝再次手动重载。 */
    @Test public void schedulerReloadsFileAndStopDisablesReload() throws Exception {
        String admin = "admin-token-scheduler-01";
        String oldClient = "client-token-scheduled-old";
        String newClient = "client-token-scheduled-new";
        String scope = "a/orders/prod";
        Path file = writeFile("kaer.admins=" + scope + "=" + admin + "\n"
                + "kaer.clients=" + scope + "=" + oldClient + "\n");
        Access access = new Access("", "", "", file.toString(), 100L);
        try {
            overwrite(file, "kaer.admins=" + scope + "=" + admin + "\n"
                    + "kaer.clients=" + scope + "=" + newClient + "\n");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (access.scope("Bearer " + newClient, false) == null && System.nanoTime() < deadline) {
                Thread.sleep(30L);
            }
            assertEquals(scope, access.scope("Bearer " + newClient, false));
            assertNull(access.scope("Bearer " + oldClient, false));
        } finally {
            access.stop();
        }
        // 停机后手动 reload 不应再替换快照。
        overwrite(file, "kaer.admins=" + scope + "=" + admin + "\n"
                + "kaer.clients=" + scope + "=" + oldClient + "\n");
        assertFalse(access.reload());
        assertEquals(scope, access.scope("Bearer " + newClient, false));
    }

    /** 创建临时属性文件并写入初始内容，返回路径供后续覆盖写入和重载。 */
    private Path writeFile(String content) throws Exception {
        Path file = temporaryFolder.newFile().toPath();
        overwrite(file, content);
        return file;
    }

    /** 使用 UTF-8 覆盖写入文件内容。 */
    private static void overwrite(Path file, String content) throws Exception {
        Files.write(file, content.getBytes(StandardCharsets.UTF_8));
    }
}
