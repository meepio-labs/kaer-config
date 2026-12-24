package meepio.kaer.server.site;

import io.micrometer.core.instrument.MeterRegistry;
import meepio.kaer.protocol.Targets;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.observability.NodeHealth;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import meepio.kaer.server.release.SnapshotService;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.aop.framework.Advised;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 验证跨机房复制断链时的失败指标、就绪状态以及上游恢复后的自动追平。
 *
 * <p>测试使用两个独立 Spring 上下文和独立 H2 数据库分别模拟主机房与灾备机房，
 * 通过真实 HTTP 复制接口验证副本重放、回执链路和健康检查的联动。</p>
 */
public class ReplicationRecoveryTest {
    /** 测试使用的租户、应用和环境隔离范围。 */
    private static final String SCOPE = "a/orders/prod";
    /** 客户端和复制端共用的测试凭证。 */
    private static final String TOKEN = UUID.randomUUID().toString();

    /** 生成递增修订的发布命令，供主站写入复制日志。 */
    private static ReleaseCommand publish(long baseRevision, String value) {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = baseRevision;
        command.reason = "replication-recovery";
        command.action = "publish";
        command.content = "timeout=" + value;
        return command;
    }

    /** 生成全量撤销命令，验证撤销墓碑同样进入跨机房复制日志并按序重放。 */
    private static ReleaseCommand revoke(long baseRevision) {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = baseRevision;
        command.reason = "replication-recovery";
        command.action = "revoke";
        return command;
    }

    /** 轮询等待条件成立，统一设置五秒上限避免故障场景永久挂起。 */
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(20);
        assertTrue("condition not met before timeout", condition.getAsBoolean());
    }

    /** 从节点就绪结果中取出复制分项，避免测试直接依赖内部字段布局。 */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> replicationCheck(NodeHealth health) {
        Map<String, Object> readiness = health.readiness();
        Map<String, Object> checks = (Map<String, Object>) readiness.get("checks");
        return (Map<String, Object>) checks.get("replication");
    }

    /** 取出被 Spring 事务代理包装的真实副本组件，避免直接修改代理对象上的字段副本。 */
    private static Replication targetOf(Replication bean) throws Exception {
        if (bean instanceof Advised) {
            return (Replication) ((Advised) bean).getTargetSource().getTarget();
        }
        return bean;
    }

    /** 上游不可达时副本不得前移本地版本，就绪转 DOWN；恢复地址后追平并重新就绪。 */
    @Test public void replicationOutageMarksReadinessDownAndRecovers() throws Exception {
        String peer = UUID.randomUUID().toString();
        String admin = UUID.randomUUID().toString();
        SpringApplication primaryApp = new SpringApplication(KaerServer.class);
        try (ConfigurableApplicationContext primary = primaryApp.run(
                "--server.port=0", "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=" + TOKEN,
                "--kaer.admins=" + SCOPE + "=" + admin,
                "--kaer.peers=" + SCOPE + "=" + peer,
                "--kaer.health.distribution-max-stale-ms=600000",
                "--kaer.distribution.poll-ms=600000",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            int httpPort = primary.getEnvironment().getProperty("local.server.port", Integer.class);
            ReleaseService source = primary.getBean(ReleaseService.class);
            source.change(SCOPE, "orders", publish(0, "one"));
            source.change(SCOPE, "orders", publish(1, "two"));
            source.change(SCOPE, "orders", publish(2, "three"));
            source.change(SCOPE, "orders", revoke(3));

            SpringApplication replicaApp = new SpringApplication(KaerServer.class);
            replicaApp.setWebApplicationType(WebApplicationType.NONE);
            try (ConfigurableApplicationContext replica = replicaApp.run(
                    "--kaer.release.local-only=true", "--kaer.grpc.port=0",
                    "--kaer.clients=" + SCOPE + "=" + TOKEN,
                    "--kaer.admins=" + SCOPE + "=" + admin,
                    "--kaer.replica.scope=" + SCOPE,
                    "--kaer.replica.token=" + peer,
                    "--kaer.replica.upstream=http://127.0.0.1:1",
                    "--kaer.health.replication-max-stale-ms=3000",
                    "--kaer.health.distribution-max-stale-ms=600000",
                    "--kaer.distribution.poll-ms=600000",
                    "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
                MeterRegistry registry = replica.getBean(MeterRegistry.class);
                Replication replication = targetOf(replica.getBean(Replication.class));
                NodeHealth health = replica.getBean(NodeHealth.class);
                SnapshotService replicaStore = replica.getBean(SnapshotService.class);

                // 启动调度会立即尝试一次同步并失败；等待该轮结束后停止后台线程，后续由测试手工驱动，避免定时任务并发干扰断言。
                await(() -> registry.get("kaer.replication.sync.failures").counter().count() >= 1.0);
                replication.stop();

                double syncFailures = registry.get("kaer.replication.sync.failures").counter().count();
                double syncs = registry.get("kaer.replication.syncs").counter().count();
                try {
                    replication.sync();
                    fail("Expected replication failure while upstream is unreachable");
                } catch (RuntimeException expected) {
                    // 上游连接被拒绝时本轮同步必须失败，且不能把本地版本向前推进。
                }
                assertEquals(syncFailures + 1.0,
                        registry.get("kaer.replication.sync.failures").counter().count(), 0.0);
                assertEquals(syncs, registry.get("kaer.replication.syncs").counter().count(), 0.0);
                assertNull(replicaStore.target(SCOPE, "orders", "instance-a"));

                // 没有任何成功同步记录时，超过鲜度阈值后复制分项必须判定 DOWN。
                await(() -> "DOWN".equals(replicationCheck(health).get("status")));
                assertEquals("DOWN", health.readiness().get("status"));

                // 指向可达主站后再次同步，副本应追平全部修订并更新成功指标。
                replication.upstream = "http://127.0.0.1:" + httpPort;
                replication.sync();
                assertEquals(syncs + 1.0,
                        registry.get("kaer.replication.syncs").counter().count(), 0.0);
                assertEquals(syncFailures + 1.0,
                        registry.get("kaer.replication.sync.failures").counter().count(), 0.0);
                assertEquals(4.0, registry.get("kaer.replication.events.replayed").counter().count(), 0.0);
                // lag 表示本轮同步开始前观测到的最大修订落后量，本次追平了 4 个修订（含撤销）。
                assertEquals(4.0, registry.get("kaer.replication.lag").gauge().value(), 0.0);
                assertEquals(primary.getBean(SnapshotService.class).target(SCOPE, "orders", "instance-a"),
                        replicaStore.target(SCOPE, "orders", "instance-a"));
                Wire.Target replicated = replicaStore.target(SCOPE, "orders", "instance-a");
                assertTrue(Targets.isRevoked(replicated));
                assertEquals(0L, replicated.getVersion());

                // 追平后立即再同步一轮，没有新增修订时观测落后量应归零。
                replication.sync();
                assertEquals(0.0, registry.get("kaer.replication.lag").gauge().value(), 0.0);

                // 成功同步后复制分项和节点总体就绪状态都恢复 UP。
                assertEquals("UP", replicationCheck(health).get("status"));
                assertEquals("UP", health.readiness().get("status"));
            }
        }
    }
}
