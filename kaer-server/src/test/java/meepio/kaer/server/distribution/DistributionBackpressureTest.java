package meepio.kaer.server.distribution;

import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.MeterRegistry;
import meepio.kaer.protocol.Wire;
import meepio.kaer.server.KaerServer;
import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.release.ReleaseService;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** 验证分发下行背压、批量上限、发送失败清理、慢连接隔离以及数据库故障后的恢复。 */
public class DistributionBackpressureTest {
    /** 测试使用的隔离范围。 */
    private static final String SCOPE = "a/backpressure/prod";
    /** 允许测试手工调用私有分发方法的反射入口。 */
    private static Context.Key<String> contextKey(String fieldName) throws Exception {
        Field field = Distribution.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Context.Key<String> key = (Context.Key<String>) field.get(null);
        return key;
    }

    /** 读取私有字段，用于断言内部队列和连接集合的真实状态。 */
    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    /** 通过反射读取当前在线连接集合。 */
    @SuppressWarnings("unchecked")
    private static Set<Object> watches(Distribution distribution) throws Exception {
        return (Set<Object>) field(distribution, "watches");
    }

    /** 手工触发一轮轮询，避免测试依赖真实定时器。 */
    private static void poll(Distribution distribution) throws Exception {
        Method method = Distribution.class.getDeclaredMethod("poll");
        method.setAccessible(true);
        method.invoke(distribution);
    }

    /** 在正确的 gRPC Context 中调用私有 watch 方法创建受控连接。 */
    @SuppressWarnings("unchecked")
    private static StreamObserver<Wire.ClientReport> openWatch(Distribution distribution, String instance,
                                                               String clientIp, ServerCallStreamObserver<Wire.Target> out)
            throws Exception {
        Method method = Distribution.class.getDeclaredMethod("watch", StreamObserver.class);
        method.setAccessible(true);
        AtomicReference<StreamObserver<Wire.ClientReport>> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Context.current().withValue(contextKey("SCOPE"), SCOPE)
                .withValue(contextKey("INSTANCE"), instance)
                .withValue(contextKey("CLIENT_IP"), clientIp)
                .withValue(contextKey("CREDENTIAL_DIGEST"), "test-digest").run(() -> {
            try {
                result.set((StreamObserver<Wire.ClientReport>) method.invoke(distribution, out));
            } catch (Throwable failure) {
                error.set(failure);
            }
        });
        if (error.get() != null) throw new IllegalStateException(error.get());
        return result.get();
    }

    /** 构造订阅报告并发送给服务端，触发首轮待分发标记。 */
    private static void subscribe(StreamObserver<Wire.ClientReport> upstream, String instance, String... dataSetIds) {
        Wire.ClientReport.Builder report = Wire.ClientReport.newBuilder()
                .setInstance(instance).setBoot("boot-" + instance).setSequence(1);
        for (String dataSetId : dataSetIds) {
            report.addSubscriptions(Wire.Subscription.newBuilder().setDataSetId(dataSetId).build());
        }
        upstream.onNext(report.build());
    }

    /** 发布指定数量的配置集，供测试连接订阅。 */
    private static void publish(ReleaseService releases, String... dataSetIds) throws Exception {
        for (String dataSetId : dataSetIds) {
            publishVersion(releases, 0, dataSetId, "timeout=3");
        }
    }

    /** 在指定计划修订之上发布一份新配置，供验证故障期间变更积压后的恢复。 */
    private static void publishVersion(ReleaseService releases, long baseRevision, String dataSetId,
                                       String content) throws Exception {
        ReleaseCommand command = new ReleaseCommand();
        command.requestId = UUID.randomUUID().toString();
        command.expectedRevision = baseRevision;
        command.reason = "database-failure";
        command.action = "publish";
        command.content = content;
        releases.change(SCOPE, dataSetId, command);
    }

    /** 临时重命名数据库表模拟瞬时数据库故障，后续测试步骤再恢复表名。 */
    private static void renameTable(JdbcTemplate db, String from, String to) {
        db.execute("ALTER TABLE " + from + " RENAME TO " + to);
    }

    /** 发送一份带订阅进度的报告，用于验证异步报告持久化在数据库故障后的恢复。 */
    private static void report(StreamObserver<Wire.ClientReport> upstream, String instance, long sequence,
                               String dataSetId, long version) {
        report(upstream, instance, "boot-" + instance, sequence, dataSetId, version);
    }

    /** 发送指定启动号和订阅进度的报告，用于验证新 boot 与状态变化不参与稳态心跳聚合。 */
    private static void report(StreamObserver<Wire.ClientReport> upstream, String instance, String boot,
                               long sequence, String dataSetId, long version) {
        Wire.Subscription subscription = Wire.Subscription.newBuilder()
                .setDataSetId(dataSetId).setRevision(version).setFetched(version).setApplied(version).build();
        upstream.onNext(Wire.ClientReport.newBuilder()
                .setInstance(instance).setBoot(boot).setSequence(sequence)
                .addSubscriptions(subscription).build());
    }

    /** 手工触发一轮稳态心跳批量刷新，避免测试依赖真实定时器。 */
    private static void scheduleHeartbeatFlush(Distribution distribution) throws Exception {
        Method method = Distribution.class.getDeclaredMethod("scheduleHeartbeatFlush");
        method.setAccessible(true);
        method.invoke(distribution);
    }

    /** 从连接中选出待批量刷新的稳态心跳，模拟批量任务已经进入在途状态。 */
    private static Wire.ClientReport selectHeartbeat(Object watch) throws Exception {
        Method method = watch.getClass().getDeclaredMethod("trySelectHeartbeatFlush");
        method.setAccessible(true);
        return (Wire.ClientReport) method.invoke(watch);
    }

    /** 直接执行一批稳态心跳落库，用于构造关闭与在途批量刷新并发后的补偿下线场景。 */
    private static void flushHeartbeatChunk(Distribution distribution, Object watch,
                                            Wire.ClientReport report) throws Exception {
        Class<?> flushType = Class.forName("meepio.kaer.server.distribution.Distribution$HeartbeatFlush");
        Constructor<?> constructor = flushType.getDeclaredConstructor(watch.getClass(), Wire.ClientReport.class);
        constructor.setAccessible(true);
        Object item = constructor.newInstance(watch, report);
        Method method = Distribution.class.getDeclaredMethod("flushHeartbeatChunk", List.class);
        method.setAccessible(true);
        method.invoke(distribution, Collections.singletonList(item));
    }

    /** 启动真实分发上下文并将轮询间隔拉长，测试通过反射控制每轮扫描。 */
    private static ConfigurableApplicationContext startContext(String token, String... extraArgs) {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        List<String> arguments = new ArrayList<>();
        arguments.add("--kaer.release.local-only=true");
        arguments.add("--kaer.grpc.port=0");
        arguments.add("--kaer.clients=" + SCOPE + "=" + token);
        arguments.add("--kaer.admins=" + SCOPE + "=" + UUID.randomUUID());
        arguments.add("--kaer.distribution.poll-ms=600000");
        arguments.add("--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID());
        Collections.addAll(arguments, extraArgs);
        return app.run(arguments.toArray(new String[0]));
    }

    /** 测试下行状态的 gRPC 观察者，可控制可写状态、阻塞行为和写入异常。 */
    private static class ControlledObserver extends ServerCallStreamObserver<Wire.Target> {
        /** 当前是否可写，测试线程可通过 volatile 动态切换。 */
        volatile boolean ready;
        /** 是否在写入时模拟对端断开。 */
        volatile boolean failOnNext;
        /** 发送到该数量的目标后自动转为不可写，用于验证单批上限。 */
        volatile int autoUnreadyAfter = -1;
        /** 写入阻塞闸门，非空时 onNext 会等待闸门放行。 */
        volatile CountDownLatch release;
        /** 写入刚进入阻塞时通知测试线程。 */
        volatile CountDownLatch entered;
        /** 成功收到的目标列表。 */
        final List<Wire.Target> sent = new CopyOnWriteArrayList<>();
        /** 流上收到的错误状态。 */
        final AtomicReference<Throwable> error = new AtomicReference<>();
        /** 是否已经正常结束。 */
        volatile boolean completed;
        volatile boolean cancelled;

        ControlledObserver(boolean ready) {
            this.ready = ready;
        }

        @Override public void onNext(Wire.Target value) {
            if (failOnNext) throw new IllegalStateException("simulated write failure");
            CountDownLatch gate = release;
            CountDownLatch signal = entered;
            if (gate != null) {
                signal.countDown();
                try {
                    gate.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted", e);
                }
            }
            sent.add(value);
            if (autoUnreadyAfter > 0 && sent.size() >= autoUnreadyAfter) ready = false;
        }

        @Override public void onError(Throwable t) { error.set(t); }
        @Override public void onCompleted() { completed = true; }
        @Override public boolean isReady() { return ready; }
        @Override public void setOnReadyHandler(Runnable runnable) { }
        @Override public void disableAutoInboundFlowControl() { }
        @Override public void request(int count) { }
        @Override public void setMessageCompression(boolean enable) { }
        @Override public boolean isCancelled() { return cancelled; }
        @Override public void setOnCancelHandler(Runnable runnable) { }
        @Override public void setCompression(String compression) { }
        @Override public void setOnCloseHandler(Runnable runnable) { }
    }

    /** 不可写时延迟发送并进入去重重试队列，恢复可写后按批次上限追平全部配置集。 */
    @Test public void backpressureDefersRecoversHonorsBatchLimitAndDeduplicatesRetry() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.flush-batch-size=2", "--kaer.distribution.retry-batch-size=8")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            publish(releases, "one", "two", "three", "four", "five");
            // 先初始化增量游标，避免首次轮询把历史发布忽略逻辑混入本次断言。
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(false);
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, "instance-a", "127.0.0.1", observer);
            subscribe(upstream, "instance-a", "one", "two", "three", "four", "five");

            waitUntil(() -> registry.get("kaer.distribution.targets.deferred").counter().count() >= 1.0);
            assertTrue(observer.sent.isEmpty());
            assertEquals(1.0, registry.get("kaer.distribution.retry.queue").gauge().value(), 0.001);

            // 同一连接被多次入队时，去重集合必须保证队列只保留一个引用。
            Object watch = watches(distribution).iterator().next();
            Method enqueue = Distribution.class.getDeclaredMethod("enqueueRetry", watch.getClass());
            enqueue.setAccessible(true);
            enqueue.invoke(distribution, watch);
            enqueue.invoke(distribution, watch);
            Collection<?> retryQueue = (Collection<?>) field(distribution, "retryQueue");
            assertEquals(1, retryQueue.size());

            // 恢复可写但只允许发送前两项，验证单连接每批不会超过 flush-batch-size。
            observer.autoUnreadyAfter = 2;
            observer.ready = true;
            poll(distribution);
            waitUntil(() -> observer.sent.size() == 2
                    && registry.get("kaer.distribution.targets.deferred").counter().count() >= 2.0);
            assertEquals(2, observer.sent.size());

            // 再次恢复可写，剩余三项应在下一轮完整追平。
            observer.autoUnreadyAfter = -1;
            observer.ready = true;
            poll(distribution);
            waitUntil(() -> observer.sent.size() == 5);
            assertEquals(5, observer.sent.size());
            assertEquals(0.0, registry.get("kaer.distribution.retry.queue").gauge().value(), 0.001);
        }
    }

    /** 分发队列有余量时，单轮轮询应按剩余容量加速消化重试队列，不再固定停留在 retry-batch-size。 */
    @Test public void retryBatchExpandsToAvailableDispatchCapacity() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.retry-batch-size=1",
                "--kaer.distribution.dispatch-queue=16")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            publish(releases, "shared");
            poll(distribution);

            List<ControlledObserver> observers = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                ControlledObserver observer = new ControlledObserver(false);
                String instance = "instance-retry-" + i;
                observers.add(observer);
                StreamObserver<Wire.ClientReport> upstream =
                        openWatch(distribution, instance, "127.0.0.1", observer);
                subscribe(upstream, instance, "shared");
            }
            waitUntil(() -> Math.abs(registry.get("kaer.distribution.retry.queue").gauge().value() - 3.0) < 0.001);
            for (ControlledObserver observer : observers) observer.ready = true;

            // 只触发一轮轮询；按默认容量应一次放行 3 条连接，旧实现固定 retry-batch-size=1 只会放行一条。
            poll(distribution);
            waitUntil(() -> observers.stream().allMatch(observer -> observer.sent.size() == 1));
            assertEquals(0.0, registry.get("kaer.distribution.retry.queue").gauge().value(), 0.001);
        }
    }

    /** 下行写入抛出异常时必须移除订阅连接并记录失败，防止向已损坏流继续发送。 */
    @Test public void writeFailureRemovesWatchAndCountsFailure() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.flush-batch-size=8")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            publish(releases, "one");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            observer.failOnNext = true;
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, "instance-fail", "127.0.0.2", observer);
            subscribe(upstream, "instance-fail", "one");

            // 发送失败计数、连接关闭计数和下行错误回调由分发线程分步完成，必须全部观测到后再断言后续状态。
            waitUntil(() -> registry.get("kaer.distribution.targets.failed").counter().count() >= 1.0
                    && registry.get("kaer.distribution.watches.closed").counter().count() >= 1.0
                    && observer.error.get() != null);
            assertEquals(1.0, registry.get("kaer.distribution.watches.closed").counter().count(), 0.001);
            assertEquals(0.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.001);
            assertTrue(watches(distribution).isEmpty());
            assertNotNull(observer.error.get());
            assertTrue(observer.error.get() instanceof StatusRuntimeException);
            assertEquals(Status.Code.CANCELLED,
                    ((StatusRuntimeException) observer.error.get()).getStatus().getCode());
        }
    }

    /** 一个连接的下行写入阻塞时，另一个健康连接仍应能及时收到目标通知。 */
    @Test public void slowDownstreamDoesNotBlockHealthyConnection() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            publish(releases, "slow", "fast");
            poll(distribution);

            ControlledObserver slow = new ControlledObserver(true);
            slow.entered = new CountDownLatch(1);
            slow.release = new CountDownLatch(1);
            ControlledObserver healthy = new ControlledObserver(true);
            try {
                StreamObserver<Wire.ClientReport> slowUpstream = openWatch(distribution, "instance-slow", "127.0.0.3", slow);
                StreamObserver<Wire.ClientReport> fastUpstream = openWatch(distribution, "instance-fast", "127.0.0.4", healthy);
                subscribe(slowUpstream, "instance-slow", "slow");
                subscribe(fastUpstream, "instance-fast", "fast");

                assertTrue("slow write should enter blocking observer", slow.entered.await(5, TimeUnit.SECONDS));
                waitUntil(() -> healthy.sent.size() == 1);
                assertEquals("fast", healthy.sent.get(0).getDataSetId());
                // 慢连接此时仍被业务观察者阻塞，证明分发线程没有被串行锁住。
                assertTrue(slow.sent.isEmpty());
            } finally {
                slow.release.countDown();
            }
            waitUntil(() -> slow.sent.size() == 1);
        }
    }

    /** 增量变更扫描遇到数据库故障时应保留游标和连接，恢复后继续消费积压变更并补发目标。 */
    @Test public void changeScanFailurePreservesCursorAndRecovers() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "scan");
            // 首次轮询建立游标基线，避免把初始化阶段的行为混入故障断言。
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, "instance-scan", "127.0.0.1", observer);
            subscribe(upstream, "instance-scan", "scan");
            waitUntil(() -> observer.sent.size() == 1);

            publishVersion(releases, 1, "scan", "timeout=4");
            renameTable(db, "target_change", "target_change_offline");
            double scanFailures = registry.get("kaer.distribution.change.scan.failures").counter().count();
            double pollFailures = registry.get("kaer.distribution.poll.failures").counter().count();

            poll(distribution);
            assertEquals(scanFailures + 1.0,
                    registry.get("kaer.distribution.change.scan.failures").counter().count(), 0.0);
            assertEquals(pollFailures + 1.0,
                    registry.get("kaer.distribution.poll.failures").counter().count(), 0.0);
            assertEquals(1, observer.sent.size());
            assertEquals(1.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);

            renameTable(db, "target_change_offline", "target_change");
            poll(distribution);
            waitUntil(() -> observer.sent.size() == 2);
            assertEquals(2L, observer.sent.get(1).getVersion());
            assertEquals("scan", observer.sent.get(1).getDataSetId());
            assertEquals(scanFailures + 1.0,
                    registry.get("kaer.distribution.change.scan.failures").counter().count(), 0.0);
        }
    }

    /** 目标计划查询故障时应保留 pending 并进入重试队列，数据库恢复后无需等新变更即可补发目标。 */
    @Test public void targetPlanFailureKeepsPendingAndRecoversThroughRetryQueue() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "plan");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, "instance-plan", "127.0.0.1", observer);
            subscribe(upstream, "instance-plan", "plan");
            waitUntil(() -> observer.sent.size() == 1);

            publishVersion(releases, 1, "plan", "timeout=4");
            renameTable(db, "config_set", "config_set_offline");
            double loadFailures = registry.get("kaer.distribution.plan.cache.load.failures").counter().count();

            poll(distribution);
            waitUntil(() -> registry.get("kaer.distribution.plan.cache.load.failures").counter().count()
                    >= loadFailures + 1.0);
            waitUntil(() -> registry.get("kaer.distribution.retry.queue").gauge().value() >= 1.0);
            assertEquals(1, observer.sent.size());
            assertEquals(1.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);

            renameTable(db, "config_set_offline", "config_set");
            poll(distribution);
            waitUntil(() -> observer.sent.size() == 2);
            assertEquals(2L, observer.sent.get(1).getVersion());
            assertEquals("plan", observer.sent.get(1).getDataSetId());
        }
    }

    /** 实例报告落库失败时连接保持在线，后续报告到达并在数据库恢复后正常写入状态表。 */
    @Test public void instanceReportPersistFailureDoesNotDropWatchAndRecovers() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token)) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "report");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-report";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, "127.0.0.1", observer);
            subscribe(upstream, instance, "report");
            waitUntil(() -> observer.sent.size() == 1);
            waitUntil(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance=?",
                    Integer.class, instance) == 1);

            renameTable(db, "instance_report", "instance_report_offline");
            double persistFailures = registry.get("kaer.instance.reports.persist.failures").counter().count();
            // 新序号驱动一次持久化；数据库故障只能记录失败，不能误杀在线分发连接。
            report(upstream, instance, 2, "report", 1);
            waitUntil(() -> registry.get("kaer.instance.reports.persist.failures").counter().count()
                    >= persistFailures + 1.0);
            assertEquals(1.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);
            assertTrue(observer.error.get() == null);
            assertEquals(1, observer.sent.size());

            renameTable(db, "instance_report_offline", "instance_report");
            report(upstream, instance, 3, "report", 2);
            waitUntil(() -> db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND name='report'",
                    Long.class, instance) == 3L);
            assertEquals(persistFailures + 1.0,
                    registry.get("kaer.instance.reports.persist.failures").counter().count(), 0.0);
            assertEquals(Long.valueOf(2L), db.queryForObject(
                    "SELECT applied FROM instance_report WHERE instance=? AND name='report'",
                    Long.class, instance));
        }
    }

    /** 报告落库失败后应保留失败报告并自动退避重试，无需等待客户端再发一份新心跳报告。 */
    @Test public void instanceReportPersistFailureRetriesAutomaticallyWithoutNewReport() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.report-retry-base-ms=30",
                "--kaer.distribution.report-retry-max-ms=60")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "report-retry");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-report-retry";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, "127.0.0.2", observer);
            subscribe(upstream, instance, "report-retry");
            waitUntil(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance=?",
                    Integer.class, instance) == 1);

            renameTable(db, "instance_report", "instance_report_offline");
            double persistFailures = registry.get("kaer.instance.reports.persist.failures").counter().count();
            report(upstream, instance, 2, "report-retry", 1);
            waitUntil(() -> registry.get("kaer.instance.reports.persist.failures").counter().count()
                    >= persistFailures + 1.0);

            // 恢复数据库后不再发送新报告，只依靠服务端保存的失败报告和退避重试完成落库。
            renameTable(db, "instance_report_offline", "instance_report");
            waitUntil(() -> db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND name='report-retry'",
                    Long.class, instance) == 2L);
            assertEquals(Long.valueOf(1L), db.queryForObject(
                    "SELECT applied FROM instance_report WHERE instance=? AND name='report-retry'",
                    Long.class, instance));
            assertEquals(1.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);
            assertTrue(observer.error.get() == null);
        }
    }

    /** 连接关闭后应丢弃待重试报告，即使数据库恢复也不能由旧连接继续写入。 */
    @Test public void closeDiscardsPendingReportRetry() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.report-retry-base-ms=30",
                "--kaer.distribution.report-retry-max-ms=60")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "report-close");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-report-close";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, "127.0.0.3", observer);
            subscribe(upstream, instance, "report-close");
            waitUntil(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance=?",
                    Integer.class, instance) == 1);

            renameTable(db, "instance_report", "instance_report_offline");
            double persistFailures = registry.get("kaer.instance.reports.persist.failures").counter().count();
            report(upstream, instance, 2, "report-close", 1);
            waitUntil(() -> registry.get("kaer.instance.reports.persist.failures").counter().count()
                    >= persistFailures + 1.0);

            upstream.onCompleted();
            renameTable(db, "instance_report_offline", "instance_report");
            Thread.sleep(250L);
            assertEquals(Long.valueOf(1L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND name='report-close'",
                    Long.class, instance));
            assertEquals(0.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);
        }
    }

    /** 长时间无有效上报的 Watch 应被服务端主动关闭，并同步释放连接索引和在线指标。 */
    @Test public void idleWatchIsClosedAndReleasesIndexes() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.watch-idle-ms=100",
                "--kaer.distribution.watch-idle-sweep-ms=20")) {
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-idle";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, "127.0.0.4", observer);
            assertEquals(1, watches(distribution).size());
            assertEquals(1.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);

            waitUntil(() -> registry.get("kaer.distribution.watches.idle.closed").counter().count() >= 1.0);
            waitUntil(() -> observer.error.get() != null);
            assertTrue(observer.error.get() instanceof StatusRuntimeException);
            assertEquals(Status.Code.DEADLINE_EXCEEDED,
                    ((StatusRuntimeException) observer.error.get()).getStatus().getCode());
            assertTrue(watches(distribution).isEmpty());
            assertEquals(1.0, registry.get("kaer.distribution.watches.idle.closed").counter().count(), 0.0);
            assertEquals(0.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);
            upstream.onCompleted();
        }
    }

    /** Watch 正常关闭后应立即释放实例会话与地址在线状态，无需等待活跃窗口超时扫描。 */
    @Test public void watchCloseMarksSessionAndAddressOfflineImmediately() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.watch-idle-ms=600000")) {
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            String instance = "instance-fast-offline";
            String ip = "127.0.0.5";
            String dataSetId = "fast-offline";

            ControlledObserver observer = new ControlledObserver(true);
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, ip, observer);
            subscribe(upstream, instance, dataSetId);
            waitUntil(() -> db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE instance=? AND connected=true",
                    Integer.class, instance) == 1);
            waitUntil(() -> Boolean.TRUE.equals(db.queryForObject(
                    "SELECT online FROM subscription_ip WHERE scope=? AND name=? AND ip=?",
                    Boolean.class, SCOPE, dataSetId, ip)));

            double offlineBefore = registry.get("kaer.instance.presence.disconnects.offline").counter().count();
            upstream.onCompleted();
            waitUntil(() -> registry.get("kaer.instance.presence.disconnects.offline").counter().count()
                    >= offlineBefore + 1.0);

            assertEquals(Boolean.FALSE, db.queryForObject(
                    "SELECT connected FROM instance_report WHERE instance=? AND name=?",
                    Boolean.class, instance, dataSetId));
            assertEquals(Boolean.FALSE, db.queryForObject(
                    "SELECT online FROM subscription_ip WHERE scope=? AND name=? AND ip=?",
                    Boolean.class, SCOPE, dataSetId, ip));
            assertEquals(Integer.valueOf(1), db.queryForObject(
                    "SELECT COUNT(*) FROM subscription_ip_event WHERE scope=? AND name=? AND ip=? "
                            + "AND event_type='OFFLINE' AND reason='DISCONNECT'",
                    Integer.class, SCOPE, dataSetId, ip));
            assertEquals(0.0, registry.get("kaer.distribution.active.watches").gauge().value(), 0.0);
        }
    }

    /** 稳态心跳只进入节点内存，周期批量刷新才推进数据库序号并续期在线时间。 */
    @Test public void steadyHeartbeatsAggregateInMemoryAndFlushPeriodically() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.heartbeat-flush-ms=10000",
                "--kaer.distribution.heartbeat-batch-size=2",
                "--kaer.distribution.watch-idle-ms=600000")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "agg-one", "agg-two");
            poll(distribution);

            ControlledObserver firstObserver = new ControlledObserver(true);
            ControlledObserver secondObserver = new ControlledObserver(true);
            StreamObserver<Wire.ClientReport> first = openWatch(distribution, "instance-agg-1", "127.0.1.1", firstObserver);
            StreamObserver<Wire.ClientReport> second = openWatch(distribution, "instance-agg-2", "127.0.1.2", secondObserver);
            subscribe(first, "instance-agg-1", "agg-one");
            subscribe(second, "instance-agg-2", "agg-two");
            waitUntil(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE name LIKE 'agg-%'",
                    Integer.class) == 2);

            double aggregatedBefore = registry.get("kaer.distribution.heartbeats.aggregated").counter().count();
            double flushedBefore = registry.get("kaer.distribution.heartbeats.flushed").counter().count();
            db.update("UPDATE instance_report SET seen=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE name LIKE 'agg-%'");

            report(first, "instance-agg-1", 2, "agg-one", 0);
            report(second, "instance-agg-2", 2, "agg-two", 0);
            waitUntil(() -> registry.get("kaer.distribution.heartbeats.aggregated").counter().count()
                    >= aggregatedBefore + 2.0);

            // 批量刷新之前数据库仍停留在上一个序号和旧的在线时间。
            assertEquals(Long.valueOf(1L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance='instance-agg-1' AND name='agg-one'", Long.class));
            assertEquals(Integer.valueOf(0), db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE name LIKE 'agg-%' "
                            + "AND seen >= TIMESTAMPADD(SECOND,-30,CURRENT_TIMESTAMP)", Integer.class));

            scheduleHeartbeatFlush(distribution);
            waitUntil(() -> registry.get("kaer.distribution.heartbeats.flushed").counter().count()
                    >= flushedBefore + 2.0);
            assertEquals(Long.valueOf(2L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance='instance-agg-1' AND name='agg-one'", Long.class));
            assertEquals(Long.valueOf(2L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance='instance-agg-2' AND name='agg-two'", Long.class));
            assertEquals(Integer.valueOf(2), db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE name LIKE 'agg-%' "
                            + "AND seen >= TIMESTAMPADD(SECOND,-30,CURRENT_TIMESTAMP)", Integer.class));
        }
    }

    /** 状态变化、新 boot 与订阅集合变化必须立即落库，不能被稳态心跳聚合延迟。 */
    @Test public void businessStateBootAndSubscriptionChangesPersistImmediately() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.heartbeat-flush-ms=10000",
                "--kaer.distribution.watch-idle-ms=600000")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "agg-state", "agg-extra");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-agg-state";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, "127.0.1.3", observer);
            subscribe(upstream, instance, "agg-state");
            waitUntil(() -> db.queryForObject("SELECT COUNT(*) FROM instance_report WHERE instance=?",
                    Integer.class, instance) == 1);

            double aggregatedBefore = registry.get("kaer.distribution.heartbeats.aggregated").counter().count();
            report(upstream, instance, 2, "agg-state", 0);
            waitUntil(() -> registry.get("kaer.distribution.heartbeats.aggregated").counter().count()
                    >= aggregatedBefore + 1.0);
            assertEquals(Long.valueOf(1L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND boot=?", Long.class,
                    instance, "boot-" + instance));

            // 生效版本变化必须绕过聚合，立即更新数据库。
            report(upstream, instance, 3, "agg-state", 7);
            waitUntil(() -> Long.valueOf(3L).equals(db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND boot=?", Long.class,
                    instance, "boot-" + instance)));
            assertEquals(Long.valueOf(7L), db.queryForObject(
                    "SELECT applied FROM instance_report WHERE instance=? AND boot=?", Long.class,
                    instance, "boot-" + instance));

            // 新 boot 的序号从 1 重新开始，也必须立即建行，不能被旧 boot 的高序号过滤。
            report(upstream, instance, "boot-new", 1, "agg-state", 7);
            waitUntil(() -> Integer.valueOf(1).equals(db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE instance=? AND boot='boot-new' AND seq=1",
                    Integer.class, instance)));

            // 订阅集合变化同样应立即落库，并覆盖两个配置集的会话状态。
            double aggregatedAfterBoot = registry.get("kaer.distribution.heartbeats.aggregated").counter().count();
            Wire.ClientReport changed = Wire.ClientReport.newBuilder()
                    .setInstance(instance).setBoot("boot-new").setSequence(2)
                    .addSubscriptions(Wire.Subscription.newBuilder().setDataSetId("agg-state")
                            .setRevision(7).setFetched(7).setApplied(7).build())
                    .addSubscriptions(Wire.Subscription.newBuilder().setDataSetId("agg-extra")
                            .setRevision(0).setFetched(0).setApplied(0).build())
                    .build();
            upstream.onNext(changed);
            waitUntil(() -> Integer.valueOf(2).equals(db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE instance=? AND boot='boot-new' AND seq=2",
                    Integer.class, instance)));
            assertEquals(aggregatedAfterBoot,
                    registry.get("kaer.distribution.heartbeats.aggregated").counter().count(), 0.0);
        }
    }

    /** 批量刷新失败时不丢失内存中的最新心跳，数据库恢复后下一轮可以幂等补写成功。 */
    @Test public void failedHeartbeatFlushRetriesWithoutLosingLatestSequence() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.heartbeat-flush-ms=10000",
                "--kaer.distribution.watch-idle-ms=600000")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "agg-retry");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-agg-retry";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, "127.0.1.4", observer);
            subscribe(upstream, instance, "agg-retry");
            waitUntil(() -> Integer.valueOf(1).equals(db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE instance=? AND seq=1", Integer.class, instance)));

            double aggregatedBefore = registry.get("kaer.distribution.heartbeats.aggregated").counter().count();
            double failuresBefore = registry.get("kaer.distribution.heartbeats.flush.failures").counter().count();
            double flushedBefore = registry.get("kaer.distribution.heartbeats.flushed").counter().count();
            report(upstream, instance, 2, "agg-retry", 0);
            waitUntil(() -> registry.get("kaer.distribution.heartbeats.aggregated").counter().count()
                    >= aggregatedBefore + 1.0);

            renameTable(db, "instance_report", "instance_report_heartbeat_offline");
            scheduleHeartbeatFlush(distribution);
            waitUntil(() -> registry.get("kaer.distribution.heartbeats.flush.failures").counter().count()
                    >= failuresBefore + 1.0);
            renameTable(db, "instance_report_heartbeat_offline", "instance_report");

            // 失败后在途标记已释放，周期任务可以继续选择同一份最新心跳并补写成功。
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (registry.get("kaer.distribution.heartbeats.flushed").counter().count() < flushedBefore + 1.0
                    && System.nanoTime() < deadline) {
                scheduleHeartbeatFlush(distribution);
                Thread.sleep(20);
            }
            assertTrue("retry flush did not succeed before timeout",
                    registry.get("kaer.distribution.heartbeats.flushed").counter().count() >= flushedBefore + 1.0);
            assertEquals(Long.valueOf(2L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND name='agg-retry'", Long.class, instance));
        }
    }

    /** Watch 关闭后在途批量心跳仍可能落库，落库完成必须补一次下线，最终会话与地址保持离线。 */
    @Test public void heartbeatFlushCompletedAfterCloseReappliesDisconnect() throws Exception {
        String token = UUID.randomUUID().toString();
        try (ConfigurableApplicationContext ctx = startContext(token,
                "--kaer.distribution.heartbeat-flush-ms=10000",
                "--kaer.distribution.watch-idle-ms=600000")) {
            ReleaseService releases = ctx.getBean(ReleaseService.class);
            Distribution distribution = ctx.getBean(Distribution.class);
            MeterRegistry registry = ctx.getBean(MeterRegistry.class);
            JdbcTemplate db = ctx.getBean(JdbcTemplate.class);
            publish(releases, "agg-close");
            poll(distribution);

            ControlledObserver observer = new ControlledObserver(true);
            String instance = "instance-agg-close";
            String ip = "127.0.1.5";
            StreamObserver<Wire.ClientReport> upstream = openWatch(distribution, instance, ip, observer);
            subscribe(upstream, instance, "agg-close");
            waitUntil(() -> Integer.valueOf(1).equals(db.queryForObject(
                    "SELECT COUNT(*) FROM instance_report WHERE instance=? AND seq=1 AND connected=true",
                    Integer.class, instance)));
            waitUntil(() -> Boolean.TRUE.equals(db.queryForObject(
                    "SELECT online FROM subscription_ip WHERE scope=? AND name='agg-close' AND ip=?",
                    Boolean.class, SCOPE, ip)));

            double aggregatedBefore = registry.get("kaer.distribution.heartbeats.aggregated").counter().count();
            report(upstream, instance, 2, "agg-close", 0);
            waitUntil(() -> registry.get("kaer.distribution.heartbeats.aggregated").counter().count()
                    >= aggregatedBefore + 1.0);
            Object watch = watches(distribution).iterator().next();
            Wire.ClientReport selected = selectHeartbeat(watch);
            assertNotNull(selected);
            assertEquals(2L, selected.getSequence());

            upstream.onCompleted();
            waitUntil(() -> {
                try {
                    return watches(distribution).isEmpty();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            // 模拟批量任务已经选出心跳、但关闭先完成、随后事务才提交的竞态。
            flushHeartbeatChunk(distribution, watch, selected);

            waitUntil(() -> Boolean.FALSE.equals(db.queryForObject(
                    "SELECT connected FROM instance_report WHERE instance=? AND name='agg-close'",
                    Boolean.class, instance))
                    && Boolean.FALSE.equals(db.queryForObject(
                    "SELECT online FROM subscription_ip WHERE scope=? AND name='agg-close' AND ip=?",
                    Boolean.class, SCOPE, ip)));
            assertEquals(Long.valueOf(2L), db.queryForObject(
                    "SELECT seq FROM instance_report WHERE instance=? AND name='agg-close'", Long.class, instance));
            assertTrue(eventCount(db, ip, "agg-close", "OFFLINE", "DISCONNECT") >= 1);
        }
    }

    /** 统计指定连接和配置集的离线事件数，用于验证补偿下线确实留下状态转换记录。 */
    private static int eventCount(JdbcTemplate db, String ip, String dataSetId, String type, String reason) {
        return db.queryForObject("SELECT COUNT(*) FROM subscription_ip_event "
                        + "WHERE scope=? AND name=? AND ip=? AND event_type=? AND reason=?",
                Integer.class, SCOPE, dataSetId, ip, type, reason);
    }

    /** 轮询等待条件成立，统一使用五秒上限避免故障测试永久挂起。 */
    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(10);
        assertTrue("condition not met before timeout", condition.getAsBoolean());
    }
}
