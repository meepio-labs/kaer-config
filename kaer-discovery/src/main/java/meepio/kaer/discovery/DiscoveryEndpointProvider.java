package meepio.kaer.discovery;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;
import meepio.kaer.client.EndpointProvider;

/**
 * 基于注册中心发现结果的端点提供器。
 *
 * <p>后台线程定期调用 {@link DiscoveryClient#lookup(String)} 获取节点列表，并在内存中保存一份
 * 不可变快照。{@link #endpoints()} 只读取快照，不执行网络请求，因此不会阻塞客户端的建连循环。
 * 注册中心异常或返回空列表时保留最近一次成功快照；首次成功前可使用静态直连地址作为降级。</p>
 */
public final class DiscoveryEndpointProvider implements EndpointProvider, AutoCloseable {
    private static final Logger LOG = Logger.getLogger(DiscoveryEndpointProvider.class.getName());

    /** 注册中心访问适配器，只在后台刷新线程中调用。 */
    private final DiscoveryClient client;
    /** 要查询的服务名，例如 kaer-server。 */
    private final String serviceName;
    /** 当前客户端所在机房，用于把同机房节点标记为本地端点。 */
    private final String localZone;
    /** 后台刷新间隔，单位毫秒。 */
    private final long refreshIntervalMillis;
    /** 注册中心尚无可用节点时使用的静态直连提供器，可为 null。 */
    private final EndpointProvider fallback;
    /** 单线程守护调度器，保证同一时刻只有一次刷新在执行。 */
    private final ScheduledExecutorService scheduler;
    /** 首次刷新完成信号，让启动阶段可以在限定时间内等待首个快照。 */
    private final CountDownLatch firstRefresh = new CountDownLatch(1);
    /** 标记后台刷新是否已经启动，避免重复调度。 */
    private final AtomicBoolean started = new AtomicBoolean();
    /** 标记是否已经关闭，保证关闭操作幂等。 */
    private final AtomicBoolean closed = new AtomicBoolean();
    /** 最近一次成功刷新得到的不可变快照；读取无需加锁。 */
    private volatile Snapshot snapshot = Snapshot.EMPTY;
    /** 最近一次刷新失败原因，成功刷新后清空，用于排障。 */
    private volatile String lastError;

    /**
     * 创建发现插件实例。
     *
     * @param client              注册中心适配客户端，调用方负责在关闭时由本实例统一释放
     * @param serviceName         要查询的 Kaer 服务端服务名
     * @param localZone           当前实例所在机房，空串表示不做机房优先
     * @param refreshIntervalMillis 后台刷新间隔，必须大于 0
     * @param fallback            注册中心无数据时使用的静态直连提供器，可为 null
     */
    public DiscoveryEndpointProvider(DiscoveryClient client, String serviceName, String localZone,
                                     long refreshIntervalMillis, EndpointProvider fallback) {
        this.client = Objects.requireNonNull(client, "client");
        if (serviceName == null || serviceName.trim().isEmpty())
            throw new IllegalArgumentException("serviceName must not be blank");
        if (refreshIntervalMillis <= 0)
            throw new IllegalArgumentException("refreshIntervalMillis must be positive");
        this.serviceName = serviceName.trim();
        this.localZone = localZone == null ? "" : localZone;
        this.refreshIntervalMillis = refreshIntervalMillis;
        this.fallback = fallback;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(new ThreadFactory() {
            /** 刷新线程设为守护线程，避免调用方遗漏关闭时阻止 JVM 退出。 */
            @Override
            public Thread newThread(Runnable task) {
                Thread thread = new Thread(task, "kaer-discovery-refresh");
                thread.setDaemon(true);
                return thread;
            }
        });
    }

    /**
     * 启动后台刷新，并最多等待 {@code initTimeoutMillis} 完成第一次刷新尝试。
     *
     * <p>首次刷新失败不会阻止启动，后台调度会继续重试并自动恢复。重复调用启动方法不会创建
     * 第二个调度任务；实例关闭后再调用会抛出异常。</p>
     */
    public void start(long initTimeoutMillis) {
        if (initTimeoutMillis <= 0)
            throw new IllegalArgumentException("initTimeoutMillis must be positive");
        if (closed.get())
            throw new IllegalStateException("DiscoveryEndpointProvider is closed");
        if (!started.compareAndSet(false, true))
            return;
        scheduler.scheduleWithFixedDelay(new Runnable() {
            @Override
            public void run() {
                refreshSafely();
            }
        }, 0, refreshIntervalMillis, TimeUnit.MILLISECONDS);
        try {
            firstRefresh.await(initTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for initial endpoint discovery", failure);
        }
    }

    /** 返回最近一次成功的节点快照；尚无发现结果时降级到静态直连地址。 */
    @Override
    public List<InetSocketAddress> endpoints() {
        Snapshot current = snapshot;
        if (!current.addresses.isEmpty())
            return current.addresses;
        EndpointProvider staticFallback = fallback;
        return staticFallback == null
                ? Collections.<InetSocketAddress>emptyList()
                : staticFallback.endpoints();
    }

    /** 发现结果可用时按机房判断；使用静态兜底时沿用兜底提供器的判断规则。 */
    @Override
    public boolean isLocal(InetSocketAddress endpoint) {
        Snapshot current = snapshot;
        if (!current.addresses.isEmpty())
            return current.localAddresses.contains(endpoint);
        EndpointProvider staticFallback = fallback;
        return staticFallback != null && staticFallback.isLocal(endpoint);
    }

    /**
     * 立即执行一次刷新。
     *
     * <p>注册中心异常、返回 null 或空列表时保留旧快照，只记录最近一次错误，不会清空客户端
     * 已经可用的节点列表。该方法由后台调度线程调用，也允许测试直接触发。</p>
     */
    void refresh() {
        if (closed.get())
            return;
        List<DiscoveredEndpoint> discovered;
        try {
            discovered = client.lookup(serviceName);
        } catch (Exception failure) {
            lastError = failure.getClass().getSimpleName() + ": " + failure.getMessage();
            LOG.log(Level.WARNING, "Failed to refresh Kaer endpoints from discovery client", failure);
            return;
        }
        if (closed.get())
            return;
        if (discovered == null || discovered.isEmpty()) {
            lastError = "Discovery returned no endpoints for " + serviceName;
            return;
        }
        Snapshot next = Snapshot.of(discovered, localZone);
        if (next.addresses.isEmpty()) {
            lastError = "Discovery returned no usable endpoints for " + serviceName;
            return;
        }
        snapshot = next;
        lastError = null;
    }

    /** 返回最近一次刷新错误，正常刷新后为 null，便于日志和排障。 */
    public String lastError() {
        return lastError;
    }

    /** 调度任务入口，兜底捕获刷新实现中的非预期异常，并始终释放首次刷新等待。 */
    private void refreshSafely() {
        try {
            refresh();
        } catch (RuntimeException failure) {
            lastError = failure.getClass().getSimpleName() + ": " + failure.getMessage();
            LOG.log(Level.WARNING, "Unexpected error while refreshing Kaer endpoints", failure);
        } finally {
            firstRefresh.countDown();
        }
    }

    /** 幂等关闭后台调度和注册中心客户端，并唤醒仍在等待首次刷新的启动线程。 */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true))
            return;
        firstRefresh.countDown();
        scheduler.shutdownNow();
        try {
            client.close();
        } catch (Exception failure) {
            LOG.log(Level.WARNING, "Failed to close Kaer discovery client", failure);
        }
    }

    /** 每次成功刷新整体替换的快照，地址和本地集合均不可修改。 */
    private static final class Snapshot {
        /** 空快照，供首次刷新完成前读取，避免加锁和空指针判断。 */
        static final Snapshot EMPTY = new Snapshot(Collections.<InetSocketAddress>emptyList(),
                Collections.<InetSocketAddress>emptySet());

        /** 按注册中心返回顺序去重后的全部节点。 */
        final List<InetSocketAddress> addresses;
        /** 机房与 localZone 相同的本地节点。 */
        final Set<InetSocketAddress> localAddresses;

        private Snapshot(List<InetSocketAddress> addresses, Set<InetSocketAddress> localAddresses) {
            this.addresses = addresses;
            this.localAddresses = localAddresses;
        }

        /** 从发现结果构造不可变快照，过滤 null 节点并按地址去重。 */
        static Snapshot of(List<DiscoveredEndpoint> discovered, String localZone) {
            LinkedHashSet<InetSocketAddress> addresses = new LinkedHashSet<>();
            Set<InetSocketAddress> local = new HashSet<>();
            for (DiscoveredEndpoint endpoint : discovered) {
                if (endpoint == null)
                    continue;
                addresses.add(endpoint.address());
                if (!localZone.isEmpty() && !endpoint.zone().isEmpty()
                        && localZone.equals(endpoint.zone()))
                    local.add(endpoint.address());
            }
            return new Snapshot(Collections.unmodifiableList(new ArrayList<>(addresses)),
                    Collections.unmodifiableSet(local));
        }
    }
}
