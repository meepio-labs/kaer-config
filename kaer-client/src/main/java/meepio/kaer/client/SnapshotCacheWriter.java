package meepio.kaer.client;

import meepio.kaer.protocol.Wire;
import java.io.IOException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * 异步持久化本地快照和撤销墓碑。
 *
 * <p>Watch 事件线程只提交不可变操作，不执行文件 I/O。所有持久化在独立单线程执行器内串行完成；
 * 同一配置集尚未开始的写入合并为最新目标，避免慢磁盘阻塞目标判定以及旧目标覆盖新目标。</p>
 */
final class SnapshotCacheWriter implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(SnapshotCacheWriter.class.getName());
    /** 关闭时等待已接受写入完成的最长时间，超时后放弃未开始任务，避免应用关闭被故障磁盘永久卡住。 */
    private static final long CLOSE_WAIT_MILLIS = 2000L;

    interface Store {
        void save(String dataSetId, Wire.Snapshot snapshot) throws IOException;

        void revoke(String dataSetId, Wire.Target target) throws IOException;
    }

    /** 持久化结果回调；只有该配置集没有更新的待写目标时才会触发。 */
    interface Completion {
        void finished(String dataSetId, Wire.Target target, IOException failure);
    }

    private interface Operation {
        void run() throws IOException;
    }

    private static final class Pending {
        final String dataSetId;
        final Wire.Target target;
        final Operation operation;
        final Completion completion;

        Pending(String dataSetId, Wire.Target target, Operation operation, Completion completion) {
            this.dataSetId = dataSetId;
            this.target = target;
            this.operation = operation;
            this.completion = completion;
        }
    }

    private final Store store;
    private final ExecutorService worker;
    private final Map<String, Pending> pending = new LinkedHashMap<>();
    /** 每个配置集已经接受的最新目标；更新目标到来后，更旧目标不得再写入缓存。 */
    private final Map<String, Wire.Target> latestTargets = new LinkedHashMap<>();
    private boolean draining;
    private boolean accepting = true;
    private boolean forceStopped;

    SnapshotCacheWriter(Store store) {
        this.store = store;
        this.worker = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "kaer-cache");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** 提交普通快照写入；同一配置集尚未开始的旧快照会被替换为最新快照。 */
    boolean save(String dataSetId, Wire.Snapshot snapshot, Completion completion) {
        return enqueue(dataSetId, snapshot.getTarget(),
                () -> store.save(dataSetId, snapshot), completion);
    }

    /** 提交撤销墓碑写入；墓碑与普通快照按目标代次、修订和撤销优先级共同排序。 */
    boolean revoke(String dataSetId, Wire.Target target, Completion completion) {
        return enqueue(dataSetId, target, () -> store.revoke(dataSetId, target), completion);
    }

    private synchronized boolean enqueue(String dataSetId, Wire.Target target,
                                         Operation operation, Completion completion) {
        if (!accepting || forceStopped) return false;
        Pending queued = pending.get(dataSetId);
        if (queued != null && SnapshotCache.compareTarget(target, queued.target) <= 0) return false;
        Wire.Target latest = latestTargets.get(dataSetId);
        if (latest != null && SnapshotCache.compareTarget(target, latest) < 0) return false;
        // 同目标重试允许进入队列，例如上一次墓碑写入失败后再次收到相同撤销目标。
        if (queued != null) pending.remove(dataSetId);
        pending.put(dataSetId, new Pending(dataSetId, target, operation, completion));
        latestTargets.put(dataSetId, target);
        if (!draining) {
            draining = true;
            try {
                worker.execute(this::drain);
            } catch (RejectedExecutionException failure) {
                draining = false;
                pending.clear();
                return false;
            }
        }
        return true;
    }

    /** 单线程按提交顺序消费；执行新任务前检查同配置集是否已有更新目标，避免重复持久化旧状态。 */
    private void drain() {
        while (true) {
            Pending next;
            synchronized (this) {
                if (forceStopped || pending.isEmpty()) {
                    draining = false;
                    return;
                }
                Iterator<Map.Entry<String, Pending>> iterator = pending.entrySet().iterator();
                next = iterator.next().getValue();
                iterator.remove();
            }

            IOException failure = null;
            try {
                next.operation.run();
            } catch (IOException e) {
                failure = e;
            } catch (RuntimeException e) {
                failure = new IOException("Unexpected local cache failure", e);
            }

            boolean current;
            synchronized (this) {
                current = !forceStopped && !pending.containsKey(next.dataSetId);
            }
            if (!current) continue;
            if (next.completion != null) {
                next.completion.finished(next.dataSetId, next.target, failure);
            } else if (failure != null) {
                LOG.warning("Cache write failed for " + next.dataSetId
                        + ": " + failure.getClass().getSimpleName());
            }
        }
    }

    /** 拒绝新写入并等待已接受任务有序完成；超时后丢弃未开始任务。重复调用安全。 */
    @Override public void close() {
        synchronized (this) {
            if (!accepting && worker.isShutdown()) return;
            accepting = false;
        }
        worker.shutdown();
        try {
            if (worker.awaitTermination(CLOSE_WAIT_MILLIS, TimeUnit.MILLISECONDS)) return;
            synchronized (this) {
                forceStopped = true;
                pending.clear();
            }
            worker.shutdownNow();
            worker.awaitTermination(CLOSE_WAIT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException failure) {
            synchronized (this) {
                forceStopped = true;
                pending.clear();
            }
            worker.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
