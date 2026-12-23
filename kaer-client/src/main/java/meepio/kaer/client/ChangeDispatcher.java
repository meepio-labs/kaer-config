package meepio.kaer.client;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * 按数据集串行派发快照通知。
 *
 * <p>每个数据集同时只有一个消费任务，任务会依次排空该数据集的队列，因此同一配置集内的
 * 基线、更新和注册边界始终保持顺序。工作线程数量固定且有限，避免大量配置集同时通知时
 * 创建无上限线程；单个数据集阻塞只会占用一个工作线程，不会阻塞全局监听线程。</p>
 */
final class ChangeDispatcher implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(ChangeDispatcher.class.getName());
    private static final int MAX_PENDING = 32;
    /** 关闭时等待在途监听器返回的最长时间，超时后强制中断避免应用关闭被永久卡住。 */
    private static final long CLOSE_WAIT_MILLIS = 1000L;
    private final Map<String, Deque<Delivery>> queues = new HashMap<>();
    private final ExecutorService workers;
    /** 调度器是否已关闭；关闭后拒绝新任务且不再启动新的数据集消费任务。 */
    private boolean closed;

    interface Handler {
        void deliver(String dataSetId, Map<String,String> before, Map<String,String> after, boolean initial, long version);
    }

    private final Handler handler;

    ChangeDispatcher(Handler handler) {
        this(handler, defaultWorkerCount());
    }

    /** 测试和嵌入式场景可显式指定固定工作线程数，线程数至少为 1。 */
    ChangeDispatcher(Handler handler, int workerCount) {
        if (workerCount < 1) throw new IllegalArgumentException("workerCount must be positive");
        this.handler = handler;
        final AtomicInteger threadNumber = new AtomicInteger();
        ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "kaer-listener-" + threadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        // 固定线程数保证高并发通知时资源可控；每个数据集独立排队，互不阻塞同一集内的顺序。
        this.workers = Executors.newFixedThreadPool(workerCount, factory);
    }

    /** 默认按 CPU 核数取 2~8 个通知线程，既避免单线程互相阻塞，也限制高负载下的线程总量。 */
    private static int defaultWorkerCount() {
        return Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors()));
    }

    /** 积压达到阈值后合并相邻快照，保留区间起止值和每次监听注册的顺序边界。 */
    synchronized void submit(String dataSetId, Map<String,String> before, Map<String,String> after, boolean initial, long version) {
        if (closed) return;
        Deque<Delivery> queue = queue(dataSetId);
        if (queue == null) return;
        Delivery tail = queue.peekLast();
        if (queue.size() >= MAX_PENDING && tail != null && tail.registration == null) {
            tail.after = after;
            tail.version = version;
        }
        else queue.addLast(new Delivery(before, after, initial, version, null));
    }

    /** 注册任务是顺序边界，队满时也不能跨越它合并，否则会向新订阅者重放旧变化。 */
    synchronized void register(String dataSetId, Runnable registration) {
        if (closed) return;
        Deque<Delivery> queue = queue(dataSetId);
        if (queue != null) queue.addLast(new Delivery(null, null, false, 0, registration));
    }

    private Deque<Delivery> queue(String dataSetId) {
        if (closed) return null;
        Deque<Delivery> queue = queues.get(dataSetId);
        if (queue == null) {
            queue = new ArrayDeque<>();
            queues.put(dataSetId, queue);
            workers.execute(() -> drain(dataSetId));
        }
        return queue;
    }

    private void drain(String dataSetId) {
        while (true) {
            Delivery next;
            synchronized (this) {
                Deque<Delivery> queue = queues.get(dataSetId);
                if (queue == null || queue.isEmpty()) {
                    queues.remove(dataSetId);
                    return;
                }
                next = queue.removeFirst();
            }
            // 注册边界和快照通知均按队列顺序执行；关闭只阻止新任务，不打断已经在途的回调。
            try {
                if (next.registration != null) next.registration.run();
                else handler.deliver(dataSetId, next.before, next.after, next.initial, next.version);
            } catch (RuntimeException failure) {
                // 通知处理器内部已经记录业务异常；这里兜底防止单个异常终止该数据集的后续排空。
                LOG.log(Level.WARNING, "Unexpected listener dispatch failure", failure);
            }
        }
    }

    /** 幂等关闭：拒绝新投递、丢弃未开始的排队任务并等待在途回调完成。 */
    @Override public void close() {
        synchronized (this) {
            if (closed) return;
            closed = true;
            queues.clear();
        }
        workers.shutdown();
        try {
            if (!workers.awaitTermination(CLOSE_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                workers.shutdownNow();
                workers.awaitTermination(CLOSE_WAIT_MILLIS, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException failure) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class Delivery {
        final Map<String,String> before;
        Map<String,String> after;
        final boolean initial;
        long version;
        final Runnable registration;
        Delivery(Map<String,String> before, Map<String,String> after, boolean initial, long version, Runnable registration) {
            this.registration = registration;
            this.version = version;
            this.before = before;
            this.after = after;
            this.initial = initial;
        }
    }
}
