package meepio.kaer.client;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** 同一数据集由一个任务顺序派发。持续阻塞的监听器仅占用自己数据集的工作线程。 */
final class ChangeDispatcher implements AutoCloseable {
    private static final int MAX_PENDING = 32;
    private final Map<String, Deque<Delivery>> queues = new HashMap<>();
    private final ExecutorService workers = Executors.newCachedThreadPool(r -> {
        Thread thread = new Thread(r, "kaer-listener");
        thread.setDaemon(true);
        return thread;
    });

    interface Handler {
        void deliver(String dataSetId, Map<String,String> before, Map<String,String> after, boolean initial, long version);
    }

    private final Handler handler;

    ChangeDispatcher(Handler handler) {
        this.handler = handler;
    }

    /** 积压达到阈值后合并相邻快照，保留区间起止值和每次监听注册的顺序边界。 */
    synchronized void submit(String dataSetId, Map<String,String> before, Map<String,String> after, boolean initial, long version) {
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
        Deque<Delivery> queue = queue(dataSetId);
        if (queue != null) queue.addLast(new Delivery(null, null, false, 0, registration));
    }

    private Deque<Delivery> queue(String dataSetId) {
        if (workers.isShutdown()) return null;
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
            if (next.registration != null) next.registration.run();
            else handler.deliver(dataSetId, next.before, next.after, next.initial, next.version);
        }
    }

    @Override public synchronized void close() {
        queues.clear();
        workers.shutdownNow();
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
