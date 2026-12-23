package meepio.kaer.spring;

import meepio.kaer.core.listener.KaerConfigChangedEvent;
import meepio.kaer.spring.binding.BindingRegistry;
import meepio.kaer.spring.binding.SpringKaerListeners;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.event.ContextRefreshedEvent;

/** 同步桥接 SDK 每集的有序通知线程和当前 Spring 容器。排队与积压合并由 SDK 负责。 */
final class KaerRefreshBridge {
    private static final Log LOG = LogFactory.getLog(KaerRefreshBridge.class);
    private static final long CLOSE_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(5);

    /** 仅记录已经取得容器、尚未结束投递的线程，用于关闭等待及识别回调内关闭。 */
    private final Set<Thread> inFlight = new HashSet<>();
    private ConfigurableApplicationContext ready;
    private volatile boolean closed;
    private long closeDeadline;

    void attach(ConfigurableApplicationContext context) {
        context.addApplicationListener((ContextRefreshedEvent event) -> {
            if (event.getApplicationContext() != context) return;
            synchronized (this) {
                if (closed) return;
                ready = context;
                notifyAll();
            }
        });
    }

    /** 只在当前上下文完成刷新后进入业务代码。等待和登记共用锁，业务回调在锁外执行。 */
    void deliver(KaerConfigChangedEvent event) {
        ConfigurableApplicationContext context;
        synchronized (this) {
            while (ready == null && !closed) {
                try {
                    wait();
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Spring refresh interrupted", failure);
                }
            }
            ensureOpen();
            context = ready;
            inFlight.add(Thread.currentThread());
        }
        try {
            context.getBean(BindingRegistry.class).refresh(event.getDataSetId(), event.getKeys());
            ensureOpen();
            // 绑定成功后才开放两类业务通知；Kaer 监听方法失败时仍交付独立的 Spring 事件。
            RuntimeException listenerFailure = null;
            try {
                context.getBean(SpringKaerListeners.class).publish(event);
            } catch (RuntimeException failure) {
                listenerFailure = failure;
            }
            ensureOpen();
            try {
                context.publishEvent(new meepio.kaer.spring.KaerConfigChangedEvent(context, event));
            } catch (RuntimeException failure) {
                if (listenerFailure == null) throw failure;
                if (listenerFailure != failure) listenerFailure.addSuppressed(failure);
            }
            if (listenerFailure != null) throw listenerFailure;
        } finally {
            synchronized (this) {
                inFlight.remove(Thread.currentThread());
                notifyAll();
            }
        }
    }

    private void ensureOpen() {
        if (closed) throw new CancellationException("Spring refresh bridge is closed");
    }

    /** 拒收并唤醒启动期等待者。多个关闭入口共用截止时间；业务回调触发关闭时避免等待自身。 */
    synchronized void close() {
        if (!closed) {
            closed = true;
            ready = null;
            closeDeadline = System.nanoTime() + CLOSE_TIMEOUT_NANOS;
            notifyAll();
        }
        if (inFlight.contains(Thread.currentThread())) return;
        while (!inFlight.isEmpty()) {
            long remaining = closeDeadline - System.nanoTime();
            if (remaining <= 0) {
                LOG.warn("Spring refresh shutdown timed out with " + inFlight.size() + " delivery thread(s) still active");
                return;
            }
            try {
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
