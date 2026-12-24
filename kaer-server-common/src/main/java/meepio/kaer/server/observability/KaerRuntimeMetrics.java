package meepio.kaer.server.observability;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmCompilationMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmHeapPressureMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmInfoMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;

/**
 * 将 JVM 与进程级标准指标绑定到节点指标注册表。
 *
 * <p>这些指标不包含业务维度标签，所有节点可复用同一套 Prometheus 抓取和告警规则。
 * JVM GC 与堆压力监听器会注册到平台 MXBean，需要在应用关闭时解除，
 * 因此实现 {@link AutoCloseable} 并由 Spring 容器负责销毁。</p>
 */
public final class KaerRuntimeMetrics implements AutoCloseable {
    /** JVM 垃圾回收次数、暂停时间和回收后内存等指标。 */
    private final JvmGcMetrics gcMetrics = new JvmGcMetrics();
    /** JVM 堆使用率与 GC 后长期存活对象占比等指标。 */
    private final JvmHeapPressureMetrics heapPressureMetrics = new JvmHeapPressureMetrics();

    /**
     * 把类加载、编译、GC、堆内存、线程、CPU 与进程运行时长指标绑定到指定注册表。
     */
    public void bindTo(MeterRegistry registry) {
        new ClassLoaderMetrics().bindTo(registry);
        new JvmCompilationMetrics().bindTo(registry);
        gcMetrics.bindTo(registry);
        heapPressureMetrics.bindTo(registry);
        new JvmInfoMetrics().bindTo(registry);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        new UptimeMetrics().bindTo(registry);
    }

    /** 解除 JVM 通知监听器，避免应用上下文关闭后继续持有注册表引用。 */
    @Override
    public void close() {
        gcMetrics.close();
        heapPressureMetrics.close();
    }
}
