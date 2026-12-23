package meepio.kaer.client;

import meepio.kaer.core.binding.ValueBinding;
import meepio.kaer.core.annotation.KaerJsonValue;
import meepio.kaer.core.annotation.KaerValue;
import meepio.kaer.core.annotation.KaerListener;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import meepio.kaer.core.listener.KaerListenerRegistry;
import java.lang.reflect.*;
import java.util.*;
import java.util.logging.Logger;
import java.util.concurrent.*;

/** 纯 Java 对象的显式绑定表。启动前扫描，启动后仅由 SDK 串行应用线程访问。 */
final class ObjectBindings implements AutoCloseable {
    private final Map<String, ThreadPoolExecutor> executors = new HashMap<>();
    private boolean closed;
    private static final Logger LOG = Logger.getLogger(ObjectBindings.class.getName());
    private final Map<String,List<Entry>> byDataSetId = new HashMap<>();
    private final Set<Object> registered = Collections.newSetFromMap(new IdentityHashMap<>());

    final KaerListenerRegistry listeners = new KaerListenerRegistry();

    /** 先验证全部成员，再加入索引，避免某个成员出错留下半份登记。 */
    void register(Object target, Set<String> subscriptions) {
        Objects.requireNonNull(target, "target");
        if (registered.contains(target)) throw new IllegalArgumentException("Object already bound");
        List<Entry> entries = new ArrayList<>();
        List<Runnable> pendingListeners = new ArrayList<>();
        List<Method> derived = new ArrayList<>();
        for (Class<?> type = target.getClass(); type != Object.class; type = type.getSuperclass()) {
            for (Field field : type.getDeclaredFields()) collect(target, field, subscriptions, entries);
            Method[] methods = type.getDeclaredMethods();
            for (Method method : methods) {
                if (!method.isBridge() && !method.isSynthetic() && !overridden(method, derived)) {
                    collect(target, method, subscriptions, entries);
                    KaerListener annotation = method.getAnnotation(KaerListener.class);
                    if (annotation != null) {
                        if (!subscriptions.contains(annotation.dataSetId())) throw new IllegalArgumentException("Unknown set " + annotation.dataSetId());
                        if (Modifier.isStatic(method.getModifiers()) || method.getParameterCount() > 1
                                || (method.getParameterCount() == 1 && method.getParameterTypes()[0] != KaerConfigChangedEvent.class))
                            throw new IllegalArgumentException("Invalid @KaerListener method: " + method);
                        method.setAccessible(true);
                        pendingListeners.add(() -> listeners.register(annotation.dataSetId(), annotation.keys(), event -> {
                            try {
                                if (method.getParameterCount() == 0) method.invoke(target);
                                else method.invoke(target, event);
                            } catch (ReflectiveOperationException failure) {
                                throw new IllegalStateException("Cannot invoke " + method, failure);
                            }
                        }));
                    }
                }
            }
            // 保留编译器生成的桥接方法，以识别泛型父类中被覆盖的方法。
            Collections.addAll(derived, methods);
        }
        if (entries.isEmpty() && pendingListeners.isEmpty()) throw new IllegalArgumentException("No Kaer annotations on " + target.getClass());
        for (Entry entry : entries) byDataSetId.computeIfAbsent(entry.dataSetId, ignored -> new ArrayList<>()).add(entry);
        pendingListeners.forEach(Runnable::run);
        registered.add(target);
    }

    private static boolean overridden(Method method, List<Method> derived) {
        int access = method.getModifiers();
        if (Modifier.isPrivate(access) || Modifier.isStatic(access)) return false;
        for (Method child : derived) {
            if (Modifier.isPrivate(child.getModifiers()) || Modifier.isStatic(child.getModifiers())) continue;
            if (method.getName().equals(child.getName()) && Arrays.equals(method.getParameterTypes(), child.getParameterTypes())
                    && (Modifier.isPublic(access) || Modifier.isProtected(access)
                    || Objects.equals(method.getDeclaringClass().getPackage(), child.getDeclaringClass().getPackage()))) return true;
        }
        return false;
    }

    private static void collect(Object target, AccessibleObject member, Set<String> dataSetIds, List<Entry> entries) {
        KaerValue value = member.getAnnotation(KaerValue.class);
        KaerJsonValue json = member.getAnnotation(KaerJsonValue.class);
        if (value == null && json == null) return;
        if (value != null && json != null) throw new IllegalArgumentException("Conflicting Kaer annotations on " + member);
        String dataSetId = value == null ? json.dataSetId() : value.dataSetId();
        if (!dataSetIds.contains(dataSetId)) throw new IllegalArgumentException("Subscribe before binding set " + dataSetId);
        String key = value == null ? json.key() : value.key();
        String fallback = value == null ? json.defaultValue() : value.defaultValue();
        ValueBinding binding = new ValueBinding(member, key, fallback, value == null ? KaerJson::read : KaerJson::convertText);
        entries.add(new Entry(target, dataSetId, key, binding));
    }

    /** 每个有绑定的数据集串行写入对象。超时的 setter 会收到中断，后续写入不能越过它。 */
    private synchronized ThreadPoolExecutor executor(String id) {
        if (closed) throw new IllegalStateException("Kaer bindings closed");
        return executors.computeIfAbsent(id, unused -> new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1), runnable -> {
                    Thread thread = new Thread(runnable, "kaer-binding-" + id);
                    thread.setDaemon(true);
                    return thread;
                }));
    }

    /** 初次写入失败传给启动方，运行时失败传给通知队列。绑定方法只应执行内存转换和赋值。 */
    void apply(String dataSetId, Map<String,String> snapshot, boolean initial, long timeoutMillis) {
        if (!byDataSetId.containsKey(dataSetId)) return;
        ThreadPoolExecutor worker = executor(dataSetId);
        Future<?> work = worker.submit(() -> write(dataSetId, snapshot, initial));
        try {
            work.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Binding timed out for " + dataSetId, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Binding interrupted for " + dataSetId, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Binding failed for " + dataSetId, e.getCause());
        } finally {
            if (!work.isDone()) {
                work.cancel(true);
                worker.purge();
            }
        }
    }

    @Override public synchronized void close() {
        closed = true;
        for (ThreadPoolExecutor worker : executors.values()) worker.shutdownNow();
    }

    /** 首次装入时缺值或类型错误使启动失败。运行期保留转换失败字段的旧值，并继续刷新其他成员。 */
    private void write(String dataSetId, Map<String,String> snapshot, boolean initial) {
        IllegalStateException error = null;
        for (Entry entry : byDataSetId.getOrDefault(dataSetId, Collections.emptyList())) {
            if (Thread.currentThread().isInterrupted()) throw new IllegalStateException("Binding interrupted");
            // ValueBinding 按最后成功写入的文本去重，失败字段在下次交付时仍可恢复。
            try {
                entry.binding.update(entry.target, snapshot.get(entry.key));
            } catch (Exception failure) {
                String message = "Cannot bind " + dataSetId + "/" + entry.key;
                if (initial) throw new IllegalStateException(message, failure);
                error = new IllegalStateException(message, failure);
                LOG.warning(message + " (" + failure.getClass().getSimpleName() + ")");
            }
        }
        if (error != null) throw error;
    }

    /** 显式登记对象的生命周期由客户端持有，成员的文本去重及反射写入由共享绑定器负责。 */
    private static final class Entry {
        final Object target;
        final String dataSetId, key;
        final ValueBinding binding;

        Entry(Object target, String dataSetId, String key, ValueBinding binding) {
            this.target = target;
            this.dataSetId = dataSetId;
            this.key = key;
            this.binding = binding;
        }
    }
}
