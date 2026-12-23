package meepio.kaer.core.listener;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

/** 每个客户端或 Spring 上下文独享的业务监听表。一个方法匹配多个变化键也只执行一次。 */
public final class KaerListenerRegistry {
    private static final Logger LOG = Logger.getLogger(KaerListenerRegistry.class.getName());
    private final List<Subscription> listeners = new CopyOnWriteArrayList<>();

    /** 保存配置集和关注键。每次发布使用同一条规则筛选接收通知的方法。 */
    public void register(String dataSetId, String[] keys, ConfigChangeListener listener) {
        listeners.add(new Subscription(dataSetId, keys, listener));
    }

    private static final class Subscription {
        private final String dataSetId;
        private final Set<String> watchedKeys;
        private final ConfigChangeListener listener;

        Subscription(String dataSetId, String[] keys, ConfigChangeListener listener) {
            if (dataSetId == null || dataSetId.trim().isEmpty())
                throw new IllegalArgumentException("dataSetId is required");
            this.dataSetId = dataSetId;
            this.watchedKeys = new HashSet<>(Arrays.asList(keys));
            this.listener = java.util.Objects.requireNonNull(listener);
        }

        private KaerConfigChangedEvent pending;
        private KaerConfigChangedEvent delivered;

        /** 当外层重试同一批事件时跳过已成功的方法。后续无关变更也能恢复此前匹配失败的方法。 */
        synchronized void deliver(KaerConfigChangedEvent event) {
            if (!dataSetId.equals(event.getDataSetId())) return;
            if (matches(event) && delivered != event) pending = event;
            if (pending == null) return;
            listener.onConfigChanged(pending);
            delivered = pending;
            pending = null;
        }

        boolean matches(KaerConfigChangedEvent event) {
            return dataSetId.equals(event.getDataSetId())
                    && (watchedKeys.isEmpty() || !Collections.disjoint(watchedKeys, event.getKeys()));
        }
    }

    /** 同步通知各个业务方法。单个方法失败只记录异常，后续方法继续接收同一份不可变事件。 */
    public void publish(KaerConfigChangedEvent event) {
        if (event.getKeys().isEmpty()) return;
        RuntimeException error = null;
        for (Subscription subscription : listeners) {
            try {
                subscription.deliver(event);
            } catch (RuntimeException failure) {
                error = failure;
                LOG.log(Level.WARNING, "Listener failed for " + event.getDataSetId(), failure);
            }
        }
        if (error != null) throw error;
    }
}
