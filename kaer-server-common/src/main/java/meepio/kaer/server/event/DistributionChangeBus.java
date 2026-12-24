package meepio.kaer.server.event;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 进程内分发变更事件总线。
 *
 * <p>发布方在事务提交后向本机总线发布事件，使一体化部署或同进程控制面与分发面无需等待数据库轮询；
 * 多节点部署时同时由 {@link DistributionEventSync} 异步转发给其它分发节点。监听器异常互相隔离，
 * 单个订阅失败不会影响其它订阅或发布事务。</p>
 */
@Component
public class DistributionChangeBus {
    /** 事件监听异常日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(DistributionChangeBus.class);

    /** 当前订阅变更事件的监听器；事件频率低，使用写时复制列表保证遍历安全。 */
    private final CopyOnWriteArrayList<Consumer<DistributionChangeEvent>> listeners = new CopyOnWriteArrayList<>();

    /** 注册事件监听器，重复注册同一引用会被忽略。 */
    public void subscribe(Consumer<DistributionChangeEvent> listener) {
        if (listener != null) listeners.addIfAbsent(listener);
    }

    /** 注销事件监听器，重复注销安全。 */
    public void unsubscribe(Consumer<DistributionChangeEvent> listener) {
        if (listener != null) listeners.remove(listener);
    }

    /** 同步通知本机全部监听器；单个监听器抛出运行时异常时只记录日志。 */
    public void publish(DistributionChangeEvent event) {
        if (event == null) return;
        for (Consumer<DistributionChangeEvent> listener : listeners) {
            try {
                listener.accept(event);
            } catch (RuntimeException e) {
                LOG.warn("distribution change listener failed", e);
            }
        }
    }
}
