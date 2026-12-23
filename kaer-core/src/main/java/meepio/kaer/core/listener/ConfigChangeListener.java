package meepio.kaer.core.listener;


/** 接收配置集的运行期变更事件。同一快照有多个键命中时调用一次。 */
public interface ConfigChangeListener {
    void onConfigChanged(KaerConfigChangedEvent event);
}
