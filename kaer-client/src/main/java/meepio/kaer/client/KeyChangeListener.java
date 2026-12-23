package meepio.kaer.client;

/** 接收一个键的新增、修改或删除。首次装入的键也会收到新增通知。 */
public interface KeyChangeListener {
    void onKeyChanged(KeyChanges change);
}
