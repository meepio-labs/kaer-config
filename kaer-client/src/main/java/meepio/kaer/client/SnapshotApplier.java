package meepio.kaer.client;

import java.util.Map;

/** 应用完整配置。首次装入及内容变化时调用，异常会中止本次快照切换。 */
@FunctionalInterface
public interface SnapshotApplier {
    void applySnapshot(Map<String, String> snapshot);
}
