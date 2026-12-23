package meepio.kaer.client;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

/** 每集仅在该集的通知线程操作。每个接收者只保留最近失败的调用，后续成功交付会替代它。 */
final class NotificationBatch {
    private static final Logger LOG = Logger.getLogger(NotificationBatch.class.getName());
    private final Map<Object, Failure> pending = new LinkedHashMap<>();
    long failures;

    void invoke(Object receiver, long version, Runnable callback) {
        try {
            callback.run();
            pending.remove(receiver);
        } catch (RuntimeException failure) {
            failures++;
            String error = failure.getClass().getSimpleName();
            pending.put(receiver, new Failure(version, callback, error.isEmpty() ? "RuntimeException" : error));
            LOG.log(Level.WARNING, "Configuration callback failed at version " + version, failure);
        }
    }

    void retry() {
        for (Object receiver : new ArrayList<>(pending.keySet())) {
            Failure failure = pending.get(receiver);
            invoke(receiver, failure.version, failure.callback);
        }
    }

    Failure firstFailure() {
        return pending.isEmpty() ? null : pending.values().iterator().next();
    }

    static final class Failure {
        final long version;
        final Runnable callback;
        final String error;
        Failure(long version, Runnable callback, String error) {
            this.version = version;
            this.callback = callback;
            this.error = error;
        }
    }
}
