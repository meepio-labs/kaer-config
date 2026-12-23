package meepio.kaer.client;

/** 同一时刻的数据集诊断快照。版本 0 表示尚无相应进度。计数器随客户端实例重新开始。 */
public final class ConfigHealth {
    public enum LoadState { WAITING, TIMED_OUT, FAILED, CACHED, LOADED }
    public final LoadState loadState;
    public final boolean required;
    /** 当前安装目标仍在等待本集通知队列完成。 */
    public final boolean notificationPending;
    public final String connectionState, lastError, notifyError;
    public final long installedVersion, notifiedVersion, notifyFailedVersion;
    public final long loads, loadFailures, loadTimeouts, notificationFailures;

    ConfigHealth(LoadState state, boolean required, String connection, String error, long installed,
                 long notified, long failedVersion, String notifyError, long loads, long failures,
                 long timeouts, long notificationFailures, boolean notificationPending) {
        this.loadState = state;
        this.required = required;
        this.notificationPending = notificationPending;
        this.connectionState = connection;
        this.lastError = error;
        this.installedVersion = installed;
        this.notifiedVersion = notified;
        this.notifyFailedVersion = failedVersion;
        this.notifyError = notifyError;
        this.loads = loads;
        this.loadFailures = failures;
        this.loadTimeouts = timeouts;
        this.notificationFailures = notificationFailures;
    }

    /** 当前进程已安装过快照。断连或后续更新失败时仍可读取上次安装的快照。 */
    public boolean hasSnapshot() { return installedVersion > 0; }

    public boolean isHealthy() {
        return loadState == LoadState.LOADED && "CONNECTED".equals(connectionState)
                && !notificationPending && notifyError.isEmpty() && installedVersion == notifiedVersion;
    }
}
