package meepio.kaer.client;

/** 同一时刻的数据集诊断快照。版本 0 表示尚无相应进度。计数器随客户端实例重新开始。 */
public final class ConfigHealth {
    public enum LoadState { WAITING, TIMED_OUT, FAILED, CACHED, LOADED, REVOKED }
    public final LoadState loadState;
    public final boolean required;
    /** 当前配置集是否已装入过快照或撤销状态，用于区分“未加载”和版本号为 0 的撤销状态。 */
    public final boolean installed;
    /** 当前是否处于服务端撤销状态；撤销后快照为空且没有正文版本。 */
    public final boolean revoked;
    /** 撤销状态是否已经完成业务通知；版本 0 无法单独表达通知进度。 */
    public final boolean notifiedRevoked;
    /** 当前安装目标仍在等待本集通知队列完成。 */
    public final boolean notificationPending;
    public final String connectionState, lastError, notifyError;
    public final long installedVersion, notifiedVersion, notifyFailedVersion;
    public final long loads, loadFailures, loadTimeouts, notificationFailures;

    ConfigHealth(LoadState state, boolean required, boolean installed, boolean revoked, boolean notifiedRevoked,
                 String connection, String error, long installedVersion,
                 long notified, long failedVersion, String notifyError, long loads, long failures,
                 long timeouts, long notificationFailures, boolean notificationPending) {
        this.loadState = state;
        this.required = required;
        this.installed = installed;
        this.revoked = revoked;
        this.notifiedRevoked = notifiedRevoked;
        this.notificationPending = notificationPending;
        this.connectionState = connection;
        this.lastError = error;
        this.installedVersion = installedVersion;
        this.notifiedVersion = notified;
        this.notifyFailedVersion = failedVersion;
        this.notifyError = notifyError;
        this.loads = loads;
        this.loadFailures = failures;
        this.loadTimeouts = timeouts;
        this.notificationFailures = notificationFailures;
    }

    /** 当前进程已安装过普通快照；撤销状态不持有配置正文，因此返回 false。 */
    public boolean hasSnapshot() { return installed && !revoked && installedVersion > 0; }

    /** 当前配置集是否已被服务端撤销。 */
    public boolean isRevoked() { return revoked; }

    public boolean isHealthy() {
        boolean stateReady = revoked ? loadState == LoadState.REVOKED : loadState == LoadState.LOADED;
        // 撤销目标版本为 0，必须用独立标记确认通知完成，避免与“从未安装”混淆。
        boolean notified = revoked ? notifiedRevoked : installed && installedVersion == notifiedVersion;
        return stateReady && notified && "CONNECTED".equals(connectionState)
                && !notificationPending && notifyError.isEmpty() && lastError.isEmpty();
    }
}
