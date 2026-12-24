package meepio.kaer.storage.model;

/** 一个配置集的发布计划，在发布事务内加锁读取并整体更新。 */
public class ReleasePlan {
    /** 最近追加的内容版本，回滚到旧内容也会分配新版本。 */
    public long latest;
    /** 未命中灰度分桶的实例应读取的稳定版本；零表示尚无稳定发布。 */
    public long stable;
    /** 当前灰度候选版本；为零表示没有进行中的灰度版本。 */
    public long candidate;
    /** 计划修订，每条成功的新命令递增，暂停或扩量也会推进。 */
    public long revision;
    /** 候选覆盖的百分比，桶号小于该值时命中。 */
    public int percentage;
    /** 暂停时禁止扩量，已命中的实例继续读取候选内容。 */
    public boolean paused;
    /** 配置集是否处于撤销状态；撤销后所有实例收到空配置墓碑。 */
    public boolean revoked;
}
