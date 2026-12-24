package meepio.kaer.storage.model;

/**
 * 数据库一次查询返回的配置集有效发布计划。
 *
 * <p>分发节点把该行缓存为不可变计划，再在内存中按实例所属桶和客户端 IP 计算目标版本，
 * 避免每个在线连接都重复查询计划、快照摘要和灰度 IP。</p>
 */
public class TargetPlanRow {
    /** 生效计划来源：DELIVERY 表示跨机房交付计划，CONFIG 表示本地 config_set 计划。 */
    public String source;
    /** 生效计划修订号，客户端用它与服务端通知去重及确认。 */
    public long revision;
    /** 当前稳定内容版本；灰度完成或首次发布后由该版本承接全部实例。 */
    public long stable;
    /** 当前候选内容版本；0 表示当前没有进行中的灰度发布。 */
    public long candidate;
    /** 百分比灰度覆盖范围，按实例固定分桶判断；0 表示使用指定 IP 名单灰度。 */
    public int percentage;
    /** 站点发布代次，主备切换后递增；目标一致性不匹配时拒绝旧连接拉取。 */
    public long generation;
    /** 稳定版本的原始内容摘要；快照缺失时为空，用于判断该目标是否可读取。 */
    public String stableDigest;
    /** 候选版本的原始内容摘要；没有灰度或候选快照缺失时为空。 */
    public String candidateDigest;
    /** 当前计划是否已撤销配置集；撤销时稳定与候选版本均为 0。 */
    public boolean revoked;
}
