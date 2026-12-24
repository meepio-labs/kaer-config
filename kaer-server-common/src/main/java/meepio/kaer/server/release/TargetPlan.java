package meepio.kaer.server.release;

import meepio.kaer.protocol.Wire;
import meepio.kaer.storage.model.TargetPlanRow;

import java.util.Collections;
import java.util.Set;

/**
 * 配置集当前生效计划的不可变内存视图。
 *
 * <p>一个计划对应一次数据库读取，包含稳定版本、候选版本、灰度覆盖规则、快照摘要和站点代次。
 * 同一配置集下的所有在线连接共享该对象，只在内存中计算各自的目标版本，不再重复访问数据库。</p>
 */
public final class TargetPlan {
    /** 授权工作空间，与配置集名称共同确定计划归属。 */
    public final String scope;
    /** 配置集标识。 */
    public final String dataSetId;
    /** 计划来源：DELIVERY 表示已冻结的交付计划，CONFIG 表示本地配置集计划。 */
    public final String source;
    /** 生效计划修订，写入通知目标供客户端去重和确认。 */
    public final long revision;
    /** 站点发布代次，主备切换后递增。 */
    public final long generation;
    /** 稳定内容版本。 */
    public final long stable;
    /** 候选内容版本；0 表示没有进行中的灰度发布。 */
    public final long candidate;
    /** 百分比灰度比例；0 表示按 IP 名单灰度。 */
    public final int percentage;
    /** 稳定版本快照摘要；快照缺失时为空。 */
    public final String stableDigest;
    /** 候选版本快照摘要；无候选或快照缺失时为空。 */
    public final String candidateDigest;
    /** IP 灰度名单，仅在候选版本存在且按 IP 灰度时非空。 */
    public final Set<String> grayIps;
    /** 配置集是否已撤销；撤销后目标固定为空内容墓碑。 */
    public final boolean revoked;

    /** 使用数据库读取的计划行和灰度 IP 构造不可变视图。 */
    public TargetPlan(String scope, String dataSetId, TargetPlanRow row, Set<String> grayIps) {
        this.scope = scope;
        this.dataSetId = dataSetId;
        this.source = row.source;
        this.revision = row.revision;
        this.generation = row.generation;
        this.stable = row.stable;
        this.candidate = row.candidate;
        this.percentage = row.percentage;
        this.stableDigest = row.stableDigest;
        this.candidateDigest = row.candidateDigest;
        this.revoked = row.revoked;
        this.grayIps = grayIps == null || grayIps.isEmpty()
                ? Collections.<String>emptySet()
                : Collections.unmodifiableSet(grayIps);
    }

    /** 复用与数据库查询完全一致的固定分桶算法，保证扩量前后已有实例的桶号稳定。 */
    public static int bucket(String scope, String dataSetId, String instance) {
        return Math.floorMod((scope + "/" + dataSetId + "/" + instance).hashCode(), 100);
    }

    /**
     * 按当前计划为某个实例计算应接收的目标。
     *
     * <p>候选版本仅在以下情况命中：候选版本存在，且实例固定桶号落入百分比范围，
     * 或百分比为 0 时客户端 IP 位于灰度名单内。命中的版本没有对应快照摘要时返回 null，
     * 与数据库按目标版本关联快照失败时不返回目标的行为保持一致。</p>
     */
    public Wire.Target target(String instance, String clientIp) {
        // 撤销目标没有正文，版本和摘要固定为空；仍携带计划修订供客户端比较与去重。
        if (revoked) {
            return Wire.Target.newBuilder()
                    .setDataSetId(dataSetId)
                    .setGeneration(generation)
                    .setRevision(revision)
                    .setVersion(0)
                    .setSha256("")
                    .setRevoked(true)
                    .build();
        }
        int bucket = bucket(scope, dataSetId, instance);
        boolean candidateHit = candidate > 0
                && (percentage > bucket || (percentage == 0 && clientIp != null && grayIps.contains(clientIp)));
        long version = candidateHit ? candidate : stable;
        String digest = candidateHit ? candidateDigest : stableDigest;
        if (digest == null) return null;
        return Wire.Target.newBuilder()
                .setDataSetId(dataSetId)
                .setGeneration(generation)
                .setRevision(revision)
                .setVersion(version)
                .setSha256(digest)
                .setRevoked(false)
                .build();
    }
}
