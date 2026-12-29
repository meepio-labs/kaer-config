package meepio.kaer.protocol;

import java.util.Objects;

/**
 * 配置目标身份比较工具。
 *
 * <p>计划修订号 revision 只表示控制面计划发生过变化，并不必然改变某个实例应接收的配置内容。
 * 分发侧据此判断是否需要重复下发目标，客户端据此判断是否必须重新拉取整集快照。</p>
 */
public final class Targets {
    /**
     * 判断两个目标是否表示同一份需要投递给实例的配置。
     *
     * <p>比较配置集、站点代次、内容版本和内容摘要，忽略仅用于控制面变更排序的 revision。
     * 只要任一投递身份字段变化，服务端就应重新发送目标，让客户端重新评估所需内容。</p>
     */
    public static boolean sameDelivery(Wire.Target left, Wire.Target right) {
        if (left == right) return true;
        if (left == null || right == null) return false;
        if (!Objects.equals(left.getDataSetId(), right.getDataSetId())
                || left.getGeneration() != right.getGeneration()
                || left.getRevoked() != right.getRevoked()) return false;
        // 撤销目标没有内容版本和摘要，修订号是唯一能区分不同墓碑投递的字段。
        if (left.getRevoked()) return left.getRevision() == right.getRevision();
        return left.getVersion() == right.getVersion()
                && Objects.equals(left.getSha256(), right.getSha256());
    }

    /**
     * 判断两个目标是否指向完全相同的配置正文。
     *
     * <p>只有配置集相同且非空 SHA-256 摘要相等时才视为同一内容。空摘要不能作为可复用的内容标识，
     * 否则缺失摘要的异常目标会绕过完整性校验。</p>
     */
    public static boolean sameContent(Wire.Target left, Wire.Target right) {
        if (left == null || right == null) return false;
        // 撤销目标没有配置正文，不能因为摘要都为空或摘要相同而被当作可复用快照。
        if (left.getRevoked() || right.getRevoked()) return false;
        if (!Objects.equals(left.getDataSetId(), right.getDataSetId())) return false;
        String digest = left.getSha256();
        return !digest.isEmpty() && digest.equals(right.getSha256());
    }

    /** 判断目标是否为配置集撤销墓碑。撤销后客户端不得再按该目标拉取正文。 */
    public static boolean isRevoked(Wire.Target target) {
        return target != null && target.getRevoked();
    }

    /**
     * 判断两个目标除 {@code notify_token} 外是否完全一致。
     *
     * <p>手动重推只改变 notify_token，配置身份、计划修订和内容摘要必须保持不变；
     * 快照拉取校验也用此方法忽略重推令牌，避免快照响应与请求目标因令牌差异被误判。</p>
     */
    public static boolean sameIdentity(Wire.Target left, Wire.Target right) {
        if (left == right) return true;
        if (left == null || right == null) return false;
        return left.toBuilder().clearNotifyToken().build()
                .equals(right.toBuilder().clearNotifyToken().build());
    }

    private Targets() {}
}
