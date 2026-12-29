package meepio.kaer.protocol;

import org.junit.Test;
import static org.junit.Assert.*;

/** 验证内容身份比较只依赖真正影响配置投递或正文一致性的字段。 */
public class TargetsTest {
    /** 构造带完整投递身份的目标，便于逐项替换要验证的字段。 */
    private static Wire.Target target(String dataSetId, long generation, long revision, long version, String sha256) {
        return Wire.Target.newBuilder()
                .setDataSetId(dataSetId)
                .setGeneration(generation)
                .setRevision(revision)
                .setVersion(version)
                .setSha256(sha256)
                .build();
    }

    /** 构造配置集撤销墓碑目标，固定无内容版本和空摘要。 */
    private static Wire.Target revoked(String dataSetId, long generation, long revision) {
        return Wire.Target.newBuilder()
                .setDataSetId(dataSetId)
                .setGeneration(generation)
                .setRevision(revision)
                .setVersion(0)
                .setSha256("")
                .setRevoked(true)
                .build();
    }

    /** 仅计划修订号变化不代表需要重新下发或拉取配置。 */
    @Test public void deliveryIdentityIgnoresRevision() {
        Wire.Target before = target("orders", 1, 5, 10, "digest-a");
        Wire.Target after = target("orders", 1, 6, 10, "digest-a");
        assertTrue(Targets.sameDelivery(before, after));
        assertTrue(Targets.sameDelivery(before, before));
        assertTrue(Targets.sameDelivery(null, null));
    }

    /** 配置集、站点代次、内容版本或摘要变化都必须视为新的投递目标。 */
    @Test public void deliveryIdentityDetectsEveryIdentityChange() {
        Wire.Target base = target("orders", 1, 5, 10, "digest-a");
        assertFalse(Targets.sameDelivery(base, target("payment", 1, 5, 10, "digest-a")));
        assertFalse(Targets.sameDelivery(base, target("orders", 2, 5, 10, "digest-a")));
        assertFalse(Targets.sameDelivery(base, target("orders", 1, 5, 11, "digest-a")));
        assertFalse(Targets.sameDelivery(base, target("orders", 1, 5, 10, "digest-b")));
        assertFalse(Targets.sameDelivery(base, null));
    }

    /** 同配置集且非空摘要一致时可复用已装入正文，版本和站点代次可不同。 */
    @Test public void sameContentUsesDataSetAndNonEmptyDigest() {
        Wire.Target installed = target("orders", 1, 5, 10, "digest-a");
        Wire.Target same = target("orders", 2, 9, 12, "digest-a");
        assertTrue(Targets.sameContent(installed, same));
        assertFalse(Targets.sameContent(installed, target("payment", 1, 5, 10, "digest-a")));
        assertFalse(Targets.sameContent(installed, target("orders", 1, 5, 10, "digest-b")));
        assertFalse(Targets.sameContent(target("orders", 1, 5, 10, ""), same));
        assertFalse(Targets.sameContent(null, same));
    }

    /** 撤销目标与普通目标、不同修订号的撤销目标都必须视为不同投递。 */
    @Test public void revokedTargetDeliveryUsesRevisionAsIdentity() {
        Wire.Target normal = target("orders", 1, 5, 10, "digest-a");
        Wire.Target first = revoked("orders", 1, 6);
        Wire.Target second = revoked("orders", 1, 7);
        assertTrue(Targets.isRevoked(first));
        assertFalse(Targets.isRevoked(normal));
        assertFalse(Targets.isRevoked(null));
        assertTrue(Targets.sameDelivery(first, revoked("orders", 1, 6)));
        assertFalse(Targets.sameDelivery(first, second));
        assertFalse(Targets.sameDelivery(normal, first));
        assertFalse(Targets.sameDelivery(first, normal));
        assertFalse(Targets.sameDelivery(first, revoked("orders", 2, 6)));
    }

    /** 撤销目标不携带可复用正文，即使两个目标的摘要都为空也不能视为相同内容。 */
    @Test public void revokedTargetsNeverShareSnapshotContent() {
        Wire.Target first = revoked("orders", 1, 6);
        Wire.Target second = revoked("orders", 1, 6);
        assertFalse(Targets.sameContent(first, second));
        assertFalse(Targets.sameContent(first, target("orders", 1, 6, 0, "")));
        assertFalse(Targets.sameContent(target("orders", 1, 6, 0, ""), first));
    }

    /** 重推令牌不属于配置投递身份，也不能被快照正文一致性判断当作内容变化。 */
    @Test public void notifyTokenDoesNotChangeDeliveryIdentityOrContent() {
        Wire.Target plain = target("orders", 1, 5, 10, "digest-a");
        Wire.Target retried = plain.toBuilder().setNotifyToken("retry-1").build();
        assertTrue(Targets.sameDelivery(plain, retried));
        assertTrue(Targets.sameContent(plain, retried));
        assertTrue(Targets.sameIdentity(plain, retried));
        assertFalse(Targets.sameIdentity(plain, target("orders", 1, 6, 10, "digest-a")));
        assertFalse(Targets.sameIdentity(retried, target("orders", 1, 5, 11, "digest-a")));
        assertFalse(Targets.sameIdentity(plain, null));
        assertTrue(Targets.sameIdentity(null, null));
    }
}
