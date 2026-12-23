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
}
