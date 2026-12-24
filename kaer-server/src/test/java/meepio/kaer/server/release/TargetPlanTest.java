package meepio.kaer.server.release;

import meepio.kaer.protocol.Wire;
import meepio.kaer.storage.model.TargetPlanRow;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import org.junit.Test;
import static org.junit.Assert.*;

/** 验证分发计划在内存中计算目标时与数据库目标查询保持相同的灰度语义。 */
public class TargetPlanTest {
    /** 构造一条带稳定版、候选版和摘要的计划行，便于各用例按需覆盖灰度参数。 */
    private static TargetPlanRow row() {
        TargetPlanRow row = new TargetPlanRow();
        row.source = "CONFIG";
        row.revision = 3;
        row.stable = 10;
        row.candidate = 12;
        row.percentage = 0;
        row.generation = 2;
        row.stableDigest = "stable-digest";
        row.candidateDigest = "candidate-digest";
        return row;
    }

    /** 百分比灰度按稳定分桶命中候选版，未命中实例继续读取稳定版。 */
    @Test public void percentageGrayUsesStableBucket() {
        TargetPlanRow row = row();
        row.percentage = 50;
        TargetPlan plan = new TargetPlan("a/orders/prod", "orders", row, Collections.emptySet());
        String hit = null, miss = null;
        for (int i = 0; i < 100 && (hit == null || miss == null); i++) {
            String instance = "instance-" + i;
            int bucket = TargetPlan.bucket("a/orders/prod", "orders", instance);
            assertTrue(bucket >= 0 && bucket < 100);
            if (bucket < 50) hit = instance; else if (miss == null) miss = instance;
        }
        assertNotNull(hit);
        assertNotNull(miss);
        Wire.Target candidate = plan.target(hit, "127.0.0.1");
        assertEquals(12L, candidate.getVersion());
        assertEquals("candidate-digest", candidate.getSha256());
        assertEquals(2L, candidate.getGeneration());
        assertEquals(3L, candidate.getRevision());
        Wire.Target stable = plan.target(miss, "127.0.0.1");
        assertEquals(10L, stable.getVersion());
        assertEquals("stable-digest", stable.getSha256());
    }

    /** 比例为 0 时按客户端 IP 名单命中候选版，名单外 IP 继续读取稳定版。 */
    @Test public void ipGrayOnlyMatchesListedAddress() {
        TargetPlanRow row = row();
        Set<String> ips = new HashSet<>();
        ips.add("127.0.0.1");
        TargetPlan plan = new TargetPlan("a/orders/prod", "orders", row, ips);
        assertEquals(12L, plan.target("any-instance", "127.0.0.1").getVersion());
        assertEquals(10L, plan.target("any-instance", "127.0.0.2").getVersion());
    }

    /** 选中版本的快照摘要缺失时返回 null，避免下发无法拉取正文的目标。 */
    @Test public void missingDigestProducesNoTarget() {
        TargetPlanRow row = row();
        row.percentage = 100;
        row.candidateDigest = null;
        TargetPlan plan = new TargetPlan("a/orders/prod", "orders", row, Collections.emptySet());
        assertNull(plan.target("instance", "127.0.0.1"));
    }

    /** 撤销计划覆盖稳定版和灰度版，对所有实例和 IP 都返回无正文的版本 0 墓碑。 */
    @Test public void revokedPlanAlwaysProducesTombstoneTarget() {
        TargetPlanRow row = row();
        row.percentage = 50;
        row.revoked = true;
        TargetPlan plan = new TargetPlan("a/orders/prod", "orders", row, Collections.singleton("127.0.0.1"));
        Wire.Target target = plan.target("instance-1", "127.0.0.1");
        assertNotNull(target);
        assertTrue(target.getRevoked());
        assertEquals(0L, target.getVersion());
        assertEquals("", target.getSha256());
        assertEquals(3L, target.getRevision());
        assertEquals(2L, target.getGeneration());
        assertEquals("orders", target.getDataSetId());
        assertEquals(target, plan.target("another-instance", "127.0.0.2"));
    }
}
