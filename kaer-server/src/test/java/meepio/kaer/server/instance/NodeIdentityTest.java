package meepio.kaer.server.instance;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** 验证分发节点标识的显式配置校验和主机名缺省回退。 */
public class NodeIdentityTest {
    @Test
    public void trimsAndAcceptsExplicitNodeId() {
        NodeIdentity identity = new NodeIdentity("  distributor-a@prod:8081  ");

        assertEquals("distributor-a@prod:8081", identity.nodeId());
    }

    @Test
    public void rejectsInvalidOrOversizedNodeId() {
        assertInvalid("node with spaces");
        assertInvalid("node/name");
        assertInvalid(repeat('a', NodeIdentity.MAX_LENGTH + 1));
    }

    @Test
    public void fallsBackToNormalizedHostNameWhenMissing() {
        String first = new NodeIdentity("  ").nodeId();
        String second = new NodeIdentity("").nodeId();

        assertEquals(first, second);
        assertTrue(first.matches("[a-zA-Z0-9_.:@-]{1,128}"));
    }

    private static void assertInvalid(String value) {
        try {
            new NodeIdentity(value);
            fail("invalid node id must be rejected: " + value);
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("kaer.node.id"));
        }
    }

    private static String repeat(char value, int count) {
        StringBuilder result = new StringBuilder(count);
        for (int i = 0; i < count; i++) result.append(value);
        return result.toString();
    }
}
