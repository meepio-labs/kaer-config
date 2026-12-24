package meepio.kaer.server.instance;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ReportRetentionTest {
    @Test
    public void rejectsActivityWindowBelowHeartbeatSafetyFloor() {
        try {
            new ReportRetention(null, 29, 30);
            fail("activity window below 30 seconds must be rejected");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("kaer.instance-active-seconds"));
        }
    }

    @Test
    public void acceptsMinimumSafeActivityWindow() {
        ReportRetention retention = new ReportRetention(null, 30, 30);
        assertEquals(30, retention.activeSeconds());
    }

    @Test
    public void rejectsRetentionNotLongerThanActivityWindow() {
        try {
            new ReportRetention(null, 30, 0);
            fail("zero retention days must be rejected");
        } catch (IllegalArgumentException expected) {
        }
        try {
            new ReportRetention(null, 86400, 1);
            fail("retention must exceed activity window");
        } catch (IllegalArgumentException expected) {
        }
    }
}
