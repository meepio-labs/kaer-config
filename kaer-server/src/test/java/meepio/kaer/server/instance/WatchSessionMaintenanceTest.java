package meepio.kaer.server.instance;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import meepio.kaer.server.observability.KaerMetrics;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/** 验证 Watch 会话目录的异常扫描、保留期清理和失败指标。 */
public class WatchSessionMaintenanceTest {
    private static final WatchSessionSettings SETTINGS = new WatchSessionSettings(60, 30);

    @Test
    public void scanStaleRecordsActualTransitions() {
        Fixture fixture = new Fixture();
        fixture.sessions.stale = 3;

        fixture.maintenance().scanStale();

        assertEquals(60, fixture.sessions.activeSeconds);
        assertEquals(3.0, fixture.count("kaer.watch.session.scan.stale"), 0.0);
        assertEquals(0.0, fixture.count("kaer.watch.session.scan.failures"), 0.0);
    }

    @Test
    public void scanStaleRecordsFailureWithoutPropagatingToScheduler() {
        Fixture fixture = new Fixture();
        fixture.sessions.failure = new IllegalStateException("database unavailable");

        fixture.maintenance().scanStale();

        assertEquals(0.0, fixture.count("kaer.watch.session.scan.stale"), 0.0);
        assertEquals(1.0, fixture.count("kaer.watch.session.scan.failures"), 0.0);
    }

    @Test
    public void cleanExpiredRecordsPurgedRows() {
        Fixture fixture = new Fixture();
        fixture.sessions.purged = 7;

        fixture.maintenance().cleanExpired();

        assertEquals(30, fixture.sessions.retentionDays);
        assertEquals(7.0, fixture.count("kaer.watch.session.cleanup.purged"), 0.0);
        assertEquals(0.0, fixture.count("kaer.watch.session.cleanup.failures"), 0.0);
    }

    @Test
    public void cleanExpiredRecordsFailureWithoutPropagatingToScheduler() {
        Fixture fixture = new Fixture();
        fixture.sessions.failure = new IllegalStateException("database unavailable");

        fixture.maintenance().cleanExpired();

        assertEquals(0.0, fixture.count("kaer.watch.session.cleanup.purged"), 0.0);
        assertEquals(1.0, fixture.count("kaer.watch.session.cleanup.failures"), 0.0);
    }

    @Test
    public void rejectsUnsafeActiveWindowAndRetentionConfiguration() {
        try {
            new WatchSessionSettings(WatchSessionSettings.MIN_ACTIVE_SECONDS - 1, 30);
            fail("active window below safety floor must be rejected");
        } catch (IllegalArgumentException expected) {
            assertEquals(true, expected.getMessage().contains("active-seconds"));
        }
        try {
            new WatchSessionSettings(90, 0);
            fail("non-positive retention must be rejected");
        } catch (IllegalArgumentException expected) {
            assertEquals(true, expected.getMessage().contains("retention-days"));
        }
    }

    private static final class Fixture {
        final SimpleMeterRegistry registry = new SimpleMeterRegistry();
        final KaerMetrics metrics = new KaerMetrics(registry);
        final RecordingSessions sessions = new RecordingSessions();

        WatchSessionMaintenance maintenance() {
            return new WatchSessionMaintenance(sessions, SETTINGS, metrics);
        }

        double count(String name) {
            return registry.get(name).counter().count();
        }
    }

    private static final class RecordingSessions extends WatchSessionService {
        int stale;
        int purged;
        int activeSeconds;
        int retentionDays;
        RuntimeException failure;

        RecordingSessions() {
            super(null);
        }

        @Override
        public int closeStale(int activeSeconds) {
            this.activeSeconds = activeSeconds;
            if (failure != null) throw failure;
            return stale;
        }

        @Override
        public int purgeClosed(int days) {
            this.retentionDays = days;
            if (failure != null) throw failure;
            return purged;
        }
    }
}
