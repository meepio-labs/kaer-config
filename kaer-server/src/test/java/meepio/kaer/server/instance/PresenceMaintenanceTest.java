package meepio.kaer.server.instance;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import meepio.kaer.server.observability.KaerMetrics;
import meepio.kaer.storage.mapper.PresenceMapper;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class PresenceMaintenanceTest {
    private static final String SCOPE = "a/orders/prod";
    private static final String DATA_SET_ID = "orders";

    private static final class Fixture {
        final Deque<String> addresses = new ArrayDeque<>();
        final int[] calls = new int[1];
        final int[] lastLimit = new int[1];
        boolean fail;
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        KaerMetrics metrics = new KaerMetrics(registry);
        RecordingPresence presence = new RecordingPresence();

        PresenceMapper mapper() {
            return (PresenceMapper) Proxy.newProxyInstance(PresenceMapper.class.getClassLoader(),
                    new Class<?>[]{PresenceMapper.class}, (proxy, method, args) -> {
                        if ("expired".equals(method.getName())) {
                            calls[0]++;
                            if (fail) throw new IllegalStateException("database unavailable");
                            int limit = (Integer) args[1];
                            lastLimit[0] = limit;
                            List<Map<String, String>> rows = new ArrayList<>();
                            while (rows.size() < limit && !addresses.isEmpty()) {
                                String ip = addresses.removeFirst();
                                rows.add(row(ip));
                            }
                            return rows;
                        }
                        throw new UnsupportedOperationException(method.getName());
                    });
        }

        PresenceMaintenance maintenance(int batchSize, int maxBatches) {
            return new PresenceMaintenance(mapper(), presence, new ReportRetention(null, 30, 30),
                    metrics, batchSize, maxBatches);
        }

        double count(String name) {
            return registry.get(name).counter().count();
        }
    }

    private static Map<String, String> row(String ip) {
        java.util.HashMap<String, String> row = new java.util.HashMap<>();
        row.put("SCOPE", SCOPE);
        row.put("NAME", DATA_SET_ID);
        row.put("IP", ip);
        return row;
    }

    private static final class RecordingPresence extends PresenceService {
        final List<String> transitions = new ArrayList<>();
        final Set<String> reject = new HashSet<>();

        RecordingPresence() {
            super(null, null, null, null, null);
        }

        @Override
        public boolean expire(String scope, String dataSetId, String ip) {
            if (!scope.equals(SCOPE) || !dataSetId.equals(DATA_SET_ID) || reject.contains(ip)) return false;
            transitions.add(ip);
            return true;
        }
    }

    @Test
    public void drainsMultipleBatchesAndFlagsTruncationAtBatchLimit() {
        Fixture fixture = new Fixture();
        fixture.addresses.addAll(Arrays.asList("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"));

        fixture.maintenance(2, 2).scanExpired();

        assertEquals(2, fixture.calls[0]);
        assertEquals(2, fixture.lastLimit[0]);
        assertEquals(4, fixture.presence.transitions.size());
        assertEquals(2.0, fixture.count("kaer.instance.presence.scan.batches"), 0.0);
        assertEquals(4.0, fixture.count("kaer.instance.presence.scan.offline"), 0.0);
        assertEquals(1.0, fixture.count("kaer.instance.presence.scan.truncated"), 0.0);
        assertEquals(0.0, fixture.count("kaer.instance.presence.scan.failures"), 0.0);
    }

    @Test
    public void stopsOnPartialBatchWithoutMarkingTruncated() {
        Fixture fixture = new Fixture();
        fixture.addresses.addAll(Arrays.asList("10.0.0.1", "10.0.0.2", "10.0.0.3"));

        fixture.maintenance(2, 10).scanExpired();

        assertEquals(2, fixture.calls[0]);
        assertEquals(3, fixture.presence.transitions.size());
        assertEquals(2.0, fixture.count("kaer.instance.presence.scan.batches"), 0.0);
        assertEquals(3.0, fixture.count("kaer.instance.presence.scan.offline"), 0.0);
        assertEquals(0.0, fixture.count("kaer.instance.presence.scan.truncated"), 0.0);
    }

    @Test
    public void stopsWhenNoExpiredAddressesRemain() {
        Fixture fixture = new Fixture();

        fixture.maintenance(2, 10).scanExpired();

        assertEquals(1, fixture.calls[0]);
        assertEquals(0, fixture.presence.transitions.size());
        assertEquals(0.0, fixture.count("kaer.instance.presence.scan.batches"), 0.0);
        assertEquals(0.0, fixture.count("kaer.instance.presence.scan.offline"), 0.0);
        assertEquals(0.0, fixture.count("kaer.instance.presence.scan.truncated"), 0.0);
    }

    @Test
    public void countsOnlyActualOnlineToOfflineTransitions() {
        Fixture fixture = new Fixture();
        fixture.addresses.addAll(Arrays.asList("10.0.0.1", "10.0.0.2"));
        fixture.presence.reject.add("10.0.0.2");

        fixture.maintenance(2, 10).scanExpired();

        assertEquals(1, fixture.presence.transitions.size());
        assertEquals(1.0, fixture.count("kaer.instance.presence.scan.offline"), 0.0);
    }

    @Test
    public void recordsFailureWithoutPropagatingToScheduler() {
        Fixture fixture = new Fixture();
        fixture.fail = true;

        fixture.maintenance(2, 10).scanExpired();

        assertEquals(1.0, fixture.count("kaer.instance.presence.scan.failures"), 0.0);
        assertEquals(0.0, fixture.count("kaer.instance.presence.scan.batches"), 0.0);
    }

    @Test
    public void rejectsNonPositiveScanConfiguration() {
        Fixture fixture = new Fixture();
        try {
            fixture.maintenance(0, 10);
            fail("zero batch size must be rejected");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("kaer.instance-scan-batch-size"));
        }
        try {
            fixture.maintenance(10, 0);
            fail("zero max batches must be rejected");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("kaer.instance-scan-max-batches"));
        }
    }
}
