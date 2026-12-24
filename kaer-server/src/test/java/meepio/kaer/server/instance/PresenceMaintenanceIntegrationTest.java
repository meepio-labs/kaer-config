package meepio.kaer.server.instance;

import io.micrometer.prometheus.PrometheusMeterRegistry;
import meepio.kaer.server.KaerServer;
import org.junit.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.UUID;

import static org.junit.Assert.assertEquals;

public class PresenceMaintenanceIntegrationTest {
    private static final String SCOPE = "a/orders/prod";

    @Test
    public void scanExpiredDrainsConfiguredBatchesAndStopsAtLimit() {
        SpringApplication app = new SpringApplication(KaerServer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--kaer.release.local-only=true",
                "--kaer.grpc.port=0",
                "--kaer.clients=" + SCOPE + "=test-client-token-0001",
                "--kaer.admins=" + SCOPE + "=" + UUID.randomUUID(),
                "--kaer.instance-active-seconds=30",
                "--kaer.instance-scan-batch-size=2",
                "--kaer.instance-scan-max-batches=2",
                "--kaer.instance-scan-ms=600000",
                "--kaer.instance-scan-initial-delay-ms=600000",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID())) {
            JdbcTemplate jdbc = ctx.getBean(JdbcTemplate.class);
            String dataSetId = "expiry-scan";
            for (int i = 1; i <= 5; i++) {
                jdbc.update("INSERT INTO subscription_ip(scope,name,ip,online,deleted,seen,changed_at) "
                                + "VALUES(?,?,?,true,false,TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP),CURRENT_TIMESTAMP)",
                        SCOPE, dataSetId, "10.0.0." + i);
            }
            PrometheusMeterRegistry registry = ctx.getBean(PrometheusMeterRegistry.class);
            double batchesBefore = registry.get("kaer.instance.presence.scan.batches").counter().count();
            double offlineBefore = registry.get("kaer.instance.presence.scan.offline").counter().count();
            double truncatedBefore = registry.get("kaer.instance.presence.scan.truncated").counter().count();

            PresenceMaintenance maintenance = ctx.getBean(PresenceMaintenance.class);
            maintenance.scanExpired();

            assertEquals(2.0, registry.get("kaer.instance.presence.scan.batches").counter().count() - batchesBefore, 0.0);
            assertEquals(4.0, registry.get("kaer.instance.presence.scan.offline").counter().count() - offlineBefore, 0.0);
            assertEquals(1.0, registry.get("kaer.instance.presence.scan.truncated").counter().count() - truncatedBefore, 0.0);
            assertEquals(1, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM subscription_ip WHERE scope=? AND name=? AND online=true",
                    Integer.class, SCOPE, dataSetId).intValue());
            assertEquals(4, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM subscription_ip_event WHERE scope=? AND name=? AND event_type='OFFLINE'",
                    Integer.class, SCOPE, dataSetId).intValue());

            maintenance.scanExpired();

            assertEquals(3.0, registry.get("kaer.instance.presence.scan.batches").counter().count() - batchesBefore, 0.0);
            assertEquals(5.0, registry.get("kaer.instance.presence.scan.offline").counter().count() - offlineBefore, 0.0);
            assertEquals(1.0, registry.get("kaer.instance.presence.scan.truncated").counter().count() - truncatedBefore, 0.0);
            assertEquals(0, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM subscription_ip WHERE scope=? AND name=? AND online=true",
                    Integer.class, SCOPE, dataSetId).intValue());
        }
    }
}
