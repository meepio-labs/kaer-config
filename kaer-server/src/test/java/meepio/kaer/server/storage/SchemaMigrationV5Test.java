package meepio.kaer.server.storage;

import meepio.kaer.storage.SchemaMigrationRunner;
import java.util.UUID;
import org.junit.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/** 验证 H2 从空库连续执行 V1 至 V7 迁移后新增列存在、默认值正确且重复执行幂等。 */
public class SchemaMigrationV5Test {
    /** 连续迁移两次，检查版本记录、撤销列与实例连接标记默认值。 */
    @Test public void appliesRevokeColumnsAndIsIdempotent() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:kaer-migration-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", "");
        SchemaMigrationRunner runner = new SchemaMigrationRunner(dataSource);
        runner.migrate();
        runner.migrate();

        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        assertEquals(Integer.valueOf(7),
                jdbc.queryForObject("SELECT COUNT(*) FROM schema_migration", Integer.class));
        assertEquals(Integer.valueOf(1),
                jdbc.queryForObject("SELECT COUNT(*) FROM schema_migration WHERE version='5'", Integer.class));
        assertEquals(Integer.valueOf(1),
                jdbc.queryForObject("SELECT COUNT(*) FROM schema_migration WHERE version='6'", Integer.class));
        assertEquals(Integer.valueOf(1),
                jdbc.queryForObject("SELECT COUNT(*) FROM schema_migration WHERE version='7'", Integer.class));

        jdbc.update("INSERT INTO instance_report(scope,name,instance,boot,applied,revision,fetched,seq,error,seen) "
                + "VALUES(?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP)", "s", "n", "i", "b", 0L, 0L, 0L, 0L, "");
        assertEquals(Boolean.TRUE, jdbc.queryForObject(
                "SELECT connected FROM instance_report WHERE scope='s' AND name='n'", Boolean.class));

        jdbc.update("INSERT INTO config_set(scope,name,latest,stable,candidate,revision,percentage,paused) "
                + "VALUES(?,?,?,?,?,?,?,?)", "s", "n", 0L, 0L, 0L, 0L, 100, false);
        assertEquals(Boolean.FALSE, jdbc.queryForObject(
                "SELECT revoked FROM config_set WHERE scope='s' AND name='n'", Boolean.class));

        jdbc.update("INSERT INTO delivery_plan(scope,name,revision,stable,candidate,percentage,durability,proof) "
                + "VALUES(?,?,?,?,?,?,?,?)", "s", "n", 1L, 1L, 0L, 100, "LOCAL", "proof");
        assertEquals(Boolean.FALSE, jdbc.queryForObject(
                "SELECT revoked FROM delivery_plan WHERE scope='s' AND name='n' AND revision=1", Boolean.class));

        jdbc.update("INSERT INTO watch_session(session_id,scope,instance,node_id) VALUES(?,?,?,?)",
                "session-1", "s", "instance-a", "node-a");
        assertEquals(Boolean.TRUE, jdbc.queryForObject(
                "SELECT connected FROM watch_session WHERE session_id='session-1'", Boolean.class));
        assertEquals("", jdbc.queryForObject(
                "SELECT boot FROM watch_session WHERE session_id='session-1'", String.class));
        assertNull(jdbc.queryForObject(
                "SELECT closed_at FROM watch_session WHERE session_id='session-1'", Object.class));
    }
}
