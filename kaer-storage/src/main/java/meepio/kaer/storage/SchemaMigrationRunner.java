package meepio.kaer.storage;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * 轻量数据库迁移执行器。
 *
 * <p>迁移脚本放在 classpath 的 migrations 目录，文件名为 V序号__说明_数据库类型.sql。启动时按版本号升序执行尚未记录的脚本，
 * 并在 schema_migration 表保存版本、脚本摘要和应用时间。已应用脚本再次启动时只校验摘要，摘要被修改会直接失败，
 * 防止不同环境对同一版本执行了不同内容。迁移默认关闭，部署时通过 kaer.storage.migrate=true 开启。</p>
 */
public class SchemaMigrationRunner {
    /** 记录已应用版本与摘要的表名。 */
    private static final String HISTORY_TABLE = "schema_migration";
    /** 运行日志，输出每个脚本的执行结果。 */
    private static final Logger LOG = LoggerFactory.getLogger(SchemaMigrationRunner.class);
    /** 迁移脚本的数据源。 */
    private final DataSource dataSource;

    /** 创建迁移执行器，实际执行由 {@link #migrate()} 完成。 */
    public SchemaMigrationRunner(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** 读取当前数据库类型对应的脚本，按版本顺序补齐未应用的迁移。 */
    public void migrate() {
        try (Connection connection = dataSource.getConnection()) {
            String vendor = vendor(connection);
            ensureHistoryTable(connection);
            TreeMap<String, String> applied = loadApplied(connection);
            List<MigrationScript> scripts = loadScripts(vendor);
            for (MigrationScript script : scripts) {
                String previous = applied.get(script.version);
                if (previous != null) {
                    if (!previous.equals(script.checksum)) {
                        throw new IllegalStateException("database migration checksum changed for " + script.version
                                + ": expected " + previous + " but script is " + script.checksum);
                    }
                    continue;
                }
                execute(connection, script);
                record(connection, script);
                LOG.info("Applied database migration {} ({})", script.version, script.resource.getFilename());
            }
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("database migration failed: " + e.getMessage(), e);
        }
    }

    /** 根据 JDBC 元数据返回 mysql 或 h2，用于挑选匹配语法的脚本。 */
    private String vendor(Connection connection) throws Exception {
        String product = connection.getMetaData().getDatabaseProductName().toLowerCase();
        if (product.contains("mysql") || product.contains("mariadb")) return "mysql";
        if (product.contains("h2")) return "h2";
        throw new IllegalStateException("unsupported database for migration: " + product);
    }

    /** 创建迁移历史表，首次纳管存量库时表中没有记录。 */
    private void ensureHistoryTable(Connection connection) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS " + HISTORY_TABLE + "("
                    + "version VARCHAR(128) PRIMARY KEY, checksum CHAR(64) NOT NULL, "
                    + "applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)");
        }
    }

    /** 读出已应用版本与摘要，用于跳过和摘要校验。 */
    private TreeMap<String, String> loadApplied(Connection connection) throws Exception {
        TreeMap<String, String> rows = new TreeMap<>();
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT version, checksum FROM " + HISTORY_TABLE)) {
            while (result.next()) rows.put(result.getString(1), result.getString(2));
        }
        return rows;
    }

    /** 扫描 migrations/V*.sql，只保留当前数据库类型的脚本，并按版本号排序。 */
    private List<MigrationScript> loadScripts(String vendor) throws Exception {
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
        Resource[] resources = resolver.getResources("classpath*:migrations/V*_" + vendor + ".sql");
        List<MigrationScript> scripts = new ArrayList<>();
        for (Resource resource : resources) {
            String filename = resource.getFilename();
            if (filename == null) continue;
            int separator = filename.indexOf("__");
            if (separator < 2 || !filename.startsWith("V")) continue;
            String version = filename.substring(1, separator);
            byte[] content = read(resource);
            scripts.add(new MigrationScript(version, resource, new String(content, StandardCharsets.UTF_8), "", sha256(content)));
        }
        Collections.sort(scripts, new Comparator<MigrationScript>() {
            @Override public int compare(MigrationScript left, MigrationScript right) {
                return compareVersion(left.version, right.version);
            }
        });
        TreeSet<String> seen = new TreeSet<>();
        for (MigrationScript script : scripts) {
            if (!seen.add(script.version)) throw new IllegalStateException("duplicate migration version: " + script.version);
        }
        return scripts;
    }

    /** 按数字分段比较版本，避免 V10 排在 V2 前面。 */
    private static int compareVersion(String left, String right) {
        String[] a = left.split("\\."), b = right.split("\\.");
        int length = Math.max(a.length, b.length);
        for (int i = 0; i < length; i++) {
            int x = i < a.length ? Integer.parseInt(a[i]) : 0;
            int y = i < b.length ? Integer.parseInt(b[i]) : 0;
            if (x != y) return Integer.compare(x, y);
        }
        return 0;
    }

    /** 逐条执行脚本内的 SQL 语句，同一连接保证 MySQL 会话变量在 PREPARE 语句间有效。 */
    private void execute(Connection connection, MigrationScript script) throws Exception {
        try (Statement statement = connection.createStatement()) {
            for (String sql : splitStatements(script.content)) statement.execute(sql);
        }
    }

    /** 记录已执行脚本的版本与摘要。 */
    private void record(Connection connection, MigrationScript script) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + HISTORY_TABLE + "(version, checksum) VALUES(?, ?)")) {
            statement.setString(1, script.version);
            statement.setString(2, script.checksum);
            statement.executeUpdate();
        }
    }

    /** 读取脚本正文，统一为 UTF-8。 */
    private static byte[] read(Resource resource) throws Exception {
        try (InputStream input = resource.getInputStream()) {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            int count;
            while ((count = input.read(buffer)) != -1) output.write(buffer, 0, count);
            return output.toByteArray();
        }
    }

    /** 计算内容 SHA-256 十六进制摘要，用于后续启动校验脚本是否被改动。 */
    private static String sha256(byte[] content) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(content);
        StringBuilder text = new StringBuilder(digest.length * 2);
        for (byte value : digest) text.append(String.format("%02x", value & 0xff));
        return text.toString();
    }

    /**
     * 把脚本拆成单条语句。忽略整行 -- 注释，并跳过单引号字符串中的分号，兼容 MySQL 的反斜杠转义和双写单引号。
     */
    static List<String> splitStatements(String content) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean quoted = false;
        for (String rawLine : content.split("\\r?\\n")) {
            String line = rawLine.trim();
            if (!quoted && (line.isEmpty() || line.startsWith("--"))) continue;
            for (int i = 0; i < rawLine.length(); i++) {
                char c = rawLine.charAt(i);
                if (quoted && c == '\\' && i + 1 < rawLine.length()) {
                    current.append(c).append(rawLine.charAt(++i));
                    continue;
                }
                if (c == '\'') {
                    quoted = !quoted;
                    current.append(c);
                    continue;
                }
                if (!quoted && c == ';') {
                    addStatement(statements, current);
                    continue;
                }
                current.append(c);
            }
            if (current.length() > 0) current.append(' ');
        }
        addStatement(statements, current);
        return statements;
    }

    /** 去掉首尾空白，非空语句加入执行列表并清空缓冲区。 */
    private static void addStatement(List<String> statements, StringBuilder current) {
        String sql = current.toString().trim();
        if (!sql.isEmpty()) statements.add(sql);
        current.setLength(0);
    }

    /** 一个待执行的版本化迁移脚本。 */
    private static final class MigrationScript {
        /** 脚本版本号，例如 2 或 2.1。 */
        final String version;
        /** 原始资源，仅用于日志展示文件名。 */
        final Resource resource;
        /** UTF-8 解码后的 SQL 文本。 */
        final String content;
        /** 预留字段，当前未用于其他标记。 */
        final String label;
        /** 内容 SHA-256，记录进 schema_migration 并在后续启动时比对。 */
        final String checksum;

        MigrationScript(String version, Resource resource, String content, String label, String checksum) {
            this.version = version;
            this.resource = resource;
            this.content = content;
            this.label = label;
            this.checksum = checksum;
        }
    }
}
