-- 标记实例会话当前是否仍由有效 Watch 连接持有，用于连接关闭时快速下线。
-- 列已存在时跳过；通过 kaer-schema 初始化时已包含该列，开启版本化迁移时由本脚本补齐。
SET @kaer_instance_report_connected_exists = (
 SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema = DATABASE()
   AND table_name = 'instance_report'
   AND column_name = 'connected'
);
SET @kaer_sql = IF(@kaer_instance_report_connected_exists = 0,
 'ALTER TABLE instance_report ADD COLUMN connected BOOLEAN NOT NULL DEFAULT TRUE',
 'SELECT 1');
PREPARE kaer_stmt FROM @kaer_sql;
EXECUTE kaer_stmt;
DEALLOCATE PREPARE kaer_stmt;
