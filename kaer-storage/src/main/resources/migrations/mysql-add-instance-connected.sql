-- 存量 MySQL 库手动升级脚本：为实例报告表增加连接持有标记。
-- 重复执行不会报错，可安全用于已有库升级。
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
