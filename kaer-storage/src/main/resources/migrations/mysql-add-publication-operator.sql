-- 发布记录补充操作者展示名。历史数据没有操作者，保持空字符串。
-- 重复执行不会报错，可安全用于已有库升级。
SET @kaer_column_exists = (
 SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema = DATABASE() AND table_name = 'publication' AND column_name = 'operator'
);
SET @kaer_sql = IF(@kaer_column_exists = 0,
 'ALTER TABLE publication ADD COLUMN operator VARCHAR(64) NOT NULL DEFAULT \'\'',
 'SELECT 1');
PREPARE kaer_stmt FROM @kaer_sql;
EXECUTE kaer_stmt;
DEALLOCATE PREPARE kaer_stmt;
