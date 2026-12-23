-- 存量 MySQL 库手动升级脚本：为 target_change 补充 (scope,id) 索引。
-- 重复执行不会报错，可安全用于已有库升级。
SET @kaer_index_exists = (
 SELECT COUNT(*) FROM information_schema.statistics
 WHERE table_schema = DATABASE()
   AND table_name = 'target_change'
   AND index_name = 'idx_target_change_scope_id'
);
SET @kaer_sql = IF(@kaer_index_exists = 0,
 'ALTER TABLE target_change ADD INDEX idx_target_change_scope_id(scope,id)',
 'SELECT 1');
PREPARE kaer_stmt FROM @kaer_sql;
EXECUTE kaer_stmt;
DEALLOCATE PREPARE kaer_stmt;
