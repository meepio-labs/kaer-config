-- 分发节点按本节点活跃工作空间过滤 target_change，补充 (scope,id) 索引避免扫描无关行。
-- 索引已存在时跳过；通过 kaer-schema 初始化时已包含该索引，开启版本化迁移时由本脚本补齐。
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
