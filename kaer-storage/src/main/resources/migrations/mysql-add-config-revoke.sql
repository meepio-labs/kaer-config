-- 存量 MySQL 库手动升级脚本：为配置计划与跨机房交付计划增加撤销标记。
-- 重复执行不会报错，可安全用于已有库升级。
SET @kaer_config_set_revoked_exists = (
 SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema = DATABASE()
   AND table_name = 'config_set'
   AND column_name = 'revoked'
);
SET @kaer_sql = IF(@kaer_config_set_revoked_exists = 0,
 'ALTER TABLE config_set ADD COLUMN revoked BOOLEAN NOT NULL DEFAULT FALSE',
 'SELECT 1');
PREPARE kaer_stmt FROM @kaer_sql;
EXECUTE kaer_stmt;
DEALLOCATE PREPARE kaer_stmt;

SET @kaer_delivery_plan_revoked_exists = (
 SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema = DATABASE()
   AND table_name = 'delivery_plan'
   AND column_name = 'revoked'
);
SET @kaer_sql = IF(@kaer_delivery_plan_revoked_exists = 0,
 'ALTER TABLE delivery_plan ADD COLUMN revoked BOOLEAN NOT NULL DEFAULT FALSE',
 'SELECT 1');
PREPARE kaer_stmt FROM @kaer_sql;
EXECUTE kaer_stmt;
DEALLOCATE PREPARE kaer_stmt;
