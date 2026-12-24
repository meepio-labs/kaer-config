-- 配置集撤销墓碑：配置计划与跨机房交付计划都记录撤销状态。
-- 列已存在时跳过；通过 kaer-schema 初始化时已包含该列，开启版本化迁移时由本脚本补齐。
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
