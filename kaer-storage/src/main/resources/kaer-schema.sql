-- 每个 scope/name 一行计划，revision 随操作推进，latest 只在追加内容快照时推进。
CREATE TABLE IF NOT EXISTS config_set (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 latest BIGINT NOT NULL, stable BIGINT NOT NULL, candidate BIGINT NOT NULL,
 revision BIGINT NOT NULL, percentage INT NOT NULL, paused BOOLEAN NOT NULL, revoked BOOLEAN NOT NULL DEFAULT FALSE,
 PRIMARY KEY(scope,name)
);
-- 不可变全量快照，主键隔离不同范围和配置集的同名内容版本。
CREATE TABLE IF NOT EXISTS snapshot (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, version BIGINT NOT NULL,
 digest CHAR(64) NOT NULL, content BLOB NOT NULL,
 PRIMARY KEY(scope,name,version)
);
-- 幂等及审计记录，同一请求号需核对指纹，每个计划修订只允许一条记录。
CREATE TABLE IF NOT EXISTS publication (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, request_id VARCHAR(128) NOT NULL,
 fingerprint CHAR(64) NOT NULL, revision BIGINT NOT NULL, version BIGINT NOT NULL,
 action VARCHAR(32) NOT NULL, reason VARCHAR(512) NOT NULL, operator VARCHAR(64) NOT NULL DEFAULT '',
 created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 PRIMARY KEY(scope,name,request_id), UNIQUE(scope,name,revision)
);
ALTER TABLE publication ADD COLUMN IF NOT EXISTS operator VARCHAR(64) NOT NULL DEFAULT '';
-- 分发节点增量感知计划变化的游标表，每条发布命令追加一行。
CREATE TABLE IF NOT EXISTS target_change (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 revision BIGINT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_target_change_scope_name ON target_change(scope,name,id);
CREATE INDEX IF NOT EXISTS idx_target_change_scope_id ON target_change(scope,id);
-- 每个实例的每次启动独立保存最近报告，seq 在同一 boot 内防止乱序回写。
CREATE TABLE IF NOT EXISTS instance_report (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, instance VARCHAR(128) NOT NULL,
 boot VARCHAR(128) NOT NULL, applied BIGINT NOT NULL, revision BIGINT NOT NULL,
 fetched BIGINT NOT NULL, seq BIGINT NOT NULL, error VARCHAR(256) NOT NULL, seen TIMESTAMP NOT NULL, client_ip VARCHAR(64),
 connected BOOLEAN NOT NULL DEFAULT TRUE,
 notified BIGINT NOT NULL DEFAULT 0,
 notify_error VARCHAR(256) NOT NULL DEFAULT '',
 notify_failed_version BIGINT NOT NULL DEFAULT 0,
 load_state VARCHAR(24) NOT NULL DEFAULT '',
 notification_pending BOOLEAN,
 PRIMARY KEY(scope,name,instance,boot)
);
-- 按计划修订记录原始命令供跨机房重放。
CREATE TABLE IF NOT EXISTS replication_event (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, revision BIGINT NOT NULL,
 payload CLOB NOT NULL, PRIMARY KEY(scope,name,revision)
);
-- 保存待审命令、作者凭证摘要和批准后的审核者。
CREATE TABLE IF NOT EXISTS draft (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 revision BIGINT NOT NULL, state VARCHAR(16) NOT NULL, owner_id CHAR(64) NOT NULL,
 reviewer CHAR(64), command_json CLOB NOT NULL
);

-- 兼容早期表结构；没有格式信息的旧快照按字符串回显。
ALTER TABLE snapshot ADD COLUMN IF NOT EXISTS formats CLOB;

-- 已存在的本地 H2 库在下一次初始化时升级。
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS notified BIGINT NOT NULL DEFAULT 0;
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS notify_error VARCHAR(256) NOT NULL DEFAULT '';
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS notify_failed_version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS load_state VARCHAR(24) NOT NULL DEFAULT '';
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS notification_pending BOOLEAN;
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS client_ip VARCHAR(64);
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS connected BOOLEAN NOT NULL DEFAULT TRUE;

-- 每条 Watch 连接一行会话目录，独立记录连接建立、最近有效上报、关闭原因和所属节点。
CREATE TABLE IF NOT EXISTS watch_session (
 session_id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, instance VARCHAR(128) NOT NULL,
 client_ip VARCHAR(64), node_id VARCHAR(128) NOT NULL, boot VARCHAR(128) NOT NULL DEFAULT '',
 connected BOOLEAN NOT NULL DEFAULT TRUE, opened_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 last_report_at TIMESTAMP NULL, closed_at TIMESTAMP NULL, close_reason VARCHAR(32) NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_watch_session_scope_connected ON watch_session(scope, connected, opened_at);
CREATE INDEX IF NOT EXISTS idx_watch_session_scope_node ON watch_session(scope, node_id, connected);
CREATE INDEX IF NOT EXISTS idx_watch_session_closed ON watch_session(connected, closed_at);

CREATE INDEX IF NOT EXISTS idx_instance_report_seen ON instance_report (scope,name,seen);
CREATE INDEX IF NOT EXISTS idx_instance_expiry ON instance_report (seen);

CREATE TABLE IF NOT EXISTS gray_ip (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, version BIGINT NOT NULL,
 ip VARCHAR(64) NOT NULL, PRIMARY KEY(scope,name,version,ip)
);

-- 每次编辑追加一条不可变的前后值记录，active 只标识当前待发布的末次编辑。
CREATE TABLE IF NOT EXISTS field_edit (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 field_key CLOB NOT NULL, before_json CLOB, after_json CLOB, base_version BIGINT NOT NULL,
 active BOOLEAN NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
ALTER TABLE field_edit ADD COLUMN IF NOT EXISTS edit_owner VARCHAR(64);
CREATE INDEX IF NOT EXISTS idx_field_edit_owner ON field_edit(scope,name,edit_owner,active);

CREATE TABLE IF NOT EXISTS app_ip (
 scope VARCHAR(256) NOT NULL, ip VARCHAR(64) NOT NULL, online BOOLEAN NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE,
 seen TIMESTAMP NULL, changed_at TIMESTAMP NULL, PRIMARY KEY(scope,ip)
);
CREATE TABLE IF NOT EXISTS app_ip_event (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, ip VARCHAR(64) NOT NULL,
 event_type VARCHAR(16) NOT NULL, reason VARCHAR(32) NOT NULL, event_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
-- Upgrade existing file-backed H2 databases on startup.
ALTER TABLE app_ip ADD COLUMN IF NOT EXISTS deleted BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX IF NOT EXISTS idx_app_ip_expiry ON app_ip(online,seen);
CREATE INDEX IF NOT EXISTS idx_app_ip_events ON app_ip_event(scope,id);
CREATE INDEX IF NOT EXISTS idx_app_ip_history ON app_ip_event(scope,ip,id);

CREATE TABLE IF NOT EXISTS subscription_ip (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, ip VARCHAR(64) NOT NULL, online BOOLEAN NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE,
 seen TIMESTAMP NULL, changed_at TIMESTAMP NULL, PRIMARY KEY(scope,name,ip)
);
CREATE TABLE IF NOT EXISTS subscription_ip_event (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, ip VARCHAR(64) NOT NULL,
 event_type VARCHAR(16) NOT NULL, reason VARCHAR(32) NOT NULL, event_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_subscription_ip_expiry ON subscription_ip(online,seen);
CREATE INDEX IF NOT EXISTS idx_subscription_ip_events ON subscription_ip_event(scope,name,id);
CREATE INDEX IF NOT EXISTS idx_subscription_ip_history ON subscription_ip_event(scope,name,ip,id);

MERGE INTO subscription_ip p USING (
 SELECT r.scope,r.name,r.client_ip,COALESCE(a.deleted,false) deleted,MAX(r.seen) seen
 FROM instance_report r LEFT JOIN app_ip a ON a.scope=r.scope AND a.ip=r.client_ip
 WHERE r.client_ip IS NOT NULL AND r.client_ip <> ''
 GROUP BY r.scope,r.name,r.client_ip,a.deleted
) v ON p.scope=v.scope AND p.name=v.name AND p.ip=v.client_ip
WHEN NOT MATCHED THEN INSERT(scope,name,ip,online,deleted,seen)
 VALUES(v.scope,v.name,v.client_ip,false,v.deleted,v.seen);

ALTER TABLE subscription_ip ADD COLUMN IF NOT EXISTS last_applied BIGINT NULL;
CREATE INDEX IF NOT EXISTS idx_instance_report_ip ON instance_report(scope,name,client_ip,seen);
UPDATE subscription_ip p SET last_applied=(
 SELECT r.applied FROM instance_report r WHERE r.scope=p.scope AND r.name=p.name AND r.client_ip=p.ip
 AND r.seen=p.seen ORDER BY r.instance DESC,r.boot DESC LIMIT 1
) WHERE p.last_applied IS NULL;

CREATE TABLE IF NOT EXISTS site_role (
 scope VARCHAR(256) PRIMARY KEY, role VARCHAR(16) NOT NULL, targetId VARCHAR(36) NOT NULL,
 generation BIGINT NOT NULL DEFAULT 0, observedHeads TEXT, observedAt BIGINT NOT NULL DEFAULT 0,
 reference VARCHAR(256), actor VARCHAR(64), changedAt BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS site_role_event (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, decision TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_plan (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, revision BIGINT NOT NULL,
 stable BIGINT NOT NULL, candidate BIGINT NOT NULL, percentage INT NOT NULL,
 durability VARCHAR(16) NOT NULL, proof CHAR(64) NOT NULL, replica_id VARCHAR(36), revoked BOOLEAN NOT NULL DEFAULT FALSE,
 PRIMARY KEY(scope,name,revision)
);
CREATE TABLE IF NOT EXISTS delivery_ip (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, revision BIGINT NOT NULL, ip VARCHAR(64) NOT NULL,
 PRIMARY KEY(scope,name,revision,ip)
);
CREATE INDEX IF NOT EXISTS idx_delivery_status ON delivery_plan(scope,durability,name,revision);

-- 管理后台手动触发的通知重推请求，一行对应一个在线启动会话，由分发节点轮询消费。
CREATE TABLE IF NOT EXISTS notify_retry (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 instance VARCHAR(128) NOT NULL, boot VARCHAR(128) NOT NULL, client_ip VARCHAR(64) NOT NULL DEFAULT '',
 token VARCHAR(64) NOT NULL, status VARCHAR(16) NOT NULL, requested_by VARCHAR(64) NOT NULL DEFAULT '',
 requested_at BIGINT NOT NULL, delivered_by VARCHAR(128) NOT NULL DEFAULT '', delivered_at BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_notify_retry_pending ON notify_retry(status, scope, requested_at);
CREATE INDEX IF NOT EXISTS idx_notify_retry_cleanup ON notify_retry(requested_at);
