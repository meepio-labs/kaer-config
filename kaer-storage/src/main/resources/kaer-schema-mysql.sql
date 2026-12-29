-- 每个 scope/name 一行计划，revision 随操作推进，latest 只在追加内容快照时推进。
CREATE TABLE IF NOT EXISTS config_set (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 latest BIGINT NOT NULL, stable BIGINT NOT NULL, candidate BIGINT NOT NULL,
 revision BIGINT NOT NULL, percentage INT NOT NULL, paused BOOLEAN NOT NULL, revoked BOOLEAN NOT NULL DEFAULT FALSE,
 PRIMARY KEY(scope,name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- 不可变全量快照，主键隔离不同范围和配置集的同名内容版本。
CREATE TABLE IF NOT EXISTS snapshot (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, version BIGINT NOT NULL,
 digest CHAR(64) NOT NULL, content LONGBLOB NOT NULL, formats LONGTEXT,
 PRIMARY KEY(scope,name,version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- 幂等及审计记录，同一请求号需核对指纹，每个计划修订只允许一条记录。
CREATE TABLE IF NOT EXISTS publication (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, request_id VARCHAR(128) NOT NULL,
 fingerprint CHAR(64) NOT NULL, revision BIGINT NOT NULL, version BIGINT NOT NULL,
 action VARCHAR(32) NOT NULL, reason VARCHAR(512) NOT NULL, operator VARCHAR(64) NOT NULL DEFAULT '',
 created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 PRIMARY KEY(scope,name,request_id), UNIQUE(scope,name,revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- 分发节点增量感知计划变化的游标表，每条发布命令追加一行。
CREATE TABLE IF NOT EXISTS target_change (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 revision BIGINT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 INDEX idx_target_change_scope_name(scope,name,id),
 INDEX idx_target_change_scope_id(scope,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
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
 PRIMARY KEY(scope,name,instance,boot),
 INDEX idx_instance_report_seen (scope,name,seen),
 INDEX idx_instance_report_ip (scope,name,client_ip,seen), INDEX idx_instance_expiry (seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- 每条 Watch 连接一行会话目录，独立记录连接建立、最近有效上报、关闭原因和所属节点。
CREATE TABLE IF NOT EXISTS watch_session (
 session_id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, instance VARCHAR(128) NOT NULL,
 client_ip VARCHAR(64), node_id VARCHAR(128) NOT NULL, boot VARCHAR(128) NOT NULL DEFAULT '',
 connected BOOLEAN NOT NULL DEFAULT TRUE, opened_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 last_report_at TIMESTAMP NULL, closed_at TIMESTAMP NULL, close_reason VARCHAR(32) NOT NULL DEFAULT '',
 INDEX idx_watch_session_scope_connected (scope, connected, opened_at),
 INDEX idx_watch_session_scope_node (scope, node_id, connected),
 INDEX idx_watch_session_closed (connected, closed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- 按计划修订记录原始命令供跨机房重放。
CREATE TABLE IF NOT EXISTS replication_event (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, revision BIGINT NOT NULL,
 payload LONGTEXT NOT NULL, PRIMARY KEY(scope,name,revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
-- 保存待审命令、作者凭证摘要和批准后的审核者。
CREATE TABLE IF NOT EXISTS draft (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 revision BIGINT NOT NULL, state VARCHAR(16) NOT NULL, owner_id CHAR(64) NOT NULL,
 reviewer CHAR(64), command_json LONGTEXT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;


CREATE TABLE IF NOT EXISTS gray_ip (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, version BIGINT NOT NULL,
 ip VARCHAR(64) NOT NULL, PRIMARY KEY(scope,name,version,ip)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- 每次编辑追加一条不可变的前后值记录，active 只标识当前待发布的末次编辑。
CREATE TABLE IF NOT EXISTS field_edit (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 edit_owner VARCHAR(64), field_key LONGTEXT NOT NULL, before_json LONGTEXT, after_json LONGTEXT, base_version BIGINT NOT NULL,
 active BOOLEAN NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
, INDEX idx_field_edit_owner(scope,name,edit_owner,active)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS app_ip (
 scope VARCHAR(256) NOT NULL, ip VARCHAR(64) NOT NULL, online BOOLEAN NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE,
 seen TIMESTAMP NULL, changed_at TIMESTAMP NULL, PRIMARY KEY(scope,ip), INDEX idx_app_ip_expiry(online,seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS app_ip_event (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, ip VARCHAR(64) NOT NULL,
 event_type VARCHAR(16) NOT NULL, reason VARCHAR(32) NOT NULL, event_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL, INDEX idx_app_ip_events(scope,id), INDEX idx_app_ip_history(scope,ip,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS subscription_ip (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, ip VARCHAR(64) NOT NULL, online BOOLEAN NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE,
 seen TIMESTAMP NULL, changed_at TIMESTAMP NULL, last_applied BIGINT NULL, PRIMARY KEY(scope,name,ip), INDEX idx_subscription_ip_expiry(online,seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS subscription_ip_event (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, ip VARCHAR(64) NOT NULL,
 event_type VARCHAR(16) NOT NULL, reason VARCHAR(32) NOT NULL, event_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL, INDEX idx_subscription_ip_events(scope,name,id), INDEX idx_subscription_ip_history(scope,name,ip,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS site_role (
 scope VARCHAR(256) PRIMARY KEY, role VARCHAR(16) NOT NULL, targetId VARCHAR(36) NOT NULL,
 generation BIGINT NOT NULL DEFAULT 0, observedHeads LONGTEXT, observedAt BIGINT NOT NULL DEFAULT 0,
 reference VARCHAR(256), actor VARCHAR(64), changedAt BIGINT NOT NULL DEFAULT 0
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS site_role_event (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, decision LONGTEXT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS delivery_plan (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, revision BIGINT NOT NULL,
 stable BIGINT NOT NULL, candidate BIGINT NOT NULL, percentage INT NOT NULL,
 durability VARCHAR(16) NOT NULL, proof CHAR(64) NOT NULL, replica_id VARCHAR(36), revoked BOOLEAN NOT NULL DEFAULT FALSE,
 PRIMARY KEY(scope,name,revision), INDEX idx_delivery_status(scope,durability,name,revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS delivery_ip (
 scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL, revision BIGINT NOT NULL, ip VARCHAR(64) NOT NULL,
 PRIMARY KEY(scope,name,revision,ip)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- 管理后台手动触发的通知重推请求，一行对应一个在线启动会话，由分发节点轮询消费。
CREATE TABLE IF NOT EXISTS notify_retry (
 id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 instance VARCHAR(128) NOT NULL, boot VARCHAR(128) NOT NULL, client_ip VARCHAR(64) NOT NULL DEFAULT '',
 token VARCHAR(64) NOT NULL, status VARCHAR(16) NOT NULL, requested_by VARCHAR(64) NOT NULL DEFAULT '',
 requested_at BIGINT NOT NULL, delivered_by VARCHAR(128) NOT NULL DEFAULT '', delivered_at BIGINT NOT NULL DEFAULT 0,
 INDEX idx_notify_retry_pending (status, scope, requested_at), INDEX idx_notify_retry_cleanup (requested_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
