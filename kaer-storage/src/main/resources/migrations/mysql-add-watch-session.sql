-- 已有 MySQL 库升级时手工执行一次，创建 Watch 连接会话目录。
CREATE TABLE IF NOT EXISTS watch_session (
 session_id VARCHAR(36) PRIMARY KEY, scope VARCHAR(256) NOT NULL, instance VARCHAR(128) NOT NULL,
 client_ip VARCHAR(64), node_id VARCHAR(128) NOT NULL, boot VARCHAR(128) NOT NULL DEFAULT '',
 connected BOOLEAN NOT NULL DEFAULT TRUE, opened_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 last_report_at TIMESTAMP NULL, closed_at TIMESTAMP NULL, close_reason VARCHAR(32) NOT NULL DEFAULT '',
 INDEX idx_watch_session_scope_connected (scope, connected, opened_at),
 INDEX idx_watch_session_scope_node (scope, node_id, connected),
 INDEX idx_watch_session_closed (connected, closed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
