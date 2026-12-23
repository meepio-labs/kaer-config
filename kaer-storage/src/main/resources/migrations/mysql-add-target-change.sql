-- 分发节点增量同步游标表，服务端发布、回滚、灰度扩量和回执确认都会追加事件。
CREATE TABLE IF NOT EXISTS target_change (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, scope VARCHAR(256) NOT NULL, name VARCHAR(128) NOT NULL,
 revision BIGINT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
 INDEX idx_target_change_scope_name(scope,name,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
