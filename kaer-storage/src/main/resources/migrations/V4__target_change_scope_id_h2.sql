-- 分发节点按本节点活跃工作空间过滤 target_change，补充 (scope,id) 索引避免扫描无关行。
CREATE INDEX IF NOT EXISTS idx_target_change_scope_id ON target_change(scope,id);
