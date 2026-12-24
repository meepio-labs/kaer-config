-- 标记实例会话当前是否仍由有效 Watch 连接持有，用于连接关闭时快速下线。
ALTER TABLE instance_report ADD COLUMN IF NOT EXISTS connected BOOLEAN NOT NULL DEFAULT TRUE;
