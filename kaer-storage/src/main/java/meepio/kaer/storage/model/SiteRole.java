package meepio.kaer.storage.model;

/** 每个工作空间在本数据库的写入角色，以及副本最后成功取得的上游索引。 */
public class SiteRole {
    public String scope, role, targetId, observedHeads, reference, actor;
    public long generation, observedAt, changedAt;
}
