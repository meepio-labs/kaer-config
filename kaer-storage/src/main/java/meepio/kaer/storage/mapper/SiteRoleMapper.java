package meepio.kaer.storage.mapper;

import meepio.kaer.storage.model.SiteRole;

import org.apache.ibatis.annotations.*;

/** 切换与业务写入持有同一行的事务锁；所有共享本库的 Server 看到同一角色。 */
public interface SiteRoleMapper {
    void ensure(SiteRole initial);
    @Select("SELECT * FROM site_role WHERE scope=#{scope}") SiteRole get(String scope);
    @Select("SELECT * FROM site_role WHERE scope=#{scope} FOR UPDATE") SiteRole lock(String scope);
    @Update("UPDATE site_role SET observedHeads=#{observedHeads}, observedAt=#{observedAt} WHERE scope=#{scope}")
    void observe(SiteRole state);
    @Update("UPDATE site_role SET role=#{role}, generation=#{generation}, reference=#{reference},actor=#{actor},changedAt=#{changedAt} WHERE scope=#{scope}")
    void transition(SiteRole state);
    @Insert("INSERT INTO site_role_event(id,scope,decision) VALUES(#{id},#{scope},#{decision})")
    void audit(@Param("id") String id,@Param("scope") String scope,@Param("decision") String decision);
}
