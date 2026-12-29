package meepio.kaer.storage.mapper;

import meepio.kaer.storage.model.NotifyRetryRow;
import java.util.List;
import org.apache.ibatis.annotations.Param;

/** 管理后台手动通知重推请求的持久化入口。 */
public interface NotifyRetryMapper {
    /** 写入一条等待分发节点消费的重推请求。 */
    void insert(NotifyRetryRow row);

    /** 查询指定工作空间内仍待消费且未过期的请求，按请求时间升序限量读取。 */
    List<NotifyRetryRow> pending(@Param("scope") String scope, @Param("since") long since, @Param("limit") int limit);

    /** CAS 认领请求；只有持有目标连接的节点能从 PENDING 改为 DELIVERED。 */
    int claim(@Param("id") String id, @Param("nodeId") String nodeId, @Param("now") long now);

    /** 将超过有效期的待消费请求标记为 EXPIRED。 */
    int expire(@Param("before") long before);

    /** 分批清理已结束的历史请求。 */
    int purge(@Param("before") long before);
}
