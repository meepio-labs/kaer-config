package meepio.kaer.server.release;

import meepio.kaer.protocol.Wire;
import meepio.kaer.storage.mapper.ReleaseMapper;
import meepio.kaer.storage.model.SnapshotRow;
import meepio.kaer.storage.model.TargetRow;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** 为控制台和分发服务读取快照，并根据实例的固定分桶计算其当前应见版本。 */
@Service
public class SnapshotService {
    /** 读取快照和与计划一致的目标版本投影。 */
    private final ReleaseMapper releases;
    /** 缓存不可变快照正文，合并同一版本的并发 GetSnapshot 加载。 */
    private final SnapshotContentCache contentCache;

    /** 接入当前机房的快照存储和正文缓存。 */
    public SnapshotService(ReleaseMapper releases, SnapshotContentCache contentCache) {
        this.releases = releases;
        this.contentCache = contentCache;
    }

    /**
     * 返回指定版本的完整原始字节，供 gRPC 拉取或控制台文本查看。
     *
     * <p>正文只在已提交版本上读取，且快照不可变，因此通过缓存减少大字段查询；缺失版本继续保持
     * HTTP 404 语义，不会被缓存成有效内容。</p>
     */
    public byte[] content(String scope, String dataSetId, long version) {
        return contentCache.get(scope, dataSetId, version, () -> {
            SnapshotRow row = releases.snapshot(scope, dataSetId, version);
            if (row == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "unknown snapshot");
            return row.content;
        });
    }

    /**
     * 按隔离范围、配置集、版本精确查询，缺失时返回 HTTP 404。
     *
     * <p>发布事务会读取同一事务内刚写入但尚未提交的快照做差异与指纹计算，因此这里保持直查数据库，
     * 不进入正文缓存，避免事务回滚后留下尚未提交的缓存内容。</p>
     */
    public SnapshotRow snapshot(String scope, String dataSetId, long version) {
        SnapshotRow row = releases.snapshot(scope, dataSetId, version);
        if (row == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "unknown snapshot");
        return row;
    }

    /** 为该实例生成包含计划修订、内容版本及摘要的通知，尚无匹配快照时返回 null。 */
    public Wire.Target target(String scope, String dataSetId, String instance) {
        return target(scope,dataSetId,instance,"");
    }

    public Wire.Target target(String scope,String dataSetId,String instance,String ip) {
        // 同一 scope、配置集与实例名始终映射到 0 至 99 的同一桶，扩量时已有灰度实例继续命中。
        // 与分发侧 TargetPlan 共用同一分桶实现，避免内存计算和数据库校验出现桶号分叉。
        int bucket = TargetPlan.bucket(scope, dataSetId, instance);
        TargetRow target = releases.target(scope, dataSetId, bucket, ip);
        return target == null ? null : Wire.Target.newBuilder().setDataSetId(dataSetId)
                .setGeneration(target.generation).setRevision(target.revision).setVersion(target.version)
                .setSha256(target.digest == null ? "" : target.digest).setRevoked(target.revoked).build();
    }

}
