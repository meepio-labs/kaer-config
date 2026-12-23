package meepio.kaer.spring.configdata;

import org.springframework.boot.context.config.*;
import org.springframework.boot.context.properties.bind.Binder;
import java.util.*;

/** 识别 spring.config.import 中的 kaer: 位置，产生交给加载器的资源描述。 */
public final class KaerLocationResolver implements ConfigDataLocationResolver<KaerLocationResolver.Resource> {
    /** 返回当前位置是否使用 Kaer 专属前缀。 */
    public boolean isResolvable(ConfigDataLocationResolverContext ctx,ConfigDataLocation loc) { return loc.hasPrefix("kaer:"); }
    /** 保留配置集串和启动阶段的 Binder，由加载器解析连接参数并建立订阅。 */
    public List<Resource> resolve(ConfigDataLocationResolverContext ctx,ConfigDataLocation loc) {
        return Collections.singletonList(new Resource(loc.getNonPrefixedValue("kaer:"),ctx.getBinder()));
    }
    /** 一次导入的资源标识，Boot 可按配置集串比较和去重。 */
    public static final class Resource extends ConfigDataResource {
        /** 前缀后的原始配置集串，多个配置集以加号连接。 */
        final String dataSetIds;
        /** 解析本次导入位置时可用的启动配置绑定器。 */
        final Binder binder;
        /** 保存集串及启动阶段的参数查询入口。 */
        Resource(String dataSetIds,Binder binder) { this.dataSetIds=dataSetIds; this.binder=binder; }
        /** 同一原始集串视作相同的导入资源。 */
        public boolean equals(Object o) { return o instanceof Resource && dataSetIds.equals(((Resource)o).dataSetIds); }
        /** 使用与 equals 一致的配置集串计算散列值。 */
        public int hashCode() { return dataSetIds.hashCode(); }
    }
}
