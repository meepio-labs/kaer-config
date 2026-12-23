package meepio.kaer.spring.configdata;

import meepio.kaer.client.*;
import java.io.IOException;
import java.nio.file.Paths;
import meepio.kaer.spring.KaerSpringSources;
import org.springframework.boot.context.config.*;
import org.springframework.boot.context.properties.bind.Binder;

/** Boot 配置导入阶段创建客户端，每个配置集暴露一个实时读取 SDK 快照的属性源。 */
public final class KaerConfigLoader implements ConfigDataLoader<KaerLocationResolver.Resource> {
    /** 为本次导入建立订阅，等待初始快照，再移交给应用上下文管理关闭和动态刷新。 */
    public ConfigData load(ConfigDataLoaderContext ctx,KaerLocationResolver.Resource resource) throws IOException {
        Binder cfg=resource.binder;
        KaerClient client=new KaerClient(new DirectEndpoints(required(cfg,"endpoints"), cfg.bind("kaer.local-zone",String.class).orElse("")),required(cfg,"token"),
                required(cfg,"instance"),cfg.bind("kaer.tls",Boolean.class).orElse(true),
                Paths.get(cfg.bind("kaer.cache-dir",String.class).orElse(".kaer-cache")),
                EndpointLoadBalancers.named(cfg.bind("kaer.load-balancer",String.class).orElse("random")),
                cfg.bind("kaer.cache-scope",String.class).orElse(""));
        try {
            KaerSpringSources sources = new KaerSpringSources(client, resource.dataSetIds.split("\\+", -1));
            sources.start(cfg.bind("kaer.startup-timeout-ms",Long.class).orElse(5000L),
                    cfg.bind("kaer.cache-max-age-ms",Long.class).orElse(0L));
            ctx.getBootstrapContext().addCloseListener(event -> sources.attach(event.getApplicationContext()));
            return new ConfigData(sources.getPropertySources());
        } catch (Exception e) { client.close(); throw new IOException("Could not load Kaer Config",e); }
    }
    /** 读取创建直连客户端必需的部署参数，缺失时报告完整配置键名。 */
    private String required(Binder binder,String name) {
        return binder.bind("kaer."+name,String.class)
                .orElseThrow(()->new IllegalArgumentException("missing kaer."+name));
    }
}
