package meepio.kaer.spring;

import meepio.kaer.client.KaerClient;
import meepio.kaer.client.KaerConfig;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.PropertySource;

/** 普通 Spring 和 Boot 共用的接入入口。属性源实时读取 SDK 快照，启动与注册顺序由容器适配器管理。 */
public final class KaerSpringSources {
    // 方括号使含点的 ID 和含点的键也能无歧义拆分。
    private static final Pattern QUALIFIED = Pattern.compile("\\[([a-zA-Z0-9_.-]{1,128})\\]\\.(.+)", Pattern.DOTALL);

    /** 属性源和热刷新登记共用相同的限定名规则，匹配组依次是数据集 ID 和原始键。 */
    public static Matcher qualifiedName(String name) {
        return QUALIFIED.matcher(name);
    }

    private final KaerClient client;
    private final KaerRefreshBridge refresh = new KaerRefreshBridge();
    private final List<PropertySource<?>> sources = new ArrayList<>();

    /** 在客户端启动前登记配置集；同一客户端可以通过一条 Watch 流订阅多个集。 */
    public KaerSpringSources(KaerClient client, String... dataSetIds) {
        this(client, dataSetIds, new String[0]);
    }

    KaerSpringSources(KaerClient client, String[] required, String[] optional) {
        this.client = client;
        for (String id : required) addSource(id, false);
        for (String id : optional) addSource(id, true);
    }

    private void addSource(String dataSetId, boolean optional) {
        if (optional) client.subscribeOptional(dataSetId);
        else client.subscribe(dataSetId);
        KaerConfig config = client.getConfig(dataSetId);
        config.onChange(event -> {
            if (event.isInitial() && !optional) return;
            refresh.deliver(event);
        });
        final String prefix = "[" + dataSetId + "].";
        sources.add(new EnumerablePropertySource<KaerConfig>("kaer:" + dataSetId, config) {
            @Override public String[] getPropertyNames() {
                List<String> names = new ArrayList<>();
                Map<String,String> snapshot = client.current(dataSetId);
                if (snapshot == null) return new String[0];
                for (String key : snapshot.keySet()) {
                    // 限定名格式是保留语法；同形的原始键仍可通过其所属数据集精确读取。
                    if (!qualifiedName(key).matches()) names.add(key);
                    names.add(prefix + key);
                }
                return names.toArray(new String[0]);
            }
            @Override public Object getProperty(String key) {
                Map<String,String> snapshot = client.current(dataSetId);
                if (snapshot == null) return null;
                Matcher qualified = qualifiedName(key);
                if (!qualified.matches()) return snapshot.get(key);
                if (!dataSetId.equals(qualified.group(1))) return null;
                return snapshot.get(qualified.group(2));
            }
        });
    }

    public void start(long timeout, long cacheAge) throws Exception {
        try {
            client.start(timeout, cacheAge);
        } catch (Exception failure) {
            close();
            throw failure;
        }
    }

    /** 先解除等待 Spring 就绪的回调，再停止 SDK 的 Watch 和通知队列。 */
    void close() {
        refresh.close();
        client.close();
    }

    /** 返回实时读取 SDK 快照的属性源；调用方决定它们与本地配置的相对位置。 */
    public List<PropertySource<?>> getPropertySources() {
        return Collections.unmodifiableList(sources);
    }

    /** 在 refresh 之前绑定事件及关闭回调，让启动期间的变更在 Bean 准备好后交付。 */
    public void attach(ConfigurableApplicationContext context) {
        for (PropertySource<?> property : sources) {
            String name = property.getName();
            if (context.getBeanFactory().containsBean(name)) {
                close();
                throw new IllegalStateException("Duplicate Kaer config bean: " + name);
            }
            context.getBeanFactory().registerSingleton(name, property.getSource());
        }
        refresh.attach(context);
        context.addApplicationListener((ContextClosedEvent event) -> {
            if (event.getApplicationContext() == context) close();
        });
    }
}
