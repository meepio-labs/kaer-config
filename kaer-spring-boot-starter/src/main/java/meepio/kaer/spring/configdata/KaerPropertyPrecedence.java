package meepio.kaer.spring.configdata;

import meepio.kaer.client.KaerConfig;
import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.boot.env.OriginTrackedMapPropertySource;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySource;

/** 配置导入完成后，按部署侧设置调整 Kaer 属性源相对于 Boot 配置文件的位置。 */
public class KaerPropertyPrecedence implements EnvironmentPostProcessor, Ordered {
    /** 沿用 Boot 顺序、本地配置文件优先或 Kaer 属性源优先。 */
    private enum Mode { SPRING_DEFAULT, LOCAL_FIRST, KAER_FIRST }

    /** 排在 Boot 配置数据处理器之后，此时本地文件和远程属性源均已加入环境。 */
    @Override
    public int getOrder() {
        return ConfigDataEnvironmentPostProcessor.ORDER + 1;
    }

    /** 只从部署侧属性源读取优先级选项，以本地配置文件为锚点移动远程源，并保持多个远程源的相对顺序。 */
    @Override
    public void postProcessEnvironment(ConfigurableEnvironment env, SpringApplication app) {
        MutablePropertySources sources = env.getPropertySources();
        // 排除远程属性源和 Boot 的聚合代理，防止远程配置修改自己的优先级选项。
        List<PropertySource<?>> deployment = new ArrayList<>();
        List<PropertySource<?>> remote = new ArrayList<>();
        // 记录本地配置文档在环境中的先后顺序，供两个优先级模式分别取首尾锚点。
        List<String> files = new ArrayList<>();
        for (PropertySource<?> source : sources) {
            if (ConfigurationPropertySources.isAttachedConfigurationPropertySource(source)) continue;
            if (source.getSource() instanceof KaerConfig) {
                remote.add(source);
            } else {
                deployment.add(source);
                if (source instanceof OriginTrackedMapPropertySource && source.getName().startsWith("Config resource '")) {
                    files.add(source.getName());
                }
            }
        }
        if (remote.isEmpty()) return;
        Mode mode = new Binder(ConfigurationPropertySources.from(deployment))
                .bind("kaer.property-precedence", Mode.class).orElse(Mode.SPRING_DEFAULT);
        if (mode == Mode.SPRING_DEFAULT || files.isEmpty()) return;
        if (mode == Mode.KAER_FIRST) {
            String firstFile = files.get(0);
            for (PropertySource<?> source : remote) sources.addBefore(firstFile, source);
        } else {
            // 每插入一个远程源就后移锚点，避免多次插入同一位置导致配置集顺序倒置。
            String anchor = files.get(files.size() - 1);
            for (PropertySource<?> source : remote) {
                sources.addAfter(anchor, source);
                anchor = source.getName();
            }
        }
    }
}
