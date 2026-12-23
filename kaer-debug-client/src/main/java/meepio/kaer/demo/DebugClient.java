package meepio.kaer.demo;

import meepio.kaer.core.annotation.KaerListener;
import meepio.kaer.core.annotation.KaerJsonValue;
import meepio.kaer.core.annotation.KaerValue;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import java.util.concurrent.CountDownLatch;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 本地调试客户端：显示 order 集中字符串与 JSON 字段的初始值，以及每次刷新后的字段和事件。 */
@SpringBootApplication
public class DebugClient implements CommandLineRunner {
    /** 字符串配置样例；切换到 order.timeout 演示普通值注入与刷新。 */
    @KaerValue(dataSetId = "order", key = "timeout", defaultValue = "3s")
    private volatile String timeout;
    /** JSON 配置样例；将整段 JSON 反序列化为 Profile Java 对象。 */
    @KaerJsonValue(dataSetId = "order", key = "profile",
            defaultValue = "{\"name\":\"hello world\",\"type\":\"java\"}")
    private volatile Profile profile;

    public static void main(String[] args) {
        SpringApplication.run(DebugClient.class, args);
    }

    @Override
    public void run(String... args) throws InterruptedException {
        System.out.println("Initial order.timeout = " + timeout);
        System.out.println("Initial order.profile = " + profile);
        new CountDownLatch(1).await();
    }

    @KaerListener(dataSetId = "order", keys = "timeout")
    public void timeoutChanged(KaerConfigChangedEvent event) {
        System.out.printf("order.timeout %s -> %s, bound = %s%n",
                event.getChange("timeout").getOldValue(), event.getChange("timeout").getNewValue(), timeout);
    }

    /** 监听 JSON 配置变化，打印原始文本差异与反序列化后的绑定对象。 */
    @KaerListener(dataSetId = "order", keys = "profile")
    public void profileChanged(KaerConfigChangedEvent event) {
        System.out.printf("order.profile %s -> %s, bound = %s%n",
                event.getChange("profile").getOldValue(), event.getChange("profile").getNewValue(), profile);
    }
}
