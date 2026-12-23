package meepio.kaer.demo;

import meepio.kaer.core.annotation.KaerListener;
import meepio.kaer.core.annotation.KaerValue;
import meepio.kaer.core.listener.KaerConfigChangedEvent;
import java.util.concurrent.CountDownLatch;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 本地调试客户端：显示 order.timeout 的初始值，以及每次刷新后的字段和事件。 */
@SpringBootApplication
public class DebugClient implements CommandLineRunner {
    @KaerValue(dataSetId = "order", key = "timeout", defaultValue = "3s")
    private volatile String timeout;

    public static void main(String[] args) {
        SpringApplication.run(DebugClient.class, args);
    }

    @Override
    public void run(String... args) throws InterruptedException {
        System.out.println("Initial order.timeout = " + timeout);
        new CountDownLatch(1).await();
    }

    @KaerListener(dataSetId = "order", keys = "timeout")
    public void timeoutChanged(KaerConfigChangedEvent event) {
        System.out.printf("order.timeout %s -> %s, bound = %s%n",
                event.getChange("timeout").getOldValue(), event.getChange("timeout").getNewValue(), timeout);
    }
}
