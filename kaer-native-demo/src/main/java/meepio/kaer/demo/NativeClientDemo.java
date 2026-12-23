package meepio.kaer.demo;

import meepio.kaer.client.KaerBootstrap;
import meepio.kaer.client.KaerConfig;
import java.io.BufferedReader;
import java.io.InputStreamReader;

/** 原生 Java 接入示例。连接参数来自 JVM 系统属性或环境变量。 */
public final class NativeClientDemo {
    public static void main(String[] args) throws Exception {
        try (KaerBootstrap bootstrap = KaerBootstrap.start("order")) {
            KaerConfig order = bootstrap.getConfig("order");
            System.out.println("order.timeout = " + order.getString("timeout", "3s"));
            order.onChange("timeout", change -> System.out.printf(
                    "order.timeout %s: %s -> %s%n", change.type, change.previous, change.current));

            // 在控制台发布新值即可观察回调。回车结束调试，同时关闭 Watch 和 SDK 线程。
            System.out.println("Listening for order.timeout changes. Press Enter to exit.");
            new BufferedReader(new InputStreamReader(System.in)).readLine();
        }
    }
}
