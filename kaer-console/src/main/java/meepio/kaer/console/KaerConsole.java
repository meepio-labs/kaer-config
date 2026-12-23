package meepio.kaer.console;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 独立控制台入口。Spring MVC 从 classpath:/static/ 提供编译好的 Vue 页面。 */
@SpringBootApplication
public class KaerConsole {
    public static void main(String[] args) {
        SpringApplication.run(KaerConsole.class, args);
    }
}
