package meepio.kaer.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 配置中心的 Spring Boot 启动类，显式导入独立 storage 模块的 MyBatis 配置。 */
@org.springframework.context.annotation.Import(meepio.kaer.storage.StorageConfiguration.class)
@org.springframework.scheduling.annotation.EnableScheduling
@SpringBootApplication
public class KaerServer {
    /** 启动管理端 HTTP 服务和由 Spring 托管的分发组件。 */
    public static void main(String[] args) {
        SpringApplication.run(KaerServer.class, args);
    }
}
