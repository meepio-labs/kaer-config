package meepio.kaer.control;

import meepio.kaer.storage.StorageConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

/**
 * Kaer 控制面进程入口。
 *
 * <p>控制面负责浏览器管理 API、工作空间鉴权、草稿与历史、审批发布、回滚、站点复制以及实例列表查询，
 * 不建立客户端 gRPC 分发连接。管理员和设备通过 {@code kaer-console} 访问本进程的 HTTP 端口，
 * 客户端配置拉取与订阅通知由独立的 {@code kaer-distributor} 进程承载。</p>
 *
 * <p>{@code scanBasePackages} 指向共享的 {@code meepio.kaer.server} 包，保证控制面只加载
 * 公共组件和本模块打包进去的控制面 Bean；分发面类不会出现在控制面的类路径中。</p>
 */
@Import(StorageConfiguration.class)
@SpringBootApplication(scanBasePackages = "meepio.kaer.server")
public class KaerControlApplication {
    /** 启动控制面 HTTP 服务和配置管理相关 Bean。 */
    public static void main(String[] args) {
        SpringApplication.run(KaerControlApplication.class, args);
    }
}
