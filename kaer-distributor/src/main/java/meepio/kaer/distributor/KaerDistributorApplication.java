package meepio.kaer.distributor;

import meepio.kaer.storage.StorageConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Kaer 配置分发面进程入口。
 *
 * <p>分发面承载客户端 gRPC Watch 双向流与 GetSnapshot 快照拉取，按 target_change 增量刷新订阅目标，
 * 接收实例上报并维护在线状态和上下线日志。该进程不注册管理端控制台 API，
 * 但仍暴露 HTTP 端口用于节点健康与 {@code /internal/metrics} 指标抓取。</p>
 *
 * <p>开启定时调度用于在线超时扫描和过期报告清理，这些任务放在分发面可保证管理面重启时
 * 实例离线判定仍持续运行。</p>
 */
@Import(StorageConfiguration.class)
@EnableScheduling
@SpringBootApplication(scanBasePackages = "meepio.kaer.server")
public class KaerDistributorApplication {
    /** 启动配置分发 gRPC 服务、在线状态维护任务和节点指标端点。 */
    public static void main(String[] args) {
        SpringApplication.run(KaerDistributorApplication.class, args);
    }
}
