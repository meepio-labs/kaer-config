package meepio.kaer.server.event;

import java.util.List;

/**
 * 分发节点对端地址目录扩展点。
 *
 * <p>默认使用 {@code kaer.distribution.event-sync.peers} 静态配置；接入注册中心后可提供一个
 * 自定义 Bean 覆盖静态列表，使事件同步跟随最新分发节点拓扑。目录返回空列表表示当前没有对端，
 * 抛出异常时调用方会回退到静态配置并通过日志节流暴露故障。</p>
 */
public interface DistributionPeerDirectory {
    /** 返回当前可投递的分发节点基础地址列表，例如 {@code http://10.0.0.11:8081}。 */
    List<String> peers();
}
