package com.lsym.infrastructure.cdc.projection.spi;

/**
 * 聚合到分片的映射策略 SPI。
 *
 * <p>组件提供默认实现 {@code NoShard}（不分片）与 {@code HashByAggregate}
 * （按聚合哈希分片，供 Reconcile 扫描收窄与 Worker 扩展）。</p>
 *
 * @author lsym
 */
public interface ProjectionShardStrategy {

    /**
     * 计算聚合所属分片。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @return 分片标识，NoShard 恒为 0
     */
    int shardOf(Long tenantId, String aggregateId);

    /**
     * 分片总数。
     *
     * @return 分片数，NoShard 为 1
     */
    int shardCount();
}
