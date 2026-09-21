package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.spi.ProjectionShardStrategy;

/**
 * 不分片策略，{@link ProjectionShardStrategy} 的默认实现。
 *
 * <p>所有聚合恒归属分片 {@code 0}，分片总数恒为 {@code 1}。
 * 适用于单实例 Worker 或不需要按分片收窄 Reconcile 扫描范围的应用。</p>
 *
 * <p>本实现无状态且不可变，可安全地在多线程与多 Worker 之间共享。</p>
 *
 * @author lsym
 */
public class NoShardProjectionShardStrategy implements ProjectionShardStrategy {

    /**
     * 唯一分片标识
     */
    private static final int SINGLE_SHARD = 0;

    /**
     * 唯一分片总数
     */
    private static final int SINGLE_SHARD_COUNT = 1;

    /**
     * 恒返回唯一分片 {@code 0}。
     *
     * @param tenantId    租户，本实现不读取
     * @param aggregateId 聚合根标识，本实现不读取
     * @return 固定返回 0
     */
    @Override
    public int shardOf(Long tenantId, String aggregateId) {
        return SINGLE_SHARD;
    }

    /**
     * 恒返回分片总数 {@code 1}。
     *
     * @return 固定返回 1
     */
    @Override
    public int shardCount() {
        return SINGLE_SHARD_COUNT;
    }
}
