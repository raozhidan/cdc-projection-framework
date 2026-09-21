package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.spi.ProjectionShardStrategy;

/**
 * 按聚合根哈希分片策略，{@link ProjectionShardStrategy} 的默认实现之一。
 *
 * <p>分片计算为 {@code Math.floorMod(aggregateId.hashCode(), shardCount)}，
 * 使用 {@code floorMod} 而非 {@code %} 以保证 {@code hashCode()} 为负数时
 * 分片结果仍落在 {@code [0, shardCount)} 区间内。</p>
 *
 * <p>租户不参与分片计算：同一聚合根在任意租户下落在同一分片，
 * 与仓库内“租户不进入分片计算”的既有约定保持一致，避免租户维度倾斜。</p>
 *
 * <p>分片数是运行期扫描收窄参数，不是持久化字段。调整分片数会改变聚合到分片的
 * 映射关系，多实例部署时必须全量滚动重启后再生效，不支持部分实例使用不同分片数。</p>
 *
 * <p>本实现无状态且不可变，可安全地在多线程与多 Worker 之间共享。</p>
 *
 * @author lsym
 */
public class HashByAggregateProjectionShardStrategy implements ProjectionShardStrategy {

    /**
     * 默认分片总数
     */
    public static final int DEFAULT_SHARD_COUNT = 16;

    /**
     * 分片总数
     */
    private final int shardCount;

    /**
     * 使用默认分片总数 {@value #DEFAULT_SHARD_COUNT} 构造策略。
     */
    public HashByAggregateProjectionShardStrategy() {
        this(DEFAULT_SHARD_COUNT);
    }

    /**
     * 使用自定义分片总数构造策略。
     *
     * @param shardCount 分片总数，必须大于 0
     * @throws IllegalArgumentException 分片总数不大于 0 时抛出
     */
    public HashByAggregateProjectionShardStrategy(int shardCount) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("哈希分片策略的分片总数必须大于 0, 当前值: " + shardCount);
        }
        this.shardCount = shardCount;
    }

    /**
     * 按聚合根标识哈希计算所属分片。
     *
     * @param tenantId    租户，本实现不参与计算
     * @param aggregateId 聚合根标识，不允许为空
     * @return 分片标识，取值区间 {@code [0, shardCount)}
     * @throws IllegalArgumentException 聚合根标识为空时抛出
     */
    @Override
    public int shardOf(Long tenantId, String aggregateId) {
        if (aggregateId == null) {
            throw new IllegalArgumentException("哈希分片策略的聚合根标识不能为空");
        }
        return Math.floorMod(aggregateId.hashCode(), shardCount);
    }

    /**
     * 返回构造时传入的分片总数。
     *
     * @return 分片总数
     */
    @Override
    public int shardCount() {
        return shardCount;
    }
}
