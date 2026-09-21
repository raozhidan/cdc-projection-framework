package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;

/**
 * 一致快照回读 SPI，由消费方实现。
 *
 * <p>必须在一个一致读事务中读取组成投影的 Owner 主表、从表和扩展事实，
 * 并在读取前后复核 Owner Version，变化时返回非 READY 结果。
 * 读取失败或上游未就绪返回 {@link SnapshotResult#builder()}.
 * {@code outcome(DEPENDENCY_UNRESOLVED)}。</p>
 *
 * @param <P> 投影快照类型
 * @author lsym
 */
public interface SnapshotLoader<P> {

    /**
     * 在一致读事务中加载聚合完整快照。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @return 快照结果
     */
    SnapshotResult<P> load(Long tenantId, String aggregateId);
}
