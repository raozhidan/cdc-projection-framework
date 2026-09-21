package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;

/**
 * 读表写入 SPI（CAS 协议），由消费方实现，是唯一的 Query 写入入口。
 *
 * <p>写入必须携带候选水位（Task Revision）、候选 Owner Version 与 Writer Epoch，
 * 拒绝旧 Watermark、旧 Owner Version 和旧 Writer Epoch 的覆盖写。
 * Query 业务数据与水位在同一个 Query 本地事务提交。</p>
 *
 * @param <P> 投影快照类型
 * @author lsym
 */
public interface QueryWriter<P> {

    /**
     * 将候选快照以 CAS 语义写入读表。
     *
     * @param tenantId           租户
     * @param aggregateId        聚合根标识
     * @param snapshot           一致快照
     * @param candidateOwnerVersion 候选 Owner Version
     * @param candidateRevision  候选 Task Revision（候选水位）
     * @param candidateWriterEpoch 候选 Writer Epoch
     * @return 写入结果
     */
    ProjectionWriteResult write(Long tenantId, String aggregateId, P snapshot,
                                Long candidateOwnerVersion, Long candidateRevision,
                                Integer candidateWriterEpoch);
}
