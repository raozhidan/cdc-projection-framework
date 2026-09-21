package com.lsym.infrastructure.cdc.projection.spi;

/**
 * 大集合代次重建策略 SPI，由消费方按需实现。
 *
 * <p>大集合读表在不可见 Generation 中整体构建新数据集，
 * 完成后短事务切换可见代次；构建期间新变更通过正常任务表登记不阻塞，
 * 完成后由正常 Worker 追赶。</p>
 *
 * @param <P> 投影快照类型
 * @author lsym
 */
public interface RebuildStrategy<P> {

    /**
     * 创建新不可见 Generation。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @return Generation 标识
     */
    String prepareGeneration(Long tenantId, String aggregateId);

    /**
     * 向不可见 Generation 写入重建数据。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @param generation  Generation 标识
     * @param snapshot    一致快照
     */
    void buildInto(Long tenantId, String aggregateId, String generation, P snapshot);

    /**
     * 原子切换可见代次（校验当前 Watermark）。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @param generation  Generation 标识
     * @return true 表示切换成功
     */
    boolean switchGeneration(Long tenantId, String aggregateId, String generation);

    /**
     * 废弃不可见 Generation。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @param generation  Generation 标识
     */
    void abortGeneration(Long tenantId, String aggregateId, String generation);

    /**
     * 续建中断的不可见 Generation。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @param generation  Generation 标识
     * @return true 表示可续建
     */
    boolean resumeGeneration(Long tenantId, String aggregateId, String generation);
}
