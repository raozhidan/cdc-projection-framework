package com.lsym.infrastructure.cdc.projection.spi;

/**
 * 代次重建中查询 SPI，供任务领取排除正在重建的聚合。
 *
 * <p>只读查询接口，不修改任务状态与 Generation 数据。
 * 实现可以是独立的标记表、Redis 键或 Generation 控制表中的状态字段；
 * 标记泄漏会导致受影响聚合永久不领取，必须配套标记过期与告警。</p>
 *
 * @author lsym
 */
public interface RebuildInflightProvider {

    /**
     * 查询聚合是否正在代次重建中。
     *
     * @param projectionCode 投影编码
     * @param tenantId       租户
     * @param aggregateId    聚合根标识
     * @return true 表示重建中，领取应排除
     */
    boolean isRebuilding(String projectionCode, Long tenantId, String aggregateId);
}
