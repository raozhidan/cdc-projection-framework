package com.lsym.infrastructure.cdc.projection.spi;

/**
 * 跨实例任务通知 SPI。
 *
 * <p>Registrar 合并登记成功后发布一条"有新任务"的信号；
 * 其他节点的监听实现收到信号后唤醒对应 Worker 立即扫描，
 * 作为对周期保底扫描的低延迟补充。</p>
 *
 * <p>通知是不可靠的：发布失败仅记录日志，正确性由周期保底扫描兜底。</p>
 *
 * @author lsym
 */
public interface ProjectionNotifier {

    /** 空实现：不发任何通知。 */
    ProjectionNotifier NOOP = (projectionCode, tenantId, aggregateId) -> { };

    /**
     * 通知某个聚合有新任务登记。
     *
     * @param projectionCode 投影编码
     * @param tenantId       租户
     * @param aggregateId    聚合根
     */
    void notifyReady(String projectionCode, Long tenantId, String aggregateId);
}
