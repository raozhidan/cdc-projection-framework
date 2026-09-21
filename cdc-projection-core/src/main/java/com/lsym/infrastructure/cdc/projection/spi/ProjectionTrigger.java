package com.lsym.infrastructure.cdc.projection.spi;

/**
 * Worker 扫描触发 SPI（事件提速、扫描保底的第二信号）。
 *
 * <p>Registrar 登记成功后通过本地唤醒信号触发（低延迟主路径）；
 * 外部调度中台周期调用各服务调度触发入口（保底路径）。
 * 本地唤醒信号可丢失，周期扫描发现已提交任务，不影响正确性。</p>
 *
 * @author lsym
 */
public interface ProjectionTrigger {

    /**
     * 触发一次 Worker 扫描。
     *
     * @param projectionCode 投影编码，为空时扫描全部
     */
    void triggerScan(String projectionCode);
}
