package com.lsym.infrastructure.cdc.projection.spi;

/**
 * Reconcile 对账 SPI，由消费方实现。
 *
 * <p>给定聚合，比较 Owner 与 Query 的差异并返回差异描述。
 * ReconcileScanner 发现差异时通过统一 Registrar 登记 ALL Scope 任务
 * （sourceType=RECONCILE），差异修复必须走正常 Worker 路径，不直接改 Query。</p>
 *
 * @author lsym
 */
public interface ReconcileChecker {

    /**
     * 比较 Owner 与 Query 的差异。
     *
     * @param tenantId    租户
     * @param aggregateId 聚合根标识
     * @return 差异描述；无差异返回 null 或空字符串
     */
    String checkDiff(Long tenantId, String aggregateId);
}
