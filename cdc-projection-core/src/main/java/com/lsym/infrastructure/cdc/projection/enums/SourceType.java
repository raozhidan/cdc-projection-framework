package com.lsym.infrastructure.cdc.projection.enums;

/**
 * 投影任务来源类型（任务表 source_type 列语义）。
 *
 * <p>用于运维区分任务来源，不参与任务排序与领取逻辑。</p>
 *
 * @author lsym
 */
public enum SourceType {

    /**
     * CDC 行变更登记
     */
    CDC,
    /**
     * 人工修复登记
     */
    REPAIR,
    /**
     * Reconcile 对账差异登记
     */
    RECONCILE,
    /**
     * 存量迁移补登记
     */
    MIGRATION
}
