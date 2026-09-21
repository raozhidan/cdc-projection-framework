package com.lsym.infrastructure.cdc.projection.model;

/**
 * 聚合引用（租户 + 聚合根标识）。
 *
 * <p>用于对账扫描、任务重放等「按聚合定位」的场景：这类场景不携带行变更镜像，
 * 只需要唯一指向某租户下的某个聚合根，交由正常 Worker 路径回源重算。</p>
 *
 * <p>{@code tenantId} 不允许为空——任务表按 {@code tenantId:aggregateId} 定位任务，
 * 单租户场景请显式传 {@code 0L}（与仓库「非租户场景 tenantId=0」约定一致）。</p>
 *
 * @param tenantId    租户标识，不允许为空
 * @param aggregateId 聚合根标识，不允许空白
 * @author lsym
 */
public record AggregateRef(Long tenantId, String aggregateId) {

    /**
     * 紧凑构造器：校验并归一化聚合引用。
     *
     * @throws IllegalArgumentException 租户标识为空或聚合根标识为空白时抛出
     */
    public AggregateRef {
        if (tenantId == null) {
            throw new IllegalArgumentException("聚合引用的租户标识不能为空；单租户场景请显式传 0");
        }
        if (aggregateId == null || aggregateId.isBlank()) {
            throw new IllegalArgumentException("聚合引用的聚合根标识不能为空");
        }
        aggregateId = aggregateId.trim();
    }
}
