package com.lsym.infrastructure.cdc.projection.spi;

/**
 * SUPPORT 关联列值反查命中的一个父行。
 *
 * <p>承载反查结果的两项：该父行的根聚合键列值，以及该父行的真实租户。
 * 租户一并返回是因为无租户列的 SUPPORT 源表在路由期会被落到默认租户 0L，
 * 而它所属的根 BASE 源表带真实租户；按 0L 过滤根回源查询会命中不到行。</p>
 *
 * @param rootAggregateId 根聚合键值，非空
 * @param tenantId        该父行的真实租户；父表无租户列或读取失败时为 null（由调用方回退）
 */
public record SupportParentHit(String rootAggregateId, Long tenantId) {

    public SupportParentHit {
        if (rootAggregateId == null || rootAggregateId.isBlank()) {
            throw new IllegalArgumentException("SupportParentHit.rootAggregateId 不能为空");
        }
    }
}
