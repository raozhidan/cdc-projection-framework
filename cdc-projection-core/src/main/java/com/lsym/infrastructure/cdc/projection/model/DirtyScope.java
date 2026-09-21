package com.lsym.infrastructure.cdc.projection.model;

/**
 * Dirty Scope 位图常量与工具。
 *
 * <p>由消费方 {@link com.lsym.infrastructure.cdc.projection.spi.DirtyScopeResolver}
 * 按变更列返回，合并登记时按位或。首期执行统一聚合级重建，
 * 位图只服务合并语义和监控，不做局部 Scope 写。</p>
 *
 * <p>常量命名以 {@link com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole}
 * 为基准，不再使用 OMS 头/行/扩展领域词汇。位值保持不变，Redis 中已存储的
 * dirtyScope 整数完全兼容。</p>
 *
 * @author lsym
 */
public final class DirtyScope {

    /** 根目标 BASE 源变更：主数据更新或删除，需要重算根读表行。 */
    public static final int SCOPE_BASE = 0b001;

    /** childTarget 的 BASE 源变更：明细行增删改，需要重算对应子读表。 */
    public static final int SCOPE_CHILD = 0b010;

    /** SUPPORT 源变更：补列来源变化；删除时会退化为全量回溯以清空缺失列。 */
    public static final int SCOPE_SUPPORT = 0b100;

    /** 全量重建（默认），无法判断影响范围时返回。 */
    public static final int SCOPE_ALL = 0b111;

    private DirtyScope() {
    }

    /**
     * 合并两个 Scope 位图（按位或）。
     *
     * @param left  左值
     * @param right 右值
     * @return 合并结果
     */
    public static int merge(int left, int right) {
        return left | right;
    }

    /**
     * 判断 Scope 位图是否包含全量重建标志。
     *
     * @param scope Scope 位图
     * @return true 表示包含 ALL
     */
    public static boolean isAll(int scope) {
        return (scope & SCOPE_ALL) == SCOPE_ALL;
    }
}
