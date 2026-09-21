package com.lsym.infrastructure.cdc.projection.model;

import java.util.List;

/**
 * 对账候选批次，由 {@code ReconcileCandidateProvider} 返回。
 *
 * @param candidates 本批候选聚合，非 null（可为空列表）
 * @param nextCursor 下一批游标；为 null 或空白表示本轮遍历已到末尾，下轮从头开始
 * @author lsym
 */
public record ReconcileBatch(List<AggregateRef> candidates, String nextCursor) {

    /**
     * 紧凑构造器：候选列表防御性拷贝为不可变列表。
     */
    public ReconcileBatch {
        candidates = candidates == null ? List.of() : List.copyOf(candidates);
    }

    /**
     * 本轮遍历是否已到末尾。
     *
     * @return true 表示 {@link #nextCursor()} 为空，扫描器下轮从游标起点重新开始
     */
    public boolean exhausted() {
        return nextCursor == null || nextCursor.isBlank();
    }

    /**
     * 构造空批次（无候选且遍历结束）。
     *
     * @return 空批次
     */
    public static ReconcileBatch empty() {
        return new ReconcileBatch(List.of(), null);
    }
}
