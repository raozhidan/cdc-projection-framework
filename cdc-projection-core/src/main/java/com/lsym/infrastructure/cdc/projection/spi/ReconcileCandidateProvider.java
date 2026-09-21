package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.model.ReconcileBatch;

/**
 * 对账候选提供者 SPI，由消费方实现。
 *
 * <p>对账扫描器（{@code ReconcileScanner}）按投影周期调用本 SPI 拉取「待对账的聚合」，
 * 再交由 {@link ReconcileChecker} 比对 Owner 与 Query。候选来源由消费方决定，常见实现包括：
 * 按主键区间分页遍历、只扫描近期活跃聚合、按比例抽样等。</p>
 *
 * <p><b>游标契约</b>：{@code cursor} 为 null 表示从头开始；
 * {@link ReconcileBatch#nextCursor()} 为 null 或空白表示本轮遍历结束（下轮从头开始）。
 * 实现必须保证游标单调推进，否则扫描器会反复对账同一批候选。</p>
 *
 * <p><b>多投影路由</b>：同一进程存在多个投影时，实现类应同时实现 {@link ProjectionBound}
 * 声明所属投影编码；只有一个未绑定实现时作为全部投影的默认实现。</p>
 *
 * <p><b>边界</b>：本 SPI 只负责产出候选，不得在实现中直接修改 Query 读表——
 * 差异修复必须由 {@link ReconcileChecker} 判定后经统一登记走正常 Worker 路径。</p>
 *
 * @author lsym
 */
public interface ReconcileCandidateProvider {

    /**
     * 拉取一批待对账的聚合候选。
     *
     * @param projectionCode 投影编码，不允许为空
     * @param cursor         游标，null 表示从头开始
     * @param limit          本批最大候选数，必须为正
     * @return 候选批次，不允许为 null（无候选时返回 {@link ReconcileBatch#empty()}）
     */
    ReconcileBatch fetch(String projectionCode, String cursor, int limit);
}
