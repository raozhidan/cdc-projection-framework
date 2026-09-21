package com.lsym.infrastructure.cdc.projection.spi;

/**
 * SUPPORT 源表「外键 → 根聚合键」反查元数据（启动期静态推导，不可变）。
 *
 * <p><b>背景</b>：Writer / Loader 一律按「根聚合键值」定位读表根行与回源定位
 * （{@code uniqueKeyColumns[0] = aggregateId}）。但 SUPPORT 源表自身变更事件里，
 * 事件行只携带 SUPPORT 自身关联列（如 {@code fulfillment_no}），其取值通常
 * <b>不等于</b>根聚合键值（如 {@code delivery_order_no}）。若直接拿该值当
 * 聚合标识登记，下游按根聚合键回源会 NOT_FOUND。因此在路由登记前，需要把
 * SUPPORT 关联列的值反查成根聚合键值。</p>
 *
 * <p><b>反查语义</b>：以「父表（根 BASE 源表）」为查询对象，按
 * {@code WHERE <parentForeignKeyColumn> = <SUPPORT 关联列值>} 定位父行，
 * 读取父行的 {@code <rootAggregateKeyColumn>} 列，即为根聚合键值。
 * 例如发货单投影按 {@code fulfillment_no='F1'} 查 {@code delivery_order} 表，
 * 读出 {@code delivery_order_no='D1'}。</p>
 *
 * <p><b>1:N 扇出</b>：一个父表关联列值可能命中<b>多个</b>父行。反查器按全部
 * 命中行返回，路由引擎为每一行各登记一个投影任务——同一 SUPPORT 变更因此
 * 会扇出到它所属的全部根聚合。反查不附加租户谓词，按业务关联列定位；
 * 每个命中行返回各自的真实租户，避免用默认租户 0L 去过滤带租户的根回源查询。</p>
 *
 * <p><b>作用域</b>：仅对<b>根级 SUPPORT</b> 构建反查元数据。子级 SUPPORT 的
 * 父行是子行而非根行，根聚合键需经子行二次上溯，当前不构建元数据
 * （端到端依赖定时对账兜底）。</p>
 *
 * @param parentTable            父表（根 BASE 源表）限定名，反查的查询对象，形如 {@code schema.table}
 * @param parentForeignKeyColumn 父表侧关联列名（= SUPPORT 绑定的 parentKey）
 * @param rootAggregateKeyColumn 根聚合键列名（= 根 BASE 绑定的 key），反查要读取的列
 * @param tenantColumn           父表租户列名，反查同时读取以取回真实租户；可空表示父表无租户列
 */
public record SupportParentLookup(
        String parentTable,
        String parentForeignKeyColumn,
        String rootAggregateKeyColumn,
        String tenantColumn
) {

    public SupportParentLookup {
        if (parentTable == null || parentTable.isBlank()) {
            throw new IllegalArgumentException("SupportParentLookup.parentTable 不能为空");
        }
        if (parentForeignKeyColumn == null || parentForeignKeyColumn.isBlank()) {
            throw new IllegalArgumentException("SupportParentLookup.parentForeignKeyColumn 不能为空");
        }
        if (rootAggregateKeyColumn == null || rootAggregateKeyColumn.isBlank()) {
            throw new IllegalArgumentException("SupportParentLookup.rootAggregateKeyColumn 不能为空");
        }
    }
}
