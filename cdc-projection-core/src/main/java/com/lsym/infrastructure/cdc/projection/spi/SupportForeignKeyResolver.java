package com.lsym.infrastructure.cdc.projection.spi;

import java.util.List;

/**
 * SUPPORT 关联列值 → 根聚合键反查 SPI（路由层，可选）。
 *
 * <p>SUPPORT 源表自身变更事件只携带自身关联列的值（如 {@code fulfillment_no}），
 * 而任务登记、事件缓存与读表写入一律按「根聚合键值」（如 {@code delivery_order_no}）
 * 定位。路由引擎在登记前调用本 SPI 完成反查，把 SUPPORT 关联列值翻译成根聚合键值，
 * 使 SUPPORT 自身变更能端到端生效。</p>
 *
 * <p><b>1:N 扇出</b>：一个关联列值可能命中多个父行，反查返回全部命中结果，
 * 路由引擎为每个根聚合键各登记一个任务，同一 SUPPORT 变更扇出到它所属的全部根聚合。</p>
 *
 * <p><b>语义约定</b>：</p>
 * <ul>
 *   <li>返回非空列表：反查成功，每个元素登记一个投影任务；</li>
 *   <li>返回空列表：数据层面反查不到（父行尚不存在等），路由引擎计入
 *       {@code resolve-aggregate} 丢弃并告警，交由定时对账兜底；</li>
 *   <li>抛出 {@code RuntimeException}（如数据源不可用）：由登记链路捕获重试，
 *       最终转 MQ 重投，不得静默丢事件。</li>
 * </ul>
 *
 * <p>默认不提供实现；starter 提供基于源库回读的 {@code JdbcSupportForeignKeyResolver}，
 * 消费方亦可自定义（如读缓存、读注册中心）。</p>
 *
 * @author lsym
 */
public interface SupportForeignKeyResolver {

    /**
     * 把 SUPPORT 关联列值反查为它所属的全部父行（根聚合键 + 真实租户）。
     *
     * <p>实现按 {@code lookup.parentTable()} 查询，一次取回两列：
     * {@code SELECT <rootAggregateKeyColumn>, <tenantColumn> FROM <parentTable>
     * WHERE <parentForeignKeyColumn> = ?}。租户列与根聚合键列来自同一行，
     * 保证每个根聚合键拿到自己那一行的真实租户，1:N 扇出下不会串租户。</p>
     *
     * <p>反查不附加租户谓词——无租户列的共享/履约级扩展表本就无法按租户过滤。</p>
     *
     * @param projectionCode  投影编码，用于多数据源场景解析源库连接
     * @param lookup          反查元数据（父表、父表关联列、根聚合键列、父表租户列），非空
     * @param foreignKeyValue SUPPORT 关联列值（事件行中该列的取值），非空
     * @return 命中的父行清单；数据层面反查不到返回空列表
     */
    List<SupportParentHit> resolveParents(String projectionCode, SupportParentLookup lookup,
                                          String foreignKeyValue);
}
