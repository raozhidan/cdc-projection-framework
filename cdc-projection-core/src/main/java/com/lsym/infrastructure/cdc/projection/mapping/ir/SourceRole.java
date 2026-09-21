package com.lsym.infrastructure.cdc.projection.mapping.ir;

/**
 * 源表在目标图中的语义角色。
 *
 * <p>一张目标读表的每一行数据由两类源表共同构成：</p>
 * <ul>
 *   <li>{@link #BASE}：主数据来源。BASE 与读表行永远一一对应，是这行数据的「身份」；
 *       BASE 源行删除时，对应读表行随之删除。每个目标节点（根 target 与每个 childTarget）
 *       必须恰好声明一个 BASE 绑定。</li>
 *   <li>{@link #SUPPORT}：补充字段来源。SUPPORT 同样与读表行一一对应，但只负责补列或覆盖列；
 *       可以声明多个，按 {@code priority} 顺序合并进读表行。SUPPORT 源行删除时不删读表行，
 *       而是退化为全量回溯重算，让缺失的补列自然置空。</li>
 * </ul>
 *
 * <p>父目标与 childTarget 之间的 1:N 关系不由角色表达，而是由 childTarget 树结构本身表达：
 * 每个 childTarget 自身也是「一个 BASE + 若干 SUPPORT + 可选递归 childTarget」的同构节点。
 * 因此本枚举只有两个值，不存在基数或删除策略配置——语义完全由角色推导。</p>
 */
public enum SourceRole {
    /** 主数据来源：与读表行 1:1，删除即删行；每个目标节点恰好一个。 */
    BASE,
    /** 补充字段来源：与读表行 1:1，可多个；删除时退化全量重算以清空缺失列。 */
    SUPPORT,
}
