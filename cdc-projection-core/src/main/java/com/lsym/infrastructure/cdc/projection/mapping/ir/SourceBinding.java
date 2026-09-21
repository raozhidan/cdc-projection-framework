package com.lsym.infrastructure.cdc.projection.mapping.ir;

import java.util.List;

/**
 * 一个源表在目标图中的绑定关系。
 *
 * <p>绑定回答三个问题：这张源表以什么角色参与当前目标节点（{@link #role}）、
 * 用哪一列关联到父行（{@link #joinColumn} 与 {@link #parentJoinColumn}）、
 * 它提供的列以什么顺序和范围合并（{@link #priority} 与 {@link #excludeColumns}）。
 * 删除语义不配置，由角色推导：BASE 删除即删读表行，SUPPORT 删除退化全量重算。</p>
 *
 * <p><b>关联值语义</b>：{@link #joinColumn} 声明本源表侧的关联列（必填）；
 * {@link #parentJoinColumn} 可选声明<b>父表侧</b>的对应列。</p>
 * <ul>
 *   <li>未声明 parentJoinColumn（null）：沿用「聚合键值透传」模型——回读本源表时
 *       以根聚合键的值匹配本源表 joinColumn，要求本源表该列的值恒等于根聚合键值；</li>
 *   <li>声明 parentJoinColumn：回读本源表时以<b>父表行</b>在 parentJoinColumn 列上的值
 *       匹配本源表 joinColumn，用于「父表关联列与聚合键不同名」的场景
 *       （如发货单表按 {@code fulfillment_no} 列关联履约扩展表，而聚合键是
 *       {@code delivery_order_no}），此时本源表 joinColumn 的取值无需与聚合键相同。</li>
 * </ul>
 *
 * <p><b>租户列</b>：{@link #tenantColumn} 为 null 或空白表示该源表无租户列
 * （共享表/配置表/参照表），源库回读不拼接租户谓词，路由期落到默认租户 0L。</p>
 *
 * <p><b>1:N 说明</b>：声明 parentJoinColumn 后，一个父表关联列值可能定位到多个父行
 * （1:N）。回读本源表按单值匹配仍然成立；SUPPORT 源表自身变更的根聚合键反查
 * 由 {@code SupportForeignKeyResolver} 按全部命中父行扇出。</p>
 *
 * @param bindingId        绑定唯一标识，由 {@link #stableId} 生成：全名#角色#joinColumn
 * @param schema           源表所在 schema，可为空表示使用裸表名
 * @param table            源表名
 * @param role             角色：BASE 主数据来源或 SUPPORT 补充字段来源
 * @param joinColumn       本源表侧关联列，必填；BASE 通常是根聚合键列，SUPPORT 是它自己的关联列
 * @param parentJoinColumn 父表侧关联列，null 表示聚合键值透传模型
 * @param tenantColumn     本源表租户列名，null 或空白表示无租户列
 * @param priority         多个 SUPPORT 写同一列时的合并优先级，数值小者先合并；
 *                         未显式设置时按声明顺序递增
 * @param excludeColumns   合并时排除的源列（如技术主键、软删标记）
 */
public record SourceBinding(
        String bindingId,
        String schema,
        String table,
        SourceRole role,
        String joinColumn,
        String parentJoinColumn,
        String tenantColumn,
        int priority,
        List<String> excludeColumns
) {

    public SourceBinding {
        if (bindingId == null || bindingId.isBlank()) {
            throw new IllegalArgumentException("bindingId 不能为空");
        }
        if (table == null || table.isBlank()) {
            throw new IllegalArgumentException("table 不能为空");
        }
        if (joinColumn == null || joinColumn.isBlank()) {
            throw new IllegalArgumentException(
                    "joinColumn 不能为空: " + table + "（本源表关联列，必填；旧版为 joinKeys 的末位）");
        }
        excludeColumns = excludeColumns == null ? List.of() : List.copyOf(excludeColumns);
    }

    public static String stableId(String schema, String table, SourceRole role, String joinColumn) {
        String qualified = schema == null || schema.isBlank() ? table : schema + "." + table;
        return qualified + "#" + role + "#" + (joinColumn == null ? "" : joinColumn);
    }

    /** 返回可直接拼 SQL 的限定表名。 */
    public String qualifiedName() {
        if (schema == null || schema.isBlank()) {
            return table;
        }
        return schema + "." + table;
    }

    /**
     * 本源表是否携带租户列。
     *
     * @return 携带租户列返回 true；无租户列（共享表/配置表/参照表）返回 false
     */
    public boolean hasTenantColumn() {
        return tenantColumn != null && !tenantColumn.isBlank();
    }
}
