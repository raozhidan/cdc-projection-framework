package com.lsym.infrastructure.cdc.projection.mapping.ir;

import java.util.List;
import java.util.Locale;

/**
 * 通用投影中的目标表节点：一张目标读表的完整定义。
 *
 * <p>节点是目标中心的——先声明「这张读表长什么样、行怎么定位」，再声明数据从哪些源来：</p>
 * <ul>
 *   <li>恰好一个 {@link SourceRole#BASE} 绑定：主数据来源，与读表行 1:1，删除即删行；</li>
 *   <li>零到多个 {@link SourceRole#SUPPORT} 绑定：补列来源，与读表行 1:1；</li>
 *   <li>{@link #children} 是同一读模型内部的 childTarget 明细树：父与子是 1:N，
 *       子节点与本节点完全同构（同样一个 BASE、可选 SUPPORT、可继续递归）。
 *       children 不产生独立任务或 Worker，整棵树共享一次任务领取和一次查询库写事务。</li>
 * </ul>
 *
 * <p>根节点没有外键列（{@link #isRoot()} 为 true）；非根节点必须声明
 * {@code foreignKeyColumn} 关联父读表。</p>
 *
 * @param schema                目标读表所在 schema
 * @param table                 目标读表名
 * @param primaryKey            主键列；缺省时取 uniqueKeyColumns 首列
 * @param uniqueKeyColumns      唯一键列，CAS 与 diff 写入按它定位行
 * @param foreignKeyColumn      关联父读表的外键列；根节点为空
 * @param tenantColumn          租户列，默认 tenant_id
 * @param versionColumn         源版本列，用于全量回溯后的版本复核
 * @param sourceBindings        源绑定清单：1 个 BASE + 0..N 个 SUPPORT
 * @param columnRules           列规则清单；未声明的同名列按同名直通处理
 * @param excludedTargetColumns 仅根节点有效：读表中不参与写入的列（如自增主键）
 * @param children              childTarget 子树，可为空；每个子节点递归同构
 * @param mergePolicy           多源写同一列时的合并策略，默认 PRIMARY_WINS
 * @param incrementalPolicy     增量事件到达本节点的处理策略，默认 UPSERT_ROW
 */
public record TargetNode(
        String schema,
        String table,
        String primaryKey,
        List<String> uniqueKeyColumns,
        String foreignKeyColumn,
        String tenantColumn,
        String versionColumn,
        List<SourceBinding> sourceBindings,
        List<ColumnRule> columnRules,
        List<String> excludedTargetColumns,
        List<TargetNode> children,
        MergePolicy mergePolicy,
        IncrementalPolicy incrementalPolicy
) {

    /** 将空集合归一为空列表。 */
    public TargetNode {
        uniqueKeyColumns = uniqueKeyColumns == null ? List.of() : List.copyOf(uniqueKeyColumns);
        sourceBindings = sourceBindings == null ? List.of() : List.copyOf(sourceBindings);
        columnRules = columnRules == null ? List.of() : List.copyOf(columnRules);
        excludedTargetColumns = excludedTargetColumns == null ? List.of() : List.copyOf(excludedTargetColumns);
        children = children == null ? List.of() : List.copyOf(children);
    }

    public TargetNode(String schema, String table, String primaryKey, List<String> uniqueKeyColumns,
                      String foreignKeyColumn, String tenantColumn, String versionColumn,
                      List<SourceBinding> sourceBindings, List<ColumnRule> columnRules,
                      List<TargetNode> children, MergePolicy mergePolicy,
                      IncrementalPolicy incrementalPolicy) {
        this(schema, table, primaryKey, uniqueKeyColumns, foreignKeyColumn, tenantColumn,
                versionColumn, sourceBindings, columnRules, List.of(), children, mergePolicy,
                incrementalPolicy);
    }

    /**
     * 是否为根目标节点。
     *
     * @return 根节点返回 true
     */
    public boolean isRoot() {
        return foreignKeyColumn == null || foreignKeyColumn.isBlank();
    }

    /**
     * 返回 BASE 源绑定。
     *
     * <p>IrValidator 保证每个节点恰好一个 BASE；正常构建的图调用本方法不会失败。</p>
     *
     * @return 主源绑定
     * @throws IllegalStateException 缺少 BASE 绑定时抛出
     */
    public SourceBinding baseBinding() {
        return sourceBindings.stream()
                .filter(b -> b.role() == SourceRole.BASE)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException(
                        "目标节点缺少 BASE 源绑定: " + qualifiedName()));
    }

    /**
     * 返回全部 SUPPORT 源绑定，按声明顺序。
     *
     * @return SUPPORT 绑定清单，可能为空
     */
    public List<SourceBinding> supportBindings() {
        return bindingsByRole(SourceRole.SUPPORT);
    }

    /**
     * 目标读表全名（schema.table）。
     *
     * @return 原始大小写表名
     */
    public String qualifiedName() {
        if (schema == null || schema.isBlank()) {
            return table;
        }
        return schema + "." + table;
    }

    private List<SourceBinding> bindingsByRole(SourceRole role) {
        List<SourceBinding> result = new java.util.ArrayList<>();
        for (SourceBinding binding : sourceBindings) {
            if (binding.role() == role) {
                result.add(binding);
            }
        }
        return List.copyOf(result);
    }
}
