package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ColumnRule;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;

import java.util.List;
import java.util.Map;

/**
 * 单个目标节点的 JDBC 执行计划：一张读表怎么查、写哪些列、子表怎么递归。
 *
 * <p>由 {@link JdbcProjectionPlanCompiler} 从图的 {@code TargetNode}
 * 编译而来，把「角色语义」折叠为「执行语义」：BASE/SUPPORT 的区分在此固化为
 * 主查询与补列查询的字段分工，运行时无需再判断角色。</p>
 *
 * @param target        对应的目标节点（IR 引用）
 * @param base          BASE 源绑定，即本节点的主查询来源
 * @param supports      SUPPORT 源绑定清单，按合并顺序排列；构建快照时逐个补列
 * @param targetSchema  目标读表的数据库元数据；schema 内省关闭或失败时为 null，
 *                      此时 writeColumns 退化为列规则声明值
 * @param sourceSchemas 按 bindingId 索引的源表元数据，用于推导可写列与类型兼容检查
 * @param writeColumns  实际参与写入的目标列清单：由目标表元数据与列规则求交集，
 *                      再剔除排除列、只读列和数据库生成列（自增/计算列）
 * @param columnRules   目标节点的列规则透传，供转换链执行
 * @param children      childTarget 节点计划，与 IR 树同构
 */
public record JdbcNodePlan(
        TargetNode target,
        SourceBinding base,
        List<SourceBinding> supports,
        TableSchema targetSchema,
        Map<String, TableSchema> sourceSchemas,
        List<String> writeColumns,
        List<ColumnRule> columnRules,
        List<JdbcNodePlan> children
) {
    public JdbcNodePlan {
        supports = supports == null ? List.of() : List.copyOf(supports);
        sourceSchemas = sourceSchemas == null ? Map.of() : Map.copyOf(sourceSchemas);
        writeColumns = writeColumns == null ? List.of() : List.copyOf(writeColumns);
        columnRules = columnRules == null ? List.of() : List.copyOf(columnRules);
        children = children == null ? List.of() : List.copyOf(children);
    }
}
