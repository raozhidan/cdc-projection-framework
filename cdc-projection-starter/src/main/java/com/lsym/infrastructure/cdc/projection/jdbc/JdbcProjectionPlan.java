package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SchemaPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.ir.WatermarkPolicy;

/**
 * 从单一 {@link ProjectionGraph} 编译出的 JDBC 执行计划，运行时的唯一执行依据。
 *
 * <p>编译链路：DSL 构图 → DdlIntrospectionService 读源库/查询库 schema →
 * 本计划由 {@link JdbcProjectionPlanCompiler} 生成。Loader 与 Writer 只消费计划，
 * 不再接触 DSL；每个投影编码对应一个计划实例。</p>
 *
 * <p>计划同时保留原图引用（{@link #graph}），供增量路由等需要遍历
 * 源绑定索引的场景使用。</p>
 *
 * @param projectionCode 投影编码，与所属图一致
 * @param driver         变更驱动标识
 * @param watermark      水位三元组策略
 * @param schemaPolicy   schema 校验策略
 * @param root           根节点的 JDBC 执行计划，children 树与图同构
 * @param graph          源投影图，保留用于增量路由与元数据查询
 */
public record JdbcProjectionPlan(
        String projectionCode,
        String driver,
        WatermarkPolicy watermark,
        SchemaPolicy schemaPolicy,
        JdbcNodePlan root,
        ProjectionGraph graph
) {
    public static JdbcProjectionPlan from(ProjectionGraph graph, JdbcNodePlan root) {
        return new JdbcProjectionPlan(graph.projectionCode(), graph.driver(), graph.watermark(),
                graph.schemaPolicy(), root, graph);
    }

    /**
     * 按目标节点查找其对应的 JDBC 执行计划（深度优先）。
     *
     * @param target 图中的目标节点
     * @return 匹配的节点计划；不属于本图时返回 null
     */
    public JdbcNodePlan childPlan(TargetNode target) {
        return find(root, target);
    }

    private static JdbcNodePlan find(JdbcNodePlan node, TargetNode target) {
        if (node.target() == target || node.target().equals(target)) {
            return node;
        }
        for (JdbcNodePlan child : node.children()) {
            JdbcNodePlan found = find(child, target);
            if (found != null) return found;
        }
        return null;
    }
}
