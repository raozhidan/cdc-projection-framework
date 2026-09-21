package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 默认增量路由器：按 {@link SourceRole} 与目标层级匹配变更表到目标节点。
 *
 * <p>路由规则（与 {@code IncrementalAggregateJdbcLoader} 的执行逻辑一致）：</p>
 * <ul>
 *   <li>非删除：BASE + 根 → UPSERT_ROOT；BASE + childTarget → UPSERT_CHILD_ROW；
 *       SUPPORT + 根 → MERGE_SUPPORT_ROOT；SUPPORT + childTarget → MERGE_SUPPORT_CHILD</li>
 *   <li>删除：BASE → DELETE_ROW（读表行随之删除）；SUPPORT → DEGRADE_FULL
 *       （全量回溯重算，缺失补列自然置空，不误删读表行）</li>
 *   <li>未命中任何源绑定 → 返回空清单，由调用方决定退化全量</li>
 * </ul>
 *
 * @author lsym
 */
public class DefaultIncrementalRouter implements IncrementalRouter {

    /**
     * 按角色匹配变更表到目标节点。
     */
    @Override
    public List<IncrementalRoute> route(String projectionCode,
                                         String changedTable,
                                         Map<String, Object> afterImage,
                                         boolean isDelete,
                                         ProjectionGraph graph) {
        if (graph == null || changedTable == null || changedTable.isBlank()) {
            return List.of();
        }

        List<ProjectionGraph.SourceHit> hits = lookupSourceHits(graph, changedTable);
        if (hits.isEmpty()) {
            return List.of();
        }

        TargetNode root = graph.rootTarget();
        List<IncrementalRoute> routes = new ArrayList<>();

        for (ProjectionGraph.SourceHit hit : hits) {
            SourceRole role = hit.binding().role();
            boolean isRoot = hit.target().equals(root);
            IncrementalAction action = resolveAction(role, isRoot, isDelete);
            routes.add(new IncrementalRoute(hit.target(), hit.binding(), action));
        }

        return List.copyOf(routes);
    }

    /**
     * 从投影图的源表索引中查找命中。
     */
    private List<ProjectionGraph.SourceHit> lookupSourceHits(ProjectionGraph graph, String tableName) {
        String lower = tableName.toLowerCase(Locale.ROOT);
        List<ProjectionGraph.SourceHit> hits = graph.sourceIndex().get(lower);
        if (hits != null && !hits.isEmpty()) {
            return hits;
        }
        int dot = lower.lastIndexOf('.');
        if (dot > 0) {
            return graph.sourceIndex().getOrDefault(lower.substring(dot + 1), List.of());
        }
        return List.of();
    }

    /**
     * 按角色和位置决定动作。
     */
    private IncrementalAction resolveAction(SourceRole role, boolean isRoot, boolean isDelete) {
        if (role == SourceRole.SUPPORT) {
            if (isDelete) {
                return IncrementalAction.DEGRADE_FULL;
            }
            return isRoot ? IncrementalAction.MERGE_SUPPORT_ROOT : IncrementalAction.MERGE_SUPPORT_CHILD;
        }
        if (isDelete) {
            return IncrementalAction.DELETE_ROW;
        }
        if (isRoot && role == SourceRole.BASE) {
            return IncrementalAction.UPSERT_ROOT;
        }
        if (!isRoot && role == SourceRole.BASE) {
            return IncrementalAction.UPSERT_CHILD_ROW;
        }
        return IncrementalAction.DEGRADE_FULL;
    }
}
