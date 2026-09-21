package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.expr.ExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ColumnRule;
import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformContext;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformRegistry;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.FieldTransformEngine;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionBound;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.*;

/**
 * 聚合模式递归快照加载器：按 IR 目标图递归加载根目标、扩展源和子目标。
 *
 * @author lsym
 */
@Slf4j
public class AggregateJdbcSnapshotLoader implements SnapshotLoader<SnapshotNode>, ProjectionBound {

    private final JdbcProjectionPlan plan;
    private final JdbcTemplate sourceJdbcTemplate;
    private final TransactionTemplate sourceTransactionTemplate;
    private final ExpressionEngine expressionEngine;
    private final FieldTransformEngine transformEngine;
    private final com.lsym.infrastructure.cdc.projection.spi.MergeResolver mergeResolver;

    public AggregateJdbcSnapshotLoader(JdbcProjectionPlan plan,
                                        JdbcTemplate sourceJdbcTemplate,
                                        TransactionTemplate sourceTransactionTemplate,
                                        ExpressionEngine expressionEngine,
                                        FieldTransformEngine transformEngine) {
        this(plan, sourceJdbcTemplate, sourceTransactionTemplate,
                expressionEngine, transformEngine, null);
    }

    public AggregateJdbcSnapshotLoader(JdbcProjectionPlan plan,
                                        JdbcTemplate sourceJdbcTemplate,
                                        TransactionTemplate sourceTransactionTemplate,
                                        ExpressionEngine expressionEngine,
                                        FieldTransformEngine transformEngine,
                                        com.lsym.infrastructure.cdc.projection.spi.MergeResolver mergeResolver) {
        this.plan = plan;
        this.sourceJdbcTemplate = sourceJdbcTemplate;
        this.sourceTransactionTemplate = sourceTransactionTemplate;
        this.expressionEngine = expressionEngine;
        this.transformEngine = transformEngine;
        this.mergeResolver = mergeResolver;
    }

    @Override
    public String getProjectionCode() {
        return plan.projectionCode();
    }

    @Override
    public SnapshotResult<SnapshotNode> load(Long tenantId, String aggregateId) {
        return sourceTransactionTemplate.execute(status -> {
            // 1. 递归加载整棵树
            SnapshotNode rootSnapshot = loadNode(plan.root(), tenantId, aggregateId, null);

            if (rootSnapshot == null) {
                return SnapshotResult.<SnapshotNode>builder()
                        .outcome(SnapshotOutcome.NOT_FOUND).build();
            }

            // 2. 头表 version 复核
            long ownerVersion = 0L;
            if (plan.root().target().versionColumn() != null && !plan.root().target().versionColumn().isBlank()) {
                Object v = getValue(rootSnapshot.getData(), plan.root().target().versionColumn());
                ownerVersion = v instanceof Number ? ((Number) v).longValue() : 0L;
            }

            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(rootSnapshot)
                    .ownerVersion(ownerVersion)
                    .build();
        });
    }

    /**
     * 递归加载单个节点：本表数据 → 合并扩展表 → 递归加载子表。
     *
     * @param node          当前节点定义
     * @param tenantId      租户
     * @param aggregateId   根聚合键
     * @param parentData    父节点数据（子表用外键从父数据取关联值）
     * @return 节点快照，首节点无数据返回 null
     */
    private SnapshotNode loadNode(JdbcNodePlan node, Long tenantId, String aggregateId,
                                   Map<String, Object> parentData) {
        TargetNode targetNode = node.target();
        String fkValue = aggregateId;
        if (!targetNode.isRoot() && parentData != null) {
            Object fk = getValue(parentData, targetNode.foreignKeyColumn());
            fkValue = fk != null ? fk.toString() : aggregateId;
        }

        List<Map<String, Object>> rows = queryNodeRows(node, tenantId, fkValue);
        if (rows.isEmpty()) {
            if (targetNode.isRoot()) {
                log.info( "投影聚合不存在, projectionCode={}, tenantId={}, aggregateId={}",
                        plan.projectionCode(), tenantId, aggregateId);
                return null;
            }
            return new SnapshotNode(Map.of(), Map.of());
        }

        Map<String, Object> data = buildNodeSnapshot(rows.get(0), node, tenantId, fkValue);
        Map<TargetNode, List<SnapshotNode>> childSnapshots = new LinkedHashMap<>();
        for (JdbcNodePlan childNode : node.children()) {
            TargetNode childTarget = childNode.target();
            String childFkValue = getValue(data, childTarget.foreignKeyColumn()) != null
                    ? getValue(data, childTarget.foreignKeyColumn()).toString() : fkValue;
            SourceBinding childBinding = primarySource(childNode);
            List<Map<String, Object>> childRows = queryNodeRows(childNode, tenantId, childFkValue);
            log.info( "子表查询, table={}, fkCol={}, fkVal={}, childRows={}",
                    childBinding.table(), childTarget.foreignKeyColumn(),
                    childFkValue, childRows.size());

            List<SnapshotNode> childList = new ArrayList<>();
            for (Map<String, Object> childRow : childRows) {
                Map<String, Object> childData = buildNodeSnapshot(childRow, childNode, tenantId, childFkValue);
                Map<TargetNode, List<SnapshotNode>> grandChildren = new LinkedHashMap<>();
                for (JdbcNodePlan grandChildNode : childNode.children()) {
                    TargetNode grandChild = grandChildNode.target();
                    String gcFkValue = getValue(childData, grandChild.foreignKeyColumn()) != null
                            ? getValue(childData, grandChild.foreignKeyColumn()).toString() : childFkValue;
                    List<Map<String, Object>> gcRows =
                            queryNodeRows(grandChildNode, tenantId, gcFkValue);
                    List<SnapshotNode> gcList = new ArrayList<>();
                    for (Map<String, Object> gcRow : gcRows) {
                        Map<String, Object> gcData = buildNodeSnapshot(gcRow, grandChildNode, tenantId, gcFkValue);
                        gcList.add(new SnapshotNode(gcData, Map.of()));
                    }
                    grandChildren.put(grandChild, gcList);
                }
                childList.add(new SnapshotNode(childData, grandChildren));
            }
            childSnapshots.put(childTarget, childList);
        }

        return new SnapshotNode(data, childSnapshots);
    }

    /**
     * 构建单个节点的快照数据：自动映射 + 字段映射覆盖 + 扩展表合并。
     *
     * <p>三层叠加逻辑：</p>
     * <ol>
     *   <li>默认层：源表所有列按同名直通（auto-map）</li>
     *   <li>覆盖层：fieldMappings 中显式配置的列覆盖默认映射（rename/enum/coalesce/spel/aggregate/自定义）</li>
     *   <li>扩展层：extraSources 的列合并到快照（同名列以默认层为准）</li>
     * </ol>
     */
    private Map<String, Object> buildNodeSnapshot(Map<String, Object> sourceRow,
                                                    JdbcNodePlan node, Long tenantId, String fkValue) {
        TargetNode targetNode = node.target();
        Map<String, Object> data = new LinkedHashMap<>(sourceRow);
        if (targetNode.columnRules() != null && !targetNode.columnRules().isEmpty()) {
            TransformContext ctx = new DefaultTransformContext(sourceRow, tenantId, fkValue);
            for (ColumnRule rule : targetNode.columnRules()) {
                if (rule.targetColumn() == null || rule.targetColumn().isBlank()) {
                    continue;
                }
                try {
                    Object sourceValue = rule.sourceColumn() != null
                            ? ctx.getValue(rule.sourceColumn()) : null;
                    Object value = applyTransforms(rule, sourceValue, ctx);
                    data.put(rule.targetColumn(), value);
                } catch (Exception e) {
                    log.warn( "字段转换异常降级, targetColumn={}, error={}",
                            rule.targetColumn(), e.getMessage());
                }
            }
        }

        log.info( "节点快照构建, table={}, isRoot={}, 源列数={}, 映射列数={}, 快照列数={}, fkValue={}",
                primarySource(node).table(), targetNode.isRoot(), sourceRow.size(),
                targetNode.columnRules() != null ? targetNode.columnRules().size() : 0, data.size(), fkValue);

        if (!targetNode.supportBindings().isEmpty()) {
            MergePolicy policy =
                    targetNode.mergePolicy() != null
                            ? targetNode.mergePolicy()
                            : MergePolicy.PRIMARY_WINS;

            Set<String> existingLower = new java.util.LinkedHashSet<>();
            for (String key : data.keySet()) {
                existingLower.add(key.toLowerCase(Locale.ROOT));
            }

            String lineUkValue = null;
            if (!targetNode.isRoot() && !targetNode.uniqueKeyColumns().isEmpty()) {
                Object uk = getValue(sourceRow, targetNode.uniqueKeyColumns().get(0));
                if (uk != null) lineUkValue = uk.toString();
            }

            for (SourceBinding overlay : node.supports()) {
                // 关联值：声明了父侧关联列映射时按父行该列取值（父表关联列与聚合键不同名场景），
                // 否则沿用聚合键值透传模型
                String parentJoinColumn = overlay.parentJoinColumn();
                String joinValue = fkValue;
                if (parentJoinColumn != null) {
                    Object parentValue = getValue(sourceRow, parentJoinColumn);
                    if (parentValue == null) {
                        log.warn( "扩展表父侧关联列取值为空，跳过该扩展表合并, table={}, parentJoinColumn={}, fkValue={}",
                                overlay.qualifiedName(), parentJoinColumn, fkValue);
                        continue;
                    }
                    joinValue = parentValue.toString();
                }
                List<Map<String, Object>> extraRows = queryExtraSource(
                        overlay, targetNode, tenantId, joinValue, lineUkValue);
                log.info( "扩展表查询, table={}, fkCol={}, fkVal={}, lineUk={}, 返回行数={}",
                        overlay.qualifiedName(), overlay.joinColumn(), joinValue,
                        lineUkValue, extraRows.size());
                if (extraRows.isEmpty()) {
                    continue;
                }
                Set<String> excludeLower = new LinkedHashSet<>();
                for (String ec : overlay.excludeColumns()) {
                    excludeLower.add(ec.toLowerCase(Locale.ROOT));
                }
                Map<String, Object> overlayRow = extraRows.get(0);
                for (Map.Entry<String, Object> entry : overlayRow.entrySet()) {
                    String colLower = entry.getKey().toLowerCase(Locale.ROOT);
                    if (excludeLower.contains(colLower)) {
                        continue;
                    }
                    boolean hasConflict = existingLower.contains(colLower);
                    if (hasConflict) {
                        Object oldValue = getValue(data, entry.getKey());
                        Object newValue = entry.getValue();
                        switch (policy) {
                            case OVERLAY_WINS -> data.put(entry.getKey(), newValue);
                            case PRIMARY_WINS, FILL_MISSING -> {
                            }
                            case STRICT -> throw new IllegalStateException("MergePolicy.STRICT 冲突列: "
                                    + entry.getKey() + " (target=" + targetNode.table()
                                    + ", overlay=" + overlay.table() + ")");
                            case CUSTOM -> {
                                if (mergeResolver != null) {
                                    Object resolved = mergeResolver.resolveConflict(
                                            plan.projectionCode(),
                                            entry.getKey(),
                                            oldValue,
                                            newValue,
                                             targetNode.baseBinding(),
                                            overlay,
                                            targetNode);
                                    if (resolved != null) {
                                        data.put(entry.getKey(), resolved);
                                    }
                                }
                            }
                        }
                    } else {
                        data.put(entry.getKey(), entry.getValue());
                        existingLower.add(colLower);
                    }
                }
            }
        }

        return data;
    }

    private Object applyTransforms(ColumnRule rule, Object sourceValue, TransformContext ctx) {
        Object value = sourceValue;
        for (com.lsym.infrastructure.cdc.projection.mapping.transform.FieldMapping.TransformStep step
                : rule.transformChain()) {
            com.lsym.infrastructure.cdc.projection.mapping.transform.FieldTransform transform =
                    TransformRegistry.get(step.config().type());
            if (transform == null) {
                throw new IllegalStateException("未知的转换类型: " + step.config().type()
                        + " (targetColumn=" + rule.targetColumn() + ")");
            }
            value = transform.apply(value, step.config(), ctx);
        }
        return value;
    }

    /**
     * 查询扩展表数据：优先用行唯一键精确查询，回退到外键查询。
     */
    private List<Map<String, Object>> queryExtraSource(SourceBinding overlay, TargetNode targetNode,
                                                        Long tenantId, String fkValue,
                                                        String lineUkValue) {
        String tenantColumn = tenantColumnFor(overlay, targetNode);
        Map<String, Object> keys = new LinkedHashMap<>();
        keys.put(overlay.joinColumn(), fkValue);

        if (!targetNode.isRoot() && lineUkValue != null && !targetNode.uniqueKeyColumns().isEmpty()) {
            String lineUkCol = targetNode.uniqueKeyColumns().get(0);
            try {
                Map<String, Object> refinedKeys = new LinkedHashMap<>(keys);
                refinedKeys.put(lineUkCol, lineUkValue);
                List<Map<String, Object>> rows = SourceRowQuery.query(
                        sourceJdbcTemplate, overlay, tenantColumn, tenantId, refinedKeys);
                if (!rows.isEmpty()) return rows;
            } catch (Exception e) {
                log.info( "扩展表行唯一键查询回退, table={}, ukCol={}, error={}",
                        overlay.table(), lineUkCol, e.getMessage());
            }
        }

        return SourceRowQuery.query(sourceJdbcTemplate, overlay, tenantColumn, tenantId, keys);
    }

    /**
     * 回读节点在源库的主查询数据（根、子、孙通用）。
     *
     * <p>是否拼接租户谓词由 {@link SourceRowQuery} 按源绑定的 {@code hasTenantColumn}
     * 决定：共享表/配置表/参照表这类无租户列的源绑定只按外键定位，不拼租户谓词，
     * 避免源表缺少租户列时报 {@code bad SQL grammar}。</p>
     */
    private List<Map<String, Object>> queryNodeRows(JdbcNodePlan node, Long tenantId, String fkValue) {
        TargetNode targetNode = node.target();
        SourceBinding source = primarySource(node);
        return SourceRowQuery.query(sourceJdbcTemplate, source,
                tenantColumnFor(source, targetNode), tenantId,
                SourceRowQuery.keysOf(source.joinColumn(), fkValue));
    }

    private SourceBinding primarySource(JdbcNodePlan node) {
        SourceBinding source = node.base();
        if (source == null) {
            throw new IllegalStateException("目标节点缺少 BASE 源绑定: " + node.target().qualifiedName());
        }
        return source;
    }

    private String tenantColumnFor(SourceBinding binding, TargetNode targetNode) {
        // 源绑定租户列已在本构建期解析：显式声明者取其值，未声明者继承目标节点租户列；
        // 显式无租户列（noTenantColumn）解析为空串，SourceRowQuery.withTenantPredicate 据此跳过租户谓词。
        return binding.tenantColumn();
    }

    private Object getValue(Map<String, Object> row, String columnName) {
        if (row == null || columnName == null) return null;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(columnName)) return entry.getValue();
        }
        return null;
    }

    private record DefaultTransformContext(
            Map<String, Object> currentRow, Long tenantId, String aggregateId
    ) implements TransformContext {}
}
