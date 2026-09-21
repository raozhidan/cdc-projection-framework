package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ColumnRule;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.IrValidator;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.ir.WritePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 将已校验投影图编译为 starter 内部 JDBC 执行计划。
 *
 * <p>编译分三步：先用 {@link IrValidator} 兜底复查图结构，再递归把每个
 * TargetNode 折叠为 {@link JdbcNodePlan}，最后组装为 {@link JdbcProjectionPlan}。
 * 传入 schema 元数据时按实际库表推导可写列；schema 缺失时降级为纯列规则声明，
 * 保证离线场景也能生成计划。</p>
 */
public final class JdbcProjectionPlanCompiler {
    private JdbcProjectionPlanCompiler() {
    }

    /**
     * 无元数据编译：适用于 DiffMode.OFF 或测试场景，writeColumns 完全来自列规则。
     */
    public static JdbcProjectionPlan compile(ProjectionGraph graph) {
        return compile(graph, Map.of(), Map.of());
    }

    /**
     * 带源库与查询库元数据编译，产出精确到列的执行计划。
     *
     * @param graph         已构建的投影图
     * @param sourceSchemas 源表元数据，key 为 bindingId 或全名/裸表名
     * @param targetSchemas 目标读表元数据，key 为全名或裸表名
     * @throws IllegalArgumentException 图为空或结构校验不通过
     */
    public static JdbcProjectionPlan compile(ProjectionGraph graph,
                                             Map<String, TableSchema> sourceSchemas,
                                             Map<String, TableSchema> targetSchemas) {
        if (graph == null || graph.rootTarget() == null) {
            throw new IllegalArgumentException("graph.rootTarget 不能为空");
        }
        List<String> errors = IrValidator.validate(graph);
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("投影图校验失败: " + errors);
        }
        JdbcNodePlan root = compileNode(graph.rootTarget(), sourceSchemas, targetSchemas);
        return JdbcProjectionPlan.from(graph, root);
    }

    private static JdbcNodePlan compileNode(TargetNode target,
                                            Map<String, TableSchema> sourceSchemas,
                                            Map<String, TableSchema> targetSchemas) {
        SourceBinding base = target.sourceBindings().stream()
                .filter(binding -> binding.role() == SourceRole.BASE)
                .findFirst().orElse(null);
        List<SourceBinding> supports = target.sourceBindings().stream()
                .filter(binding -> binding.role() == SourceRole.SUPPORT).toList();

        Map<String, TableSchema> resolvedSources = new LinkedHashMap<>();
        for (SourceBinding binding : target.sourceBindings()) {
            TableSchema schema = findSchema(sourceSchemas, binding.schema(), binding.table(), binding.bindingId());
            if (schema != null) {
                resolvedSources.put(binding.bindingId(), schema);
            }
        }
        TableSchema targetSchema = findSchema(targetSchemas, target.schema(), target.table(), target.qualifiedName());
        List<JdbcNodePlan> children = target.children().stream()
                .map(child -> compileNode(child, sourceSchemas, targetSchemas)).toList();
        return new JdbcNodePlan(target, base, supports, targetSchema,
                resolvedSources, writeColumns(target, targetSchema, resolvedSources),
                target.columnRules(), children);
    }

    private static List<String> writeColumns(TargetNode target, TableSchema targetSchema,
                                             Map<String, TableSchema> sourceSchemas) {
        Set<String> excluded = new LinkedHashSet<>();
        target.excludedTargetColumns().stream().map(JdbcProjectionPlanCompiler::key).forEach(excluded::add);
        for (ColumnRule rule : target.columnRules()) {
            if (rule.writePolicy() == WritePolicy.READ_ONLY) {
                excluded.add(key(rule.targetColumn()));
            }
        }
        List<String> candidates = new ArrayList<>();
        if (targetSchema != null && !targetSchema.columns().isEmpty()) {
            for (ColumnDefinition column : targetSchema.columns()) {
                if (isGenerated(column) || isAutoIncrement(column)) {
                    continue;
                }
                if (hasSourceColumn(column.columnName(), sourceSchemas) || hasRule(target, column.columnName())) {
                    candidates.add(column.columnName());
                }
            }
        } else {
            candidates.addAll(target.columnRules().stream().map(ColumnRule::targetColumn).toList());
        }
        return candidates.stream().filter(column -> !excluded.contains(key(column))).distinct().toList();
    }

    private static boolean hasRule(TargetNode target, String column) {
        return target.columnRules().stream().anyMatch(rule -> rule.targetColumn().equalsIgnoreCase(column));
    }

    private static boolean hasSourceColumn(String column, Map<String, TableSchema> schemas) {
        return schemas.values().stream().anyMatch(schema -> schema.hasColumn(column));
    }

    private static boolean isGenerated(ColumnDefinition column) {
        return "YES".equalsIgnoreCase(column.isGenerated());
    }

    private static boolean isAutoIncrement(ColumnDefinition column) {
        return "YES".equalsIgnoreCase(column.isAutoincrement());
    }

    private static TableSchema findSchema(Map<String, TableSchema> schemas, String schema,
                                          String table, String id) {
        if (schemas == null || schemas.isEmpty()) {
            return null;
        }
        TableSchema result = schemaByKey(schemas, id);
        if (result != null) {
            return result;
        }
        String qualified = schema == null || schema.isBlank() ? table : schema + "." + table;
        result = schemaByKey(schemas, qualified);
        if (result != null) {
            return result;
        }
        return schemaByKey(schemas, table);
    }

    private static TableSchema schemaByKey(Map<String, TableSchema> schemas, String key) {
        if (key == null) {
            return null;
        }
        TableSchema direct = schemas.get(key);
        if (direct != null) {
            return direct;
        }
        return schemas.entrySet().stream()
                .filter(entry -> entry.getKey() != null && entry.getKey().equalsIgnoreCase(key))
                .map(Map.Entry::getValue)
                .findFirst().orElse(null);
    }

    private static String key(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }
}
