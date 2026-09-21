package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;
import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.QueryDataSourceResolver;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class DdlIntrospectionService {
    private final JdbcTableSchemaReader reader;
    private final DataSourceResolver dataSourceResolver;
    private final QueryDataSourceResolver queryDataSourceResolver;
    private final ConcurrentMap<String, JdbcProjectionPlan> plans = new ConcurrentHashMap<>();

    public DdlIntrospectionService(JdbcTableSchemaReader reader) {
        if (reader == null) {
            throw new IllegalArgumentException("JdbcTableSchemaReader 不能为空");
        }
        this.reader = reader;
        this.dataSourceResolver = null;
        this.queryDataSourceResolver = null;
    }

    public DdlIntrospectionService(DataSourceResolver dataSourceResolver,
                                   QueryDataSourceResolver queryDataSourceResolver) {
        if (dataSourceResolver == null || queryDataSourceResolver == null) {
            throw new IllegalArgumentException("CDC 投影数据源解析器不能为空");
        }
        this.reader = null;
        this.dataSourceResolver = dataSourceResolver;
        this.queryDataSourceResolver = queryDataSourceResolver;
    }

    public JdbcProjectionPlan introspectAndValidate(ProjectionGraph projectionGraph) {
        if (projectionGraph == null || projectionGraph.rootTarget() == null) {
            throw new IllegalArgumentException("projectionGraph.rootTarget 不能为空");
        }
        Map<String, TableSchema> sourceSchemas = new LinkedHashMap<>();
        Map<String, TableSchema> targetSchemas = new LinkedHashMap<>();
        readSchemas(projectionGraph.rootTarget(), sourceSchemas, targetSchemas,
                sourceReader(projectionGraph.projectionCode()), targetReader(projectionGraph.projectionCode()));
        JdbcProjectionPlan plan = JdbcProjectionPlanCompiler.compile(projectionGraph, sourceSchemas, targetSchemas);
        validatePlan(plan.root());
        plans.put(plan.projectionCode(), plan);
        return plan;
    }

    public JdbcProjectionPlan currentPlan(String projectionCode) {
        JdbcProjectionPlan plan = plans.get(projectionCode);
        if (plan == null) {
            throw new IllegalStateException("未找到 JDBC 投影计划: " + projectionCode);
        }
        return plan;
    }

    private JdbcTableSchemaReader sourceReader(String projectionCode) {
        return reader != null ? reader : new JdbcTableSchemaReader(
                new JdbcTemplate(dataSourceResolver.resolve(projectionCode)));
    }

    private JdbcTableSchemaReader targetReader(String projectionCode) {
        return reader != null ? reader : new JdbcTableSchemaReader(
                new JdbcTemplate(queryDataSourceResolver.resolveQuery(projectionCode)));
    }

    private void readSchemas(TargetNode node, Map<String, TableSchema> sources,
                             Map<String, TableSchema> targets,
                             JdbcTableSchemaReader sourceReader,
                             JdbcTableSchemaReader targetReader) {
        targets.put(node.qualifiedName(), targetReader.read(node.schema(), node.table()));
        node.sourceBindings().forEach(binding ->
                sources.put(binding.bindingId(), sourceReader.read(binding.schema(), binding.table())));
        node.children().forEach(child -> readSchemas(child, sources, targets, sourceReader, targetReader));
    }

    private void validatePlan(JdbcNodePlan node) {
        if (node.targetSchema() == null) {
            throw new IllegalStateException("CDC 投影目标 schema 不存在: " + node.target().qualifiedName());
        }
        if (node.writeColumns().isEmpty()) {
            throw new IllegalStateException("CDC 投影解析后写列为空: " + node.target().qualifiedName());
        }
        node.columnRules().forEach(rule -> {
            if (node.targetSchema().findColumn(rule.targetColumn()) == null) {
                throw new IllegalStateException("CDC 投影目标列不存在: " + rule.targetColumn());
            }
            if (rule.sourceBinding() != null) {
                // sourceSchemas 以 binding.bindingId()（全名#角色#joinKeys）为 key，
                // 而 rule.sourceBinding() 是源绑定表名（全名或裸名），二者口径不同，
                // 需先按表名解析出对应的 SourceBinding，再用其 bindingId 回查 schema。
                SourceBinding matched = node.target().sourceBindings().stream()
                        .filter(b -> rule.sourceBinding().equalsIgnoreCase(b.qualifiedName())
                                || rule.sourceBinding().equalsIgnoreCase(b.table()))
                        .filter(b -> node.sourceSchemas().containsKey(b.bindingId()))
                        .findFirst().orElse(null);
                TableSchema sourceSchema = matched != null ? node.sourceSchemas().get(matched.bindingId()) : null;
                if (sourceSchema == null) {
                    throw new IllegalStateException("CDC 投影源绑定不存在: " + rule.sourceBinding());
                }
                if (rule.sourceColumn() != null && sourceSchema.findColumn(rule.sourceColumn()) == null) {
                    throw new IllegalStateException("CDC 投影源列不存在: " + rule.sourceColumn());
                }
            }
        });
        node.children().forEach(this::validatePlan);
    }
}
