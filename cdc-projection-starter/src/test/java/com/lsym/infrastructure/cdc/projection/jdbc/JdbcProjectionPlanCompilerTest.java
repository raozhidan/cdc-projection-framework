package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.DiffMode;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcProjectionPlanCompilerTest {

    @Test
    void compilesRolesSchemasRulesExclusionsAndRecursiveCollections() {
        ProjectionDefinition definition = ProjectionDefinition.builder("orders")
                .watermark("owner_version", "revision", "writer_epoch")
                .schema(DiffMode.VALIDATE, true, true)
                .excludeTargetColumns("generated_id")
                .target("query", "orders_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source
                                .key("order_no").tenantColumn("tenant_id"))
                        .support("source", "orders_ext", source -> source
                                .key("order_no").tenantColumn("tenant_id")
                                .excludeColumns("internal_note"))
                        .column("status_text", column -> column
                                .from("status")
                                .binding("orders_ext")
                                .enumTransform(Map.of("1", "PAID")))
                        .column("generated_id", column -> column.readOnly())
                        .childTarget("query", "order_lines_query", child -> child
                                .uniqueKeyColumns("line_no")
                                .foreignKeyColumn("order_no")
                                .base("source", "order_lines", source -> source
                                        .key("order_no").tenantColumn("tenant_id"))
                                .column("sku", column -> column.from("sku"))))
                .build();

        TableSchema target = schema("orders_query", "order_no", "status_text", "generated_id");
        TableSchema base = schema("orders", "order_no", "status");
        TableSchema extension = schema("orders_ext", "order_no", "status");
        TableSchema collection = schema("order_lines", "order_no", "sku");
        JdbcProjectionPlan plan = JdbcProjectionPlanCompiler.compile(definition.toGraph(),
                Map.of("SOURCE.ORDERS", base, "source.orders_ext", extension,
                        "source.order_lines", collection),
                Map.of("QUERY.ORDERS_QUERY", target));

        assertThat(plan.projectionCode()).isEqualTo("orders");
        assertThat(plan.watermark().revisionColumn()).isEqualTo("revision");
        assertThat(plan.schemaPolicy().refreshEndpointEnabled()).isTrue();
        assertThat(plan.root().base().role()).isEqualTo(SourceRole.BASE);
        assertThat(plan.root().supports()).extracting(binding -> binding.table())
                .containsExactly("orders_ext");
        assertThat(plan.root().sourceSchemas()).containsKeys(
                plan.root().base().bindingId(), plan.root().supports().get(0).bindingId());
        assertThat(plan.root().targetSchema()).isEqualTo(target);
        assertThat(plan.root().writeColumns()).containsExactly("order_no", "status_text");
        assertThat(plan.root().columnRules()).anyMatch(rule -> rule.sourceBinding().equals("orders_ext")
                && rule.transformChain().size() == 1);
        assertThat(plan.root().children()).singleElement().satisfies(child -> {
            assertThat(child.base().table()).isEqualTo("order_lines");
            assertThat(child.children()).isEmpty();
            assertThat(child.writeColumns()).containsExactly("sku");
        });
    }

    private static TableSchema schema(String table, String... columns) {
        List<ColumnDefinition> definitions = java.util.stream.IntStream.range(0, columns.length)
                .mapToObj(index -> new ColumnDefinition(table, columns[index], "VARCHAR", Types.VARCHAR,
                        64, null, java.sql.DatabaseMetaData.columnNullable, null, "NO", "NO", index + 1))
                .toList();
        return new TableSchema(table, definitions);
    }
}
