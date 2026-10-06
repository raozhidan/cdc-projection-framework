package pi.bullet.cdc.projection.mapping.ir;

import pi.bullet.cdc.projection.mapping.dsl.ProjectionDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IrValidatorTest {

    @Test
    void shouldAcceptBaseSupportRootAndBaseChild() {
        ProjectionGraph graph = ProjectionDefinition.builder("ORDER_READ_MODEL")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source.key("order_no"))
                        .support("source", "order_extension", source -> source.key("order_no"))
                        .childTarget("query", "order_line_query", child -> child
                                .uniqueKeyColumns("line_no")
                                .base("source", "order_lines", source -> source.key("order_no"))))
                .build()
                .toGraph();

        assertThat(IrValidator.validate(graph)).isEmpty();
    }

    @Test
    void shouldRejectRootAndChildWithoutBaseDuringDefinitionBuild() {
        assertThatThrownBy(() -> ProjectionDefinition.builder("INVALID_ROLES")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .support("source", "order_lines", source -> source.key("order_no"))
                        .childTarget("query", "order_line_query", child -> child
                                .uniqueKeyColumns("line_no")
                                .support("source", "order_lines", source -> source.key("order_no"))))
                .build())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldRejectChildTargetWithoutUniqueKeys() {
        // 直接构造 IR（绕过 DSL 自动补全）模拟漏配 uniqueKey 的子目标：
        // DELETE/UPDATE 会退化为按外键全删/全改，必须在编译期拦截（D5）
        SourceBinding childBase = new SourceBinding(
                SourceBinding.stableId("source", "order_lines", SourceRole.BASE, "order_no"),
                "source", "order_lines", SourceRole.BASE, "order_no", null, "tenant_id", 0, List.of());
        TargetNode child = new TargetNode(
                "query", "order_line_query", "id", List.of(),
                "order_no", "tenant_id", "version",
                List.of(childBase), List.of(), List.of(), List.of(), null, null);
        SourceBinding rootBase = new SourceBinding(
                SourceBinding.stableId("source", "orders", SourceRole.BASE, "order_no"),
                "source", "orders", SourceRole.BASE, "order_no", null, "tenant_id", 0, List.of());
        TargetNode root = new TargetNode(
                "query", "order_query", "order_no", List.of("order_no"),
                "", "tenant_id", "version",
                List.of(rootBase), List.of(), List.of(), List.of(child), null, null);
        ProjectionGraph graph = new ProjectionGraph(
                "MISSING_CHILD_UK", "cdc", null, null, root, null);

        assertThat(IrValidator.validate(graph))
                .anyMatch(e -> e.contains("uniqueKeyColumns"));
    }

    @Test
    void shouldRejectTargetWithEmptyUniqueKeyColumnNames() {
        SourceBinding rootBase = new SourceBinding(
                SourceBinding.stableId("source", "orders", SourceRole.BASE, "order_no"),
                "source", "orders", SourceRole.BASE, "order_no", null, "tenant_id", 0, List.of());
        TargetNode root = new TargetNode(
                "query", "order_query", "order_no", List.of(""),
                "", "tenant_id", "version",
                List.of(rootBase), List.of(), List.of(), List.of(), null, null);
        ProjectionGraph graph = new ProjectionGraph(
                "EMPTY_UK_NAME", "cdc", null, null, root, null);

        assertThat(IrValidator.validate(graph))
                .anyMatch(e -> e.contains("uniqueKeyColumns"));
    }
}
