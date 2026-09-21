package com.lsym.infrastructure.cdc.projection.mapping.ir;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import org.junit.jupiter.api.Test;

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
}
