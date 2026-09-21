package com.lsym.infrastructure.cdc.projection.mapping.dsl;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProjectionDefinitionTest {

    @Test
    void shouldBuildOneRootWithOptionalChildTreeAndFinalSourceRoles() {
        ProjectionGraph graph = ProjectionDefinition.builder("ORDER_READ_MODEL")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source
                                .key("order_no"))
                        .support("source", "order_extension", source -> source
                                .key("order_no"))
                        .childTarget("query", "order_line_query", child -> child
                                .uniqueKeyColumns("line_no")
                                .base("source", "order_lines", source -> source
                                        .key("order_no"))))
                .build()
                .toGraph();

        assertThat(graph.rootTarget().table()).isEqualTo("order_query");
        assertThat(graph.rootTarget().sourceBindings())
                .extracting(binding -> binding.role())
                .containsExactly(SourceRole.BASE, SourceRole.SUPPORT);
        assertThat(graph.rootTarget().children()).hasSize(1);
        assertThat(graph.rootTarget().children().get(0).sourceBindings())
                .extracting(binding -> binding.role())
                .containsExactly(SourceRole.BASE);
    }

    @Test
    void shouldRejectSecondRootDeclaration() {
        assertThatThrownBy(() -> ProjectionDefinition.builder("TWO_ROOTS")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source.key("order_no")))
                .target("query", "summary_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source.key("order_no")))
                .build())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldRejectRootWithoutBase() {
        assertThatThrownBy(() -> ProjectionDefinition.builder("ROOT_WITHOUT_BASE")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .support("source", "order_lines", source -> source.key("order_no")))
                .build())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldRejectChildWithoutBase() {
        assertThatThrownBy(() -> ProjectionDefinition.builder("CHILD_WITHOUT_BASE")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source.key("order_no"))
                        .childTarget("query", "order_line_query", child -> child
                                .uniqueKeyColumns("line_no")
                                .support("source", "order_lines", source -> source.key("order_no"))))
                .build())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldInheritTenantColumnByDefaultAndHonorNoTenantColumn() {
        ProjectionGraph graph = ProjectionDefinition.builder("TENANT_FLAG_MODEL")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id"))
                        .support("shared", "config", source -> source
                                .key("id")
                                .noTenantColumn()))
                .build()
                .toGraph();

        SourceBinding base = graph.rootTarget().sourceBindings().stream()
                .filter(b -> b.role() == SourceRole.BASE).findFirst().orElseThrow();
        SourceBinding support = graph.rootTarget().sourceBindings().stream()
                .filter(b -> b.role() == SourceRole.SUPPORT).findFirst().orElseThrow();

        assertThat(base.hasTenantColumn()).isTrue();
        assertThat(support.hasTenantColumn()).isFalse();
    }

    @Test
    void shouldDefaultWatermarkToDisabledAndHonorExplicitEnable() {
        // 默认不启用：graph.watermark() 为 null，表示写入路径跳过水位强校验
        ProjectionGraph disabled = ProjectionDefinition.builder("WATERMARK_DISABLED_MODEL")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id")))
                .build()
                .toGraph();
        assertThat(disabled.watermark()).isNull();

        // 无参启用：使用默认三元组列名
        ProjectionGraph defaultCols = ProjectionDefinition.builder("WATERMARK_DEFAULT_MODEL")
                .watermark()
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id")))
                .build()
                .toGraph();
        assertThat(defaultCols.watermark().ownerVersionColumn()).isEqualTo("applied_owner_version");
        assertThat(defaultCols.watermark().revisionColumn()).isEqualTo("applied_revision");
        assertThat(defaultCols.watermark().writerEpochColumn()).isEqualTo("applied_writer_epoch");

        // 三参启用：自定义水位列名
        ProjectionGraph custom = ProjectionDefinition.builder("WATERMARK_CUSTOM_MODEL")
                .watermark("wm_owner", "wm_revision", "wm_epoch")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id")))
                .build()
                .toGraph();
        assertThat(custom.watermark().ownerVersionColumn()).isEqualTo("wm_owner");
        assertThat(custom.watermark().revisionColumn()).isEqualTo("wm_revision");
        assertThat(custom.watermark().writerEpochColumn()).isEqualTo("wm_epoch");
    }

    @Test
    void shouldSupportPartialWatermarkColumnsAndRejectAllNull() {
        // 部分配置：只校验 revision，其余列传 null 表示不校验/不写入
        ProjectionGraph partial = ProjectionDefinition.builder("WATERMARK_PARTIAL_MODEL")
                .watermark(null, "applied_revision", null)
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id")))
                .build()
                .toGraph();
        assertThat(partial.watermark().revisionColumn()).isEqualTo("applied_revision");
        assertThat(partial.watermark().ownerVersionColumn()).isNull();
        assertThat(partial.watermark().writerEpochColumn()).isNull();
        assertThat(partial.watermark().configuredColumns())
                .containsExactly("applied_revision");

        // 配置两列：configuredColumns 按固定优先序 epoch -> revision -> ownerVersion 返回
        ProjectionGraph twoCols = ProjectionDefinition.builder("WATERMARK_TWO_COLS_MODEL")
                .watermark("applied_owner_version", "applied_revision", null)
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id")))
                .build()
                .toGraph();
        assertThat(twoCols.watermark().configuredColumns())
                .containsExactly("applied_revision", "applied_owner_version");

        // 全部传 null：至少需要一列，直接拒绝
        assertThatThrownBy(() -> ProjectionDefinition.builder("WATERMARK_ALL_NULL_MODEL")
                .watermark(null, " ", null)
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("source", "orders", source -> source.key("id")))
                .build())
                .isInstanceOf(IllegalArgumentException.class);
    }
}
