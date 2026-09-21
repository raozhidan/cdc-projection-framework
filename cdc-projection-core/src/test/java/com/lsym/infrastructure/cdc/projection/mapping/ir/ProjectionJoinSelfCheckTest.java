package com.lsym.infrastructure.cdc.projection.mapping.ir;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ProjectionJoinSelfCheck} 单测：根级 SUPPORT 扇出安全性自检。
 *
 * <p>覆盖三类配置：声明 parentKey（安全）、透传且关联列=根聚合键（安全）、
 * 透传但关联列≠根聚合键（不安全，告警）；并验证自检范围仅限根级 SUPPORT。</p>
 */
class ProjectionJoinSelfCheckTest {

    @Test
    @DisplayName("根级 SUPPORT 声明 parentKey：反查扇出，安全")
    void rootSupportWithParentKeyIsSafe() {
        ProjectionGraph graph = ProjectionDefinition.builder("P")
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base(null, "delivery_order", s -> s.key("delivery_order_no").tenantColumn("tenant_id"))
                        .support(null, "store_ext", s -> s
                                .key("fulfillment_no").noTenantColumn()
                                .parentKey("fulfillment_no")))
                .build().toGraph();
        assertThat(ProjectionJoinSelfCheck.check(graph)).isEmpty();
    }

    @Test
    @DisplayName("根级 SUPPORT 未声明 parentKey 但关联列=根聚合键：透传安全，不告警")
    void passThroughWithSameJoinColumnIsSafe() {
        ProjectionGraph graph = ProjectionDefinition.builder("P")
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base(null, "delivery_order", s -> s.key("delivery_order_no").tenantColumn("tenant_id"))
                        .support(null, "tag_ext", s -> s.key("delivery_order_no").noTenantColumn()))
                .build().toGraph();
        assertThat(ProjectionJoinSelfCheck.check(graph)).isEmpty();
    }

    @Test
    @DisplayName("根级 SUPPORT 未声明 parentKey 且关联列≠根聚合键：扇出不安全，告警")
    void passThroughWithDifferentJoinColumnWarns() {
        ProjectionGraph graph = ProjectionDefinition.builder("P")
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base(null, "delivery_order", s -> s.key("delivery_order_no").tenantColumn("tenant_id"))
                        .support(null, "store_ext", s -> s.key("fulfillment_no").noTenantColumn()))
                .build().toGraph();
        List<String> warnings = ProjectionJoinSelfCheck.check(graph);
        assertThat(warnings).hasSize(1);
        assertThat(warnings.get(0))
                .contains("store_ext")
                .contains("parentKey")
                .contains("fulfillment_no")
                .contains("delivery_order_no");
    }

    @Test
    @DisplayName("子级 SUPPORT 不参与本自检（自检范围仅限根级扇出）")
    void childSupportNotChecked() {
        ProjectionGraph graph = ProjectionDefinition.builder("P")
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base(null, "delivery_order", s -> s.key("delivery_order_no").tenantColumn("tenant_id"))
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns("line_no")
                                .foreignKeyColumn("delivery_order_no")
                                .base(null, "order_line", s -> s.key("delivery_order_no").tenantColumn("tenant_id"))
                                .support(null, "line_ext", s -> s.key("fulfillment_no").noTenantColumn())))
                .build().toGraph();
        assertThat(ProjectionJoinSelfCheck.check(graph)).isEmpty();
    }

    @Test
    @DisplayName("null 图返回空清单")
    void nullGraphReturnsEmpty() {
        assertThat(ProjectionJoinSelfCheck.check(null)).isEmpty();
    }
}
