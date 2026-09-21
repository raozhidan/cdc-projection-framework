package com.lsym.infrastructure.cdc.projection.mapping;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentLookup;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MappingProjectionDescriptorTest {

    @Test
    void shouldDescribeOneRootAndItsChildCollectionSource() {
        ProjectionDefinition definition = ProjectionDefinition.builder("ORDER_READ_MODEL")
                .target("query", "order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("source", "orders", source -> source.key("order_no"))
                        .childTarget("query", "line_query", child -> child
                                .uniqueKeyColumns("line_no")
                                .base("source", "order_lines", source -> source.key("order_no"))))
                .build();

        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        assertThat(descriptor.sourceTables())
                .containsExactly("source.orders", "orders", "source.order_lines", "order_lines");
        assertThat(descriptor.aggregateKeyColumnFor("order_lines")).isEqualTo("order_no");
        assertThat(definition.toGraph().rootTarget().children().get(0).sourceBindings())
                .extracting(binding -> binding.role())
                .containsExactly(SourceRole.BASE);
    }

    @Test
    void shouldExposeQualifiedAndBareSourceTableNames() {
        ProjectionDefinition definition = ProjectionDefinition.builder("FULFILLMENT_READ_MODEL")
                .target("oms_query", "oms_order_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base("oms_fulfillment", "oms_order", source -> source.key("order_no")))
                .build();

        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        assertThat(descriptor.sourceTables())
                .containsExactlyInAnyOrder("oms_fulfillment.oms_order", "oms_order");
        assertThat(descriptor.qualifiedSourceTables()).containsExactly("oms_fulfillment.oms_order");
    }

    @Test
    void shouldResolveSupportTableAggregateColumnByItsOwnForeignKey() {
        // 根聚合键是 delivery_order_no，但 SUPPORT 表按 fulfillment_no（履约单号）关联，
        // 二者取值不同。aggregateKeyColumnFor 必须返回 SUPPORT 自身外键列，否则路由按
        // delivery_order_no 从 SUPPORT 事件取值会得到空，事件被静默丢弃。
        ProjectionDefinition definition = ProjectionDefinition.builder("FULFILLMENT_READ_MODEL")
                .target("query", "delivery_order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base("oms_fulfillment", "oms_fulfillment_delivery_order",
                                source -> source.key("delivery_order_no"))
                        .support("oms_fulfillment", "oms_fulfillment_store_ext",
                                source -> source.key("fulfillment_no")
                                        .noTenantColumn()
                                        .parentKey("fulfillment_no")))
                .build();

        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        // 投影级聚合键仍是根聚合键
        assertThat(descriptor.aggregateKeyColumn()).isEqualTo("delivery_order_no");
        // 根表按自身外键列定位
        assertThat(descriptor.aggregateKeyColumnFor("oms_fulfillment_delivery_order")).isEqualTo("delivery_order_no");
        // SUPPORT 表按自身外键列（fulfillment_no）定位，而非根聚合键 delivery_order_no
        assertThat(descriptor.aggregateKeyColumnFor("oms_fulfillment_store_ext")).isEqualTo("fulfillment_no");
    }

    @Test
    void shouldExposeTenantlessSourceTablesFromBindingDeclaration() {
        ProjectionDefinition definition = ProjectionDefinition.builder("TENANTLESS_READ_MODEL")
                .target("query", "cfg_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("oms_business", "oms_order", source -> source.key("id"))
                        .support("shared", "oms_config", source -> source
                                .key("id")
                                .noTenantColumn()))
                .build();

        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        assertThat(descriptor.tenantlessSourceTables()).contains("oms_config", "shared.oms_config");
        // 带 schema 的事件按 schema.table 全名匹配
        assertThat(descriptor.isSourceTableTenantless("oms_config", "shared")).isTrue();
        // 未带 schema 的事件按裸名兜底匹配
        assertThat(descriptor.isSourceTableTenantless("oms_config", null)).isTrue();
        // 声明为无租户的表即便事件携带非声明 schema，也按裸名兜底命中
        assertThat(descriptor.isSourceTableTenantless("oms_config", "other_schema")).isTrue();
        // 有租户列的基础表不应被判为无租户
        assertThat(descriptor.isSourceTableTenantless("oms_order", "oms_business")).isFalse();
    }

    @Test
    void shouldBuildSupportParentLookupOnlyForRootSupportWithParentKey() {
        // 根聚合键 delivery_order_no；根级 SUPPORT store_ext 声明 parentKey（需反查）；
        // tag_ext 未声明（透传，不反查）；子级 line_ext 即使声明了也不构建（1:N 歧义）
        ProjectionDefinition definition = ProjectionDefinition.builder("DELIVERY_READ_MODEL")
                .target("query", "delivery_order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base("oms", "delivery_order",
                                source -> source.key("delivery_order_no"))
                        .support("oms", "store_ext", source -> source
                                .key("fulfillment_no").noTenantColumn()
                                .parentKey("fulfillment_no"))
                        .support("oms", "tag_ext", source -> source
                                .key("delivery_order_no").noTenantColumn())
                        .childTarget("query", "line_query", line -> line
                                .uniqueKeyColumns("line_no")
                                .foreignKeyColumn("delivery_order_no")
                                .base("oms", "order_line",
                                        source -> source.key("delivery_order_no"))
                                .support("oms", "line_ext", source -> source
                                        .key("fulfillment_no").noTenantColumn()
                                        .parentKey("fulfillment_no"))))
                .build();

        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        // 根级 SUPPORT + parentKey：生成反查元数据（裸名与全名均可命中）
        SupportParentLookup byBare = descriptor.supportParentLookupFor("store_ext", null);
        SupportParentLookup byQualified = descriptor.supportParentLookupFor("store_ext", "oms");
        assertThat(byBare).isNotNull();
        assertThat(byQualified).isNotNull();
        assertThat(byBare.parentTable()).isEqualTo("oms.delivery_order");
        assertThat(byBare.parentForeignKeyColumn()).isEqualTo("fulfillment_no");
        assertThat(byBare.rootAggregateKeyColumn()).isEqualTo("delivery_order_no");

        // 根 BASE：不反查
        assertThat(descriptor.supportParentLookupFor("delivery_order", "oms")).isNull();
        // 根级 SUPPORT 未声明 parentKey：透传模型，不反查
        assertThat(descriptor.supportParentLookupFor("tag_ext", null)).isNull();
        // 子级 SUPPORT：1:N 歧义，不反查
        assertThat(descriptor.supportParentLookupFor("line_ext", "oms")).isNull();
        // 子级 BASE：不反查
        assertThat(descriptor.supportParentLookupFor("order_line", "oms")).isNull();
        // 未订阅表：不反查
        assertThat(descriptor.supportParentLookupFor("no_such_table", null)).isNull();
    }
}
