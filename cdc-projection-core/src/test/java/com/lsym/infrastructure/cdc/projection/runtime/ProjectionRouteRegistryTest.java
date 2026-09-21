package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class ProjectionRouteRegistryTest {

    @Test
    void routesQualifiedTableOnlyToMatchingSchemaDescriptor() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                qualifiedDescriptor("fulfillment-a", "oms_fulfillment", "oms_order"),
                qualifiedDescriptor("fulfillment-b", "wms_fulfillment", "oms_order")
        ));

        assertThat(registry.routesFor("oms_fulfillment", "oms_order"))
                .extracting(ProjectionRouteRegistry.ProjectionRoute::projectionCode)
                .containsExactly("fulfillment-a");
        assertThat(registry.routesFor("wms_fulfillment", "oms_order"))
                .extracting(ProjectionRouteRegistry.ProjectionRoute::projectionCode)
                .containsExactly("fulfillment-b");
    }

    @Test
    void routesQualifiedMissDoesNotCrossRouteToAnotherSchema() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                qualifiedDescriptor("fulfillment-a", "oms_fulfillment", "oms_order")
        ));

        assertThat(registry.routesFor("wms_fulfillment", "oms_order")).isEmpty();
    }

    @Test
    void routesBareOnlyDescriptorForNonBlankSchemaFallback() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                bareOnlyDescriptor("legacy-order", "oms_order")
        ));

        assertThat(registry.routesFor("any_schema", "oms_order"))
                .extracting(ProjectionRouteRegistry.ProjectionRoute::projectionCode)
                .containsExactly("legacy-order");
    }

    @Test
    void routesBlankSchemaFallsBackToBareLookup() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                bareOnlyDescriptor("legacy-order", "oms_order")
        ));

        assertThat(registry.routesFor("  ", "oms_order"))
                .extracting(ProjectionRouteRegistry.ProjectionRoute::projectionCode)
                .containsExactly("legacy-order");
    }

    @Test
    void routesPreserveDeclarationOrderAndCaseInsensitivity() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                bareOnlyDescriptor("first", " OMS_ORDER "),
                bareOnlyDescriptor("second", "oms_order")
        ));

        assertThat(registry.routesFor("oms_order"))
                .extracting(ProjectionRouteRegistry.ProjectionRoute::projectionCode)
                .containsExactly("first", "second");
        assertThat(registry.routesFor("OMS_ORDER"))
                .extracting(ProjectionRouteRegistry.ProjectionRoute::projectionCode)
                .containsExactly("first", "second");
    }

    @Test
    void sourceTablesExposeQualifiedAndBareNamesForQualifiedDescriptors() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                qualifiedDescriptor("fulfillment-a", "oms_fulfillment", "oms_order")
        ));

        assertThat(registry.sourceTables())
                .containsExactlyInAnyOrder("oms_fulfillment.oms_order", "oms_order");
    }

    @Test
    void routeCountDoesNotDoubleCountQualifiedDescriptors() {
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(
                qualifiedDescriptor("fulfillment-a", "oms_fulfillment", "oms_order"),
                bareOnlyDescriptor("legacy-order", "oms_order")
        ));

        assertThat(registry.routeCount()).isEqualTo(2);
    }

    private static ProjectionDescriptor qualifiedDescriptor(String projectionCode, String schemaName, String tableName) {
        String qualifiedTable = schemaName + "." + tableName;
        return new ProjectionDescriptor() {
            @Override
            public String projectionCode() {
                return projectionCode;
            }

            @Override
            public Set<String> sourceTables() {
                return Set.of(qualifiedTable, tableName);
            }

            @Override
            public Set<String> qualifiedSourceTables() {
                return Set.of(qualifiedTable);
            }

            @Override
            public String aggregateKeyColumn() {
                return "order_id";
            }

            @Override
            public String queryTable() {
                return "query_table";
            }

            @Override
            public Set<String> queryUniqueKeys() {
                return Set.of("order_id");
            }
        };
    }

    private static ProjectionDescriptor bareOnlyDescriptor(String projectionCode, String tableName) {
        return simpleDescriptor(projectionCode, Set.of(tableName));
    }

    private static ProjectionDescriptor simpleDescriptor(String projectionCode, Set<String> sourceTables) {
        return new ProjectionDescriptor() {
            @Override
            public String projectionCode() {
                return projectionCode;
            }

            @Override
            public Set<String> sourceTables() {
                return sourceTables;
            }

            @Override
            public String aggregateKeyColumn() {
                return "order_id";
            }

            @Override
            public String queryTable() {
                return "query_table";
            }

            @Override
            public Set<String> queryUniqueKeys() {
                return Set.of("order_id");
            }
        };
    }
}
