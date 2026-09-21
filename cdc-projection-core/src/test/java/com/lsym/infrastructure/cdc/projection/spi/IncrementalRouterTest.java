package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.mapping.DiffMode;
import com.lsym.infrastructure.cdc.projection.mapping.ir.IncrementalPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.RuntimePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SchemaPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.ir.WatermarkPolicy;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IncrementalRouterTest {
    private static final String PROJECTION_CODE = "TEST_ROUTER";

    private ProjectionGraph buildGraph() {
        SourceBinding rootBase = binding("root-base", "root_base", SourceRole.BASE, "id");
        SourceBinding rootSupport = binding("root-support", "root_support", SourceRole.SUPPORT, "id");
        SourceBinding childBase = binding("child-base", "child_base", SourceRole.BASE, "line_no");
        SourceBinding childSupport = binding("child-support", "child_support", SourceRole.SUPPORT, "line_no");
        TargetNode child = target("child_target", "line_no", "id", List.of(childBase, childSupport), List.of());
        TargetNode root = target("root_target", "id", null, List.of(rootBase, rootSupport), List.of(child));
        return new ProjectionGraph(PROJECTION_CODE, "CDC", new WatermarkPolicy("ov", "rev", "epoch"),
                new SchemaPolicy(DiffMode.OFF, true, false), root, new RuntimePolicy(true, true));
    }

    @Test
    void routesRootBaseToUpsertRoot() {
        assertThat(route("root_base", false).action()).isEqualTo(IncrementalRouter.IncrementalAction.UPSERT_ROOT);
    }

    @Test
    void routesRootSupportToMergeSupportRoot() {
        assertThat(route("root_support", false).action()).isEqualTo(IncrementalRouter.IncrementalAction.MERGE_SUPPORT_ROOT);
    }

    @Test
    void routesChildBaseToUpsertChildRow() {
        IncrementalRouter.IncrementalRoute route = route("child_base", false);
        assertThat(route.action()).isEqualTo(IncrementalRouter.IncrementalAction.UPSERT_CHILD_ROW);
        assertThat(route.target().table()).isEqualTo("child_target");
    }

    @Test
    void routesChildSupportToMergeSupportChild() {
        assertThat(route("child_support", false).action()).isEqualTo(IncrementalRouter.IncrementalAction.MERGE_SUPPORT_CHILD);
    }

    @Test
    void routesBaseDeleteToDeleteRow() {
        assertThat(route("child_base", true).action()).isEqualTo(IncrementalRouter.IncrementalAction.DELETE_ROW);
    }

    @Test
    void routesSupportDeleteToDegradeFull() {
        assertThat(route("child_support", true).action()).isEqualTo(IncrementalRouter.IncrementalAction.DEGRADE_FULL);
    }

    @Test
    void routesUnknownTableToEmpty() {
        assertThat(new DefaultIncrementalRouter().route(PROJECTION_CODE, "ghost", Map.of(), false, buildGraph())).isEmpty();
    }

    @Test
    void routesSchemaPrefixedTable() {
        assertThat(route("s.root_base", false).action()).isEqualTo(IncrementalRouter.IncrementalAction.UPSERT_ROOT);
    }

    @Test
    void customRouterCanOverrideRouting() {
        ProjectionGraph graph = buildGraph();
        IncrementalRouter custom = (code, table, image, deleted, ignored) -> List.of(new IncrementalRouter.IncrementalRoute(
                graph.rootTarget(), graph.rootTarget().baseBinding(), IncrementalRouter.IncrementalAction.IGNORE));
        assertThat(custom.route(PROJECTION_CODE, "root_base", Map.of(), false, graph).get(0).action())
                .isEqualTo(IncrementalRouter.IncrementalAction.IGNORE);
    }

    private IncrementalRouter.IncrementalRoute route(String table, boolean deleted) {
        return new DefaultIncrementalRouter().route(PROJECTION_CODE, table, Map.of(), deleted, buildGraph()).get(0);
    }

    private SourceBinding binding(String id, String table, SourceRole role, String key) {
        return new SourceBinding(id, "s", table, role, key, null, "tenant_id",
                role == SourceRole.SUPPORT ? 1 : 0, List.of());
    }

    private TargetNode target(String table, String primaryKey, String foreignKey, List<SourceBinding> bindings,
                              List<TargetNode> children) {
        return new TargetNode("s", table, primaryKey, List.of(primaryKey), foreignKey, "tenant_id", "version",
                bindings, List.of(), List.of(), children, MergePolicy.PRIMARY_WINS, IncrementalPolicy.UPSERT_ROW);
    }
}
