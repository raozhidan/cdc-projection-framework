package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.DiffMode;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.expr.ExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.FieldTransformEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MergePolicyOverlayTest {

    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:merge-policy-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(dataSource));

        jdbcTemplate.execute("DROP TABLE IF EXISTS primary_src");
        jdbcTemplate.execute("DROP TABLE IF EXISTS overlay_src");
        jdbcTemplate.execute("DROP TABLE IF EXISTS target_query");
        jdbcTemplate.execute("CREATE TABLE primary_src (tenant_id BIGINT, order_no VARCHAR(64), order_status VARCHAR(32), version BIGINT, PRIMARY KEY(order_no))");
        jdbcTemplate.execute("CREATE TABLE overlay_src (tenant_id BIGINT, order_no VARCHAR(64), order_status VARCHAR(32), extra_col VARCHAR(64), PRIMARY KEY(order_no))");
        jdbcTemplate.execute("CREATE TABLE target_query (tenant_id BIGINT, order_no VARCHAR(64), order_status VARCHAR(32), extra_col VARCHAR(64), applied_owner_version BIGINT, applied_revision BIGINT, applied_writer_epoch INT, PRIMARY KEY(order_no))");

        jdbcTemplate.update("INSERT INTO primary_src VALUES (1, 'O1', 'PRIMARY', 1)");
        jdbcTemplate.update("INSERT INTO overlay_src VALUES (1, 'O1', 'OVERLAY', 'extra')");

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);
    }

    @Test
    void primaryWinsKeepsPrimaryValueOnConflict() {
        ProjectionGraph graph = compileGraph(MergePolicy.PRIMARY_WINS);
        AggregateJdbcSnapshotLoader loader = createLoader(graph);

        Map<String, Object> snapshot = loadSnapshot(loader, graph);

        assertThat(snapshot.get("ORDER_STATUS")).isEqualTo("PRIMARY");
        assertThat(snapshot.get("EXTRA_COL")).isEqualTo("extra");
    }

    @Test
    void overlayWinsOverwritesPrimaryOnConflict() {
        ProjectionGraph graph = compileGraph(MergePolicy.OVERLAY_WINS);
        AggregateJdbcSnapshotLoader loader = createLoader(graph);

        Map<String, Object> snapshot = loadSnapshot(loader, graph);

        assertThat(snapshot.get("ORDER_STATUS")).isEqualTo("OVERLAY");
        assertThat(snapshot.get("EXTRA_COL")).isEqualTo("extra");
    }

    @Test
    void fillMissingKeepsPrimaryOnConflict() {
        ProjectionGraph graph = compileGraph(MergePolicy.FILL_MISSING);
        AggregateJdbcSnapshotLoader loader = createLoader(graph);

        Map<String, Object> snapshot = loadSnapshot(loader, graph);

        assertThat(snapshot.get("ORDER_STATUS")).isEqualTo("PRIMARY");
        assertThat(snapshot.get("EXTRA_COL")).isEqualTo("extra");
    }

    @Test
    void strictThrowsOnConflictColumn() {
        ProjectionGraph graph = compileGraph(MergePolicy.STRICT);
        AggregateJdbcSnapshotLoader loader = createLoader(graph);

        assertThatThrownBy(() -> loadSnapshot(loader, graph))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("MergePolicy.STRICT");
    }

    private ProjectionGraph compileGraph(MergePolicy mergePolicy) {
        ProjectionDefinition projection = ProjectionDefinition.builder("merge-policy-test")
                .schema(DiffMode.OFF, true, false)
                .target(null, "target_query", target -> target
                        .uniqueKeyColumns("order_no")
                        .base(null, "primary_src", source -> source.key("order_no").tenantColumn("tenant_id"))
                        .support(null, "overlay_src", source -> source.key("order_no").tenantColumn("tenant_id")))
                .build();

        ProjectionGraph graph = projection.toGraph();
        TargetNode rootTarget = graph.rootTarget();
        return new ProjectionGraph(
                graph.projectionCode(),
                graph.driver(),
                graph.watermark(),
                graph.schemaPolicy(),
                 new TargetNode(
                        rootTarget.schema(), rootTarget.table(),
                        rootTarget.primaryKey(), rootTarget.uniqueKeyColumns(),
                        rootTarget.foreignKeyColumn(), rootTarget.tenantColumn(),
                        rootTarget.versionColumn(),
                        rootTarget.sourceBindings(), rootTarget.columnRules(),
                        rootTarget.children(),
                        mergePolicy, rootTarget.incrementalPolicy()
                 ),
                         graph.runtimePolicy()
                );
    }

    private AggregateJdbcSnapshotLoader createLoader(ProjectionGraph graph) {
        JdbcProjectionPlan plan = introspection.introspectAndValidate(graph);
        return new AggregateJdbcSnapshotLoader(
                plan, jdbcTemplate, transactionTemplate,
                new ExpressionEngine() {
                    @Override
                    public Object apply(String expression, Map<String, Object> sourceRow) { return null; }
                    @Override
                    public boolean supports(String expression) { return false; }
                }, new FieldTransformEngine());
    }

    private Map<String, Object> loadSnapshot(AggregateJdbcSnapshotLoader loader, ProjectionGraph graph) {
        var result = loader.load(1L, "O1");
        assertThat(result.getOutcome()).isEqualTo(com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome.READY);
        return result.getSnapshot().getData();
    }
}
