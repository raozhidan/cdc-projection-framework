package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 根更新 UPDATE SQL 形态回归测试。
 *
 * <p><b>目标不变式</b>：{@code writeRootNode} 行已存在分支走 UPDATE 时，WHERE 定位列
 * （{@code tenant_id}、唯一键 {@code order_no}）只应出现在 WHERE，绝不拼进 SET。此前实现
 * 用 {@code locator || headerLowerIndex.containsKey} 把定位列保留进 {@code updateCols}，
 * {@code buildDynamicUpdateSql} 又将其硬编码进 WHERE，产生
 * {@code UPDATE header_query SET tenant_id=?, order_no=?, status=?, ... WHERE tenant_id=? AND order_no=?}
 * 这类「定位列在 SET 里再写一遍」的误导性 SQL。</p>
 *
 * <p>BASE 根增量与 SUPPORT 根补列都会经过该 UPDATE 分支；两者断言 SET 子句不含定位列。</p>
 */
class RootUpdateSqlShapeTest {

    private static final String PROJECTION = "root-update-shape";
    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";

    private RecordingJdbcTemplate recJdbc;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:root-update-shape;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        recJdbc = new RecordingJdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        JdbcTemplate delegate = recJdbc;

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(delegate);
        introspection = new DdlIntrospectionService(reader);

        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                .watermark()
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(HEADER_UK)
                        .base(null, "agg_header", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL))
                        .support(null, "overlay_src", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL)))
                .build();
        ProjectionGraph graph = projection.toGraph();
        TargetNode root = graph.rootTarget();
        TargetNode newRoot = new TargetNode(root.schema(), root.table(), root.primaryKey(),
                root.uniqueKeyColumns(), root.foreignKeyColumn(), root.tenantColumn(), "version",
                root.sourceBindings(), root.columnRules(), root.excludedTargetColumns(), root.children(),
                MergePolicy.PRIMARY_WINS, root.incrementalPolicy());
        ProjectionGraph graphWithVersion = new ProjectionGraph(graph.projectionCode(), graph.driver(),
                graph.watermark(), graph.schemaPolicy(), newRoot, graph.runtimePolicy());

        JdbcProjectionPlan plan = introspection.introspectAndValidate(graphWithVersion);
        writer = new AggregateJdbcQueryWriter(plan, delegate, transactionTemplate);
        fallbackLoader = new AggregateJdbcSnapshotLoader(plan, delegate, transactionTemplate, null, null);
        CdcEventHolder.clear();
    }

    @Test
    @DisplayName("BASE 根增量 UPDATE：SET 子句不含 tenant_id/order_no 定位列")
    void baseRootIncrementalUpdateExcludesLocatorFromSet() {
        fullLoad(1L);
        recJdbc.sqlLog().clear();

        jdbcTemplate().update("UPDATE agg_header SET status=2, version=4 "
                + "WHERE tenant_id=1 AND order_no='O1'");
        Map<String, Object> image = new LinkedHashMap<>();
        image.put(TENANT_COL, 1);
        image.put(HEADER_UK, "O1");
        image.put("status", 2);
        image.put("version", 4);
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_header", "UPDATE", image);

        ProjectionWriteResult result = driveIncremental(4L);
        assertThat(result.isApplied()).isTrue();

        String updateSql = onlyHeaderUpdateSql();
        assertHeaderUpdateSql(updateSql);
        // 业务列仍被更新
        assertThat(headerStatus()).isEqualTo(2);
    }

    @Test
    @DisplayName("SUPPORT 根补列 UPDATE：SET 子句不含定位列，补列仍写入")
    void supportPatchUpdateExcludesLocatorFromSet() {
        fullLoad(1L);
        recJdbc.sqlLog().clear();

        jdbcTemplate().update("UPDATE overlay_src SET extra_col='extra9' "
                + "WHERE tenant_id=1 AND order_no='O1'");
        Map<String, Object> support = new LinkedHashMap<>();
        support.put(TENANT_COL, 1);
        support.put(HEADER_UK, "O1");
        support.put("remark", "OV");
        support.put("extra_col", "extra9");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE", support);

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        String updateSql = onlyHeaderUpdateSql();
        assertHeaderUpdateSql(updateSql);
        assertThat(headerExtraCol()).isEqualTo("extra9");
    }

    // ─── 断言工具 ───

    /** 断言 header_query 的 UPDATE 满足不变式：SET 不含定位列，WHERE 含定位列。 */
    private void assertHeaderUpdateSql(String sql) {
        String lower = sql.toLowerCase(Locale.ROOT);
        assertThat(lower)
                .as("必须是 header_query 的 UPDATE")
                .startsWith("update header_query set");
        String set = lower.substring(lower.indexOf("set ") + 4, lower.indexOf(" where "));
        String where = lower.substring(lower.indexOf(" where ") + 7);
        assertThat(set)
                .as("UPDATE SET 子句不得含 WHERE 定位列 tenant_id")
                .doesNotContain(TENANT_COL);
        assertThat(set)
                .as("UPDATE SET 子句不得含 WHERE 定位列唯一键 order_no")
                .doesNotContain(HEADER_UK);
        assertThat(where)
                .as("WHERE 子句必须含 tenant_id 与唯一键 order_no")
                .contains(TENANT_COL, HEADER_UK);
    }

    private String onlyHeaderUpdateSql() {
        return recJdbc.sqlLog().stream()
                .filter(s -> s.toLowerCase(Locale.ROOT).startsWith("update header_query"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未捕获到 header_query 的 UPDATE SQL, 实际捕获=" + recJdbc.sqlLog()));
    }

    private JdbcTemplate jdbcTemplate() {
        return recJdbc;
    }

    private ProjectionWriteResult driveIncremental(long revision) {
        SnapshotResult<SnapshotNode> loaded = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan(PROJECTION), jdbcTemplate(), transactionTemplate, null, null, fallbackLoader)
                .load(1L, "O1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        return writer.write(1L, "O1", loaded.getSnapshot(), loaded.getOwnerVersion(), revision, 0);
    }

    private void fullLoad(long revision) {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult r = writer.write(1L, "O1", full.getSnapshot(),
                full.getOwnerVersion(), revision, 0);
        assertThat(r.isApplied()).as("full load write failed").isTrue();
    }

    private int headerStatus() {
        return jdbcTemplate().queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
    }

    private String headerExtraCol() {
        return jdbcTemplate().queryForObject(
                "SELECT extra_col FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class);
    }

    private void seedSource() {
        jdbcTemplate().update("INSERT INTO agg_header (id, tenant_id, order_no, status, remark, version) "
                + "VALUES (888, 1, 'O1', 1, 'BASE_REMARK', 3)");
        jdbcTemplate().update("INSERT INTO overlay_src (tenant_id, order_no, remark, extra_col) "
                + "VALUES (1, 'O1', 'OVERLAY_REMARK', 'extra1')");
    }

    private void createTables() throws SQLException {
        try (java.sql.Connection conn = jdbcTemplate().getDataSource().getConnection();
             java.sql.Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            stmt.execute("CREATE TABLE agg_header ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "remark VARCHAR(64),"
                    + "version BIGINT NOT NULL DEFAULT 0)");
            stmt.execute("CREATE TABLE overlay_src ("
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "remark VARCHAR(64),"
                    + "extra_col VARCHAR(64),"
                    + "PRIMARY KEY(tenant_id, order_no))");
            stmt.execute("CREATE TABLE header_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "remark VARCHAR(64),"
                    + "extra_col VARCHAR(64),"
                    + "applied_owner_version BIGINT,"
                    + "applied_revision BIGINT,"
                    + "applied_writer_epoch INT)");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_header ON header_query(tenant_id, order_no)");
        }
    }

    /**
     * 记录所有 UPDATE SQL 的 JdbcTemplate 子类。仅重写测试关心的 {@code update(sql, Object...)}，
     * 其余读写委托父类（源码读写不影响记录）。
     */
    static class RecordingJdbcTemplate extends JdbcTemplate {
        private final java.util.List<String> sqlLog = new ArrayList<>();

        RecordingJdbcTemplate(DataSource ds) {
            super(ds);
        }

        @Override
        public int update(String sql, Object... args) {
            sqlLog.add(sql);
            return super.update(sql, args);
        }

        java.util.List<String> sqlLog() {
            return sqlLog;
        }
    }
}
