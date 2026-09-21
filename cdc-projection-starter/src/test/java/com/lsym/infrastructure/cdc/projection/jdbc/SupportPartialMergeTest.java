package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SUPPORT 源变更部分合并测试：验证 {@code MERGE_SUPPORT_ROOT} / {@code MERGE_SUPPORT_CHILD}
 * 不再退化全量，而是只把 SUPPORT 补列合并进目标读表，并按 {@link MergePolicy} 裁决重叠列。
 *
 * <p>对照全量回读（{@link MergePolicyOverlayTest}）：本测试驱动完整增量链路
 * CdcEventHolder → IncrementalAggregateJdbcLoader → AggregateJdbcQueryWriter，
 * 断言读表最终状态与全量回读语义一致，且 BASE 列不被 SUPPORT 变更覆盖。</p>
 */
class SupportPartialMergeTest {

    private static final String PROJECTION = "support-partial-merge";
    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";
    private static final String LINE_FK = "order_no";
    private static final String LINE_UK = "line_no";

    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;
    private ProjectionGraph projectionGraph;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:support-partial-merge;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);
    }

    private void compileProjection(MergePolicy rootMergePolicy) {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(HEADER_UK)
                        .base(null, "agg_header", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL))
                        .support(null, "overlay_src", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL))
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns(LINE_UK)
                                .foreignKeyColumn(LINE_FK)
                                .base(null, "agg_line", source -> source.key(LINE_FK).tenantColumn(TENANT_COL))
                                .support(null, "agg_line_ext", source -> source.key(LINE_FK).tenantColumn(TENANT_COL))))
                .build();
        ProjectionGraph graph = projection.toGraph();
        TargetNode root = graph.rootTarget();
        TargetNode newRoot = new TargetNode(root.schema(), root.table(), root.primaryKey(),
                root.uniqueKeyColumns(), root.foreignKeyColumn(), root.tenantColumn(), root.versionColumn(),
                root.sourceBindings(), root.columnRules(), root.excludedTargetColumns(), root.children(),
                rootMergePolicy, root.incrementalPolicy());
        projectionGraph = new ProjectionGraph(graph.projectionCode(), graph.driver(), graph.watermark(),
                graph.schemaPolicy(), newRoot, graph.runtimePolicy());

        JdbcProjectionPlan plan = introspection.introspectAndValidate(projectionGraph);
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
        fallbackLoader = new AggregateJdbcSnapshotLoader(plan, jdbcTemplate, transactionTemplate, null, null);
        CdcEventHolder.clear();
    }

    @Test
    @DisplayName("根 SUPPORT 变更(PRIMARY_WINS)：重叠列保留 BASE 值，非重叠补列更新，不退化全量")
    void rootSupportPrimaryWins() {
        compileProjection(MergePolicy.PRIMARY_WINS);
        fullLoad();

        // 源库 overlay_src 变更：remark 冲突列 -> OVERLAY_REMARK2，extra_col 补列 -> extra2
        jdbcTemplate.update("UPDATE overlay_src SET remark='OVERLAY_REMARK2', extra_col='extra2' "
                + "WHERE tenant_id=1 AND order_no='O1'");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE",
                supportImage("O1", "OVERLAY_REMARK2", "extra2"));

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        assertThat(headerRemark()).isEqualTo("BASE_REMARK");   // 重叠列：PRIMARY_WINS 保留主源
        assertThat(headerExtraCol()).isEqualTo("extra2");      // 非重叠补列：已更新
        // 验证未退化全量：读表头状态(status)仍是全量建行的值，未被重新回源刷新为其它
        assertThat(headerStatus()).isEqualTo(1);
    }

    @Test
    @DisplayName("根 SUPPORT 变更(OVERLAY_WINS)：重叠列被 SUPPORT 覆盖，非重叠补列更新")
    void rootSupportOverlayWins() {
        compileProjection(MergePolicy.OVERLAY_WINS);
        fullLoad();

        jdbcTemplate.update("UPDATE overlay_src SET remark='OVERLAY_REMARK2', extra_col='extra2' "
                + "WHERE tenant_id=1 AND order_no='O1'");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE",
                supportImage("O1", "OVERLAY_REMARK2", "extra2"));

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        assertThat(headerRemark()).isEqualTo("OVERLAY_REMARK2"); // 重叠列：OVERLAY_WINS 被覆盖
        assertThat(headerExtraCol()).isEqualTo("extra2");
    }

    @Test
    @DisplayName("子 SUPPORT 变更：仅把补列合并进子行读表，BASE 子列不被覆盖")
    void childSupportPartialMerge() {
        compileProjection(MergePolicy.PRIMARY_WINS);
        fullLoad();

        // 源库 agg_line_ext（子 SUPPORT）变更：ext_note -> note2
        jdbcTemplate.update("UPDATE agg_line_ext SET ext_note='note2' "
                + "WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'");
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put(TENANT_COL, 1);
        afterImage.put(LINE_FK, "O1");
        afterImage.put(LINE_UK, "L1");
        afterImage.put("ext_note", "note2");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line_ext", "UPDATE", afterImage);

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        assertThat(lineExtNote("L1")).isEqualTo("note2"); // 子 SUPPORT 补列已合并
        assertThat(lineQty("L1")).isEqualTo(3);           // BASE 子列不变
    }

    @Test
    @DisplayName("根 SUPPORT 变更但读表根行不存在：忽略，不 INSERT 建行、不退化全量")
    void rootSupportIgnoresMissingRootRow() {
        compileProjection(MergePolicy.PRIMARY_WINS);
        // 不做全量加载：读表 header_query 尚无行

        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE",
                supportImage("O1", "OVERLAY_REMARK2", "extra2"));

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        // 读表根行未被创建（SUPPORT 只补列，行由 BASE 事件建）
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM header_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
        assertThat(count).isZero();
    }

    @Test
    @DisplayName("子 SUPPORT 变更但子行不存在：忽略，不 INSERT 子行")
    void childSupportIgnoresMissingChildRow() {
        compileProjection(MergePolicy.PRIMARY_WINS);
        fullLoad();
        // 删除读表子行，模拟子行尚未由 BASE 事件建立/已删除
        jdbcTemplate.update("DELETE FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'");

        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put(TENANT_COL, 1);
        afterImage.put(LINE_FK, "O1");
        afterImage.put(LINE_UK, "L1");
        afterImage.put("ext_note", "note2");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line_ext", "UPDATE", afterImage);

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                Integer.class);
        assertThat(count).isZero();
    }

    // ─── 工具 ───

    private ProjectionWriteResult driveIncremental(long revision) {
        SnapshotResult<SnapshotNode> loaded = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan(PROJECTION), jdbcTemplate, transactionTemplate, null, null, fallbackLoader)
                .load(1L, "O1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        return writer.write(1L, "O1", loaded.getSnapshot(), loaded.getOwnerVersion(), revision, 0);
    }

    private void fullLoad() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult r = writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();
    }

    private Map<String, Object> supportImage(String orderNo, String remark, String extraCol) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(TENANT_COL, 1);
        row.put(HEADER_UK, orderNo);
        row.put("remark", remark);
        row.put("extra_col", extraCol);
        return row;
    }

    private String headerRemark() {
        return jdbcTemplate.queryForObject(
                "SELECT remark FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class);
    }

    private String headerExtraCol() {
        return jdbcTemplate.queryForObject(
                "SELECT extra_col FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class);
    }

    private int headerStatus() {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
    }

    private String lineExtNote(String lineNo) {
        return jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                String.class, lineNo);
    }

    private int lineQty(String lineNo) {
        return jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                Integer.class, lineNo);
    }

    private void seedSource() {
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, remark, version) "
                + "VALUES (888, 1, 'O1', 1, 'BASE_REMARK', 1)");
        jdbcTemplate.update("INSERT INTO agg_line (id, tenant_id, order_no, line_no, qty, amount) "
                + "VALUES (901, 1, 'O1', 'L1', 3, 10.50)");
        jdbcTemplate.update("INSERT INTO overlay_src (tenant_id, order_no, remark, extra_col) "
                + "VALUES (1, 'O1', 'OVERLAY_REMARK', 'extra1')");
        jdbcTemplate.update("INSERT INTO agg_line_ext (tenant_id, order_no, line_no, ext_note) "
                + "VALUES (1, 'O1', 'L1', 'note1')");
    }

    private void createTables() throws SQLException {
        try (java.sql.Connection conn = jdbcTemplate.getDataSource().getConnection();
             java.sql.Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            stmt.execute("CREATE TABLE agg_header ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "remark VARCHAR(64),"
                    + "version BIGINT NOT NULL DEFAULT 0)");
            stmt.execute("CREATE TABLE agg_line ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "amount DECIMAL(10,4))");
            stmt.execute("CREATE TABLE overlay_src ("
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "remark VARCHAR(64),"
                    + "extra_col VARCHAR(64),"
                    + "PRIMARY KEY(tenant_id, order_no))");
            stmt.execute("CREATE TABLE agg_line_ext ("
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "ext_note VARCHAR(64),"
                    + "PRIMARY KEY(tenant_id, order_no, line_no))");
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
            stmt.execute("CREATE TABLE line_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "amount DECIMAL(10,4),"
                    + "ext_note VARCHAR(64))");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_line ON line_query(tenant_id, order_no, line_no)");
        }
    }
}
