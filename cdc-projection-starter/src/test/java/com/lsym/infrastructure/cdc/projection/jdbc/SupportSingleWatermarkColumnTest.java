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

import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 单水位列（仅 {@code applied_owner_version}）配置下的 SUPPORT 补列传播测试。
 *
 * <p><b>复现的 bug</b>：投影水位只配了 {@code owner_version} 一列时，SUPPORT 补列（不携带
 * BASE 根 owner_version）的候选水位为 {@code [null]}——单元素且唯一元素为 null。原
 * {@code compareWatermark} 循环体因 {@code c == null} 一次不进，直接 {@code return 0}，
 * 命中 {@code cmp == 0 -> idempotent()}，导致补列 UPDATE 永不执行、业务列变更被静默吞掉。</p>
 *
 * <p><b>判别法</b>：断言补列列的真实业务值落到读表（而非只看 {@code isApplied()}——
 * {@code idempotent()} 同样 {@code isApplied()==true}，看不出 bug）。BASE 全量建行后触发
 * 一次 SUPPORT 补列，预期读表补列列被更新；未修复时该列仍是全量初值。</p>
 */
class SupportSingleWatermarkColumnTest {

    private static final String PROJECTION = "support-single-wm";
    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";
    private static final String LINE_FK = "order_no";
    private static final String LINE_UK = "line_no";

    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:support-single-wm;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);

        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                // 关键：水位只配 owner_version 一列（SUPPORT 不携带 → 候选 [null]）
                .watermark("applied_owner_version", null, null)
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
        // 注入 versionColumn="version"，使 BASE 根行携带 owner_version
        TargetNode newRoot = new TargetNode(root.schema(), root.table(), root.primaryKey(),
                root.uniqueKeyColumns(), root.foreignKeyColumn(), root.tenantColumn(), "version",
                root.sourceBindings(), root.columnRules(), root.excludedTargetColumns(), root.children(),
                MergePolicy.PRIMARY_WINS, root.incrementalPolicy());
        ProjectionGraph graphWithVersion = new ProjectionGraph(graph.projectionCode(), graph.driver(),
                graph.watermark(), graph.schemaPolicy(), newRoot, graph.runtimePolicy());

        JdbcProjectionPlan plan = introspection.introspectAndValidate(graphWithVersion);
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
        fallbackLoader = new AggregateJdbcSnapshotLoader(plan, jdbcTemplate, transactionTemplate, null, null);
        CdcEventHolder.clear();
    }

    @Test
    @DisplayName("单水位列下 SUPPORT 根补列：补列 UPDATE 实际执行，业务列被更新（非幂等静默丢弃）")
    void rootSupportPatchAppliedUnderSingleWatermarkColumn() {
        fullLoad(1L);
        // 全量建行：applied_owner_version=3（源库 agg_header.version=3），补列列初值 extra1
        assertThat(appliedOwnerVersion()).isEqualTo(3L);
        assertThat(headerExtraCol()).isEqualTo("extra1");

        // 源库 overlay_src 变更
        jdbcTemplate.update("UPDATE overlay_src SET extra_col='extra9' "
                + "WHERE tenant_id=1 AND order_no='O1'");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE",
                supportImage("OVERLAY_REMARK", "extra9"));

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied())
                .as("SUPPORT 补列必须应用（不得被误判幂等丢弃）: %s / %s",
                        result.getOutcome(), result.getErrorCode())
                .isTrue();

        // 关键断言：补列列真实落到读表，而非停留在全量初值（bug 下会是 extra1）
        assertThat(headerExtraCol())
                .as("单水位列下 SUPPORT 补列不得被 silently 丢弃")
                .isEqualTo("extra9");
        // owner_version 归 BASE 独占：SUPPORT 不写该列，保持全量值
        assertThat(appliedOwnerVersion()).isEqualTo(3L);
    }

    @Test
    @DisplayName("单水位列下 BASE 事件：候选非空，CAS 正常推进 owner_version")
    void baseEventStillAdvancesOwnerVersionUnderSingleWatermarkColumn() {
        fullLoad(1L);
        assertThat(appliedOwnerVersion()).isEqualTo(3L);

        // BASE 头表事件把版本推进到 5
        jdbcTemplate.update("UPDATE agg_header SET status=2, version=5 "
                + "WHERE tenant_id=1 AND order_no='O1'");
        Map<String, Object> baseImage = new LinkedHashMap<>();
        baseImage.put(TENANT_COL, 1);
        baseImage.put(HEADER_UK, "O1");
        baseImage.put("status", 2);
        baseImage.put("version", 5);
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_header", "UPDATE", baseImage);

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        // BASE 候选非空 [5]，CAS 正常推进 owner_version
        assertThat(appliedOwnerVersion()).isEqualTo(5L);
        assertThat(headerStatus()).isEqualTo(2);
    }

    @Test
    @DisplayName("单水位列下 SUPPORT 子补列：子行补列应用，头表 owner_version 保持")
    void childSupportPatchAppliedUnderSingleWatermarkColumn() {
        fullLoad(1L);
        assertThat(appliedOwnerVersion()).isEqualTo(3L);

        jdbcTemplate.update("UPDATE agg_line_ext SET ext_note='note2' "
                + "WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'");
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put(TENANT_COL, 1);
        afterImage.put(LINE_FK, "O1");
        afterImage.put(LINE_UK, "L1");
        afterImage.put("ext_note", "note2");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line_ext", "UPDATE", afterImage);

        ProjectionWriteResult result = driveIncremental(8L);
        assertThat(result.isApplied())
                .as("子 SUPPORT 补列必须应用: %s / %s", result.getOutcome(), result.getErrorCode())
                .isTrue();

        assertThat(lineExtNote()).isEqualTo("note2");
        assertThat(lineQty()).isEqualTo(3);
        // 头表 owner_version 保持（单水位列 + SUPPORT 不携带 → 不写）
        assertThat(appliedOwnerVersion()).isEqualTo(3L);
    }

    // ─── 工具 ───

    private ProjectionWriteResult driveIncremental(long revision) {
        SnapshotResult<SnapshotNode> loaded = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan(PROJECTION), jdbcTemplate, transactionTemplate, null, null, fallbackLoader)
                .load(1L, "O1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        return writer.write(1L, "O1", loaded.getSnapshot(), loaded.getOwnerVersion(), revision, 0);
    }

    private void fullLoad(long revision) {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult r = writer.write(1L, "O1", full.getSnapshot(),
                full.getOwnerVersion(), revision, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();
    }

    private Map<String, Object> supportImage(String remark, String extraCol) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(TENANT_COL, 1);
        row.put(HEADER_UK, "O1");
        row.put("remark", remark);
        row.put("extra_col", extraCol);
        return row;
    }

    private String headerExtraCol() {
        return jdbcTemplate.queryForObject(
                "SELECT extra_col FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class);
    }

    private int headerStatus() {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
    }

    private long appliedOwnerVersion() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_owner_version FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).longValue();
    }

    private String lineExtNote() {
        return jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                String.class);
    }

    private int lineQty() {
        return jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                Integer.class);
    }

    private void seedSource() {
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, remark, version) "
                + "VALUES (888, 1, 'O1', 1, 'BASE_REMARK', 3)");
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
                    + "applied_owner_version BIGINT)");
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
