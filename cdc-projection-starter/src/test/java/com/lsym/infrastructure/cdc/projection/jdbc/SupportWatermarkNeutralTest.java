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
 * SUPPORT 变更水位中性化测试（水位强校验启用场景）。
 *
 * <p>设计基准：读表根行只有一套水位三元组 {@code (applied_owner_version,
 * applied_revision, applied_writer_epoch)}；{@code owner_version} 维度归
 * BASE 根行独占，SUPPORT/子扩展表变更不产出 BASE 根版本。因此：</p>
 * <ul>
 *   <li>SUPPORT 合并的候选 {@code ownerVersion} 恒为 {@code null}，CAS 跳过该维度，
 *       读表 {@code applied_owner_version} 绝不被置空或覆盖；</li>
 *   <li>只推进 {@code revision}/{@code writer_epoch}（CDC 消费顺序）；</li>
 *   <li>即便读表水位已被 BASE 事件推进到「源库 BASE 版本落后」的 skew 场景，
 *       SUPPORT 补列仍必须应用（旧实现拿源库 BASE 版本当候选 → 误判
 *       {@code STALE_REJECTED} → 补列静默丢失）。</li>
 * </ul>
 *
 * <p>覆盖根路径（{@code MERGE_SUPPORT_ROOT}）与子行路径（{@code MERGE_SUPPORT_CHILD}），
 * 与 {@link SupportPartialMergeTest}（水位禁用）互补。</p>
 */
class SupportWatermarkNeutralTest {

    private static final String PROJECTION = "support-wm-neutral";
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
                "jdbc:h2:mem:support-wm-neutral;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);

        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                // 水位启用：本测试的全部断言围绕水位行为
                .watermark()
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
        // 显式注入 versionColumn="version"（DSL 目标构建器不直接暴露），
        // 使 BASE 根行携带 owner_version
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
    @DisplayName("根 SUPPORT 合并：读表 owner_version 高于源库版本（旧实现误拒）→ 补列仍应用，owner_version 保持")
    void rootSupportMergeKeepsOwnerVersionUnderSkew() {
        fullLoad(1L);
        // 全量建行：applied_owner_version=3（源库 agg_header.version=3）
        assertThat(appliedOwnerVersion()).isEqualTo(3L);

        // 模拟 BASE 头表事件已把读表水位推到 owner_version=5、revision=4
        //（源库 BASE 此刻仍是 version=3 —— 典型加载滞后/回放 skew，
        //  旧实现拿源库版本 3 当候选 → CAS 判旧 → STALE_REJECTED 丢列）
        jdbcTemplate.update("UPDATE header_query SET applied_owner_version=5, applied_revision=4 "
                + "WHERE tenant_id=1 AND order_no='O1'");

        // 源库 overlay_src 变更
        jdbcTemplate.update("UPDATE overlay_src SET remark='OV2', extra_col='extra2' "
                + "WHERE tenant_id=1 AND order_no='O1'");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE",
                supportImage("OV2", "extra2"));

        ProjectionWriteResult result = driveIncremental(5L);
        assertThat(result.isApplied())
                .as("SUPPORT 合并必须应用（不得 STALE_REJECTED）: %s / %s", result.getOutcome(), result.getErrorCode())
                .isTrue();

        // 补列已写入、重叠列仍归 BASE
        assertThat(headerExtraCol()).isEqualTo("extra2");
        assertThat(headerRemark()).isEqualTo("BASE_REMARK");
        // owner_version 归 BASE：不被置空、不被 SUPPORT 覆盖
        assertThat(appliedOwnerVersion()).isEqualTo(5L);
        // revision 推进、其余业务列不受影响
        assertThat(appliedRevision()).isEqualTo(5L);
        assertThat(headerStatus()).isEqualTo(1);
    }

    @Test
    @DisplayName("根 SUPPORT 合并：常规顺序下 applied_owner_version 绝不被置空，只推进 revision")
    void rootSupportMergeDoesNotNullOwnerVersion() {
        fullLoad(1L);
        assertThat(appliedOwnerVersion()).isEqualTo(3L);

        jdbcTemplate.update("UPDATE overlay_src SET extra_col='extra9' "
                + "WHERE tenant_id=1 AND order_no='O1'");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "overlay_src", "UPDATE",
                supportImage("OVERLAY_REMARK", "extra9"));

        ProjectionWriteResult result = driveIncremental(2L);
        assertThat(result.isApplied()).isTrue();

        assertThat(headerExtraCol()).isEqualTo("extra9");
        assertThat(appliedOwnerVersion()).isEqualTo(3L); // 不变、非 NULL
        assertThat(appliedRevision()).isEqualTo(2L);
        assertThat(appliedWriterEpoch()).isEqualTo(0);
    }

    @Test
    @DisplayName("子行 SUPPORT 合并：同样中性 —— 补列应用，头表 owner_version 保持")
    void childSupportMergeKeepsOwnerVersionUnderSkew() {
        fullLoad(1L);
        assertThat(appliedOwnerVersion()).isEqualTo(3L);

        // 头表水位被 BASE 事件推到 owner_version=9、revision=7（源库 version 仍 3）
        jdbcTemplate.update("UPDATE header_query SET applied_owner_version=9, applied_revision=7 "
                + "WHERE tenant_id=1 AND order_no='O1'");

        // 源库 agg_line_ext（子 SUPPORT）变更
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
                .as("子 SUPPORT 合并必须应用: %s / %s", result.getOutcome(), result.getErrorCode())
                .isTrue();

        // 子行补列已合并、BASE 子列不动
        assertThat(lineExtNote()).isEqualTo("note2");
        assertThat(lineQty()).isEqualTo(3);
        // 头表水位：owner_version 归 BASE 保持，revision 推进
        assertThat(appliedOwnerVersion()).isEqualTo(9L);
        assertThat(appliedRevision()).isEqualTo(8L);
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

    private long appliedOwnerVersion() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_owner_version FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).longValue();
    }

    private long appliedRevision() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_revision FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).longValue();
    }

    private int appliedWriterEpoch() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_writer_epoch FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).intValue();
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
