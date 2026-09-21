package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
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
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 无租户列源绑定的回读测试：验证 {@code hasTenantColumn=false} 的源表在源库回读时
 * 不再拼接触发 {@code bad SQL grammar} 的租户谓词。
 *
 * <p><b>背景</b>：{@code hasTenantColumn} 此前只作用于路由期租户解析
 * （{@code CdcRouteEngine#resolveTenantId} 落到默认租户 0L），源库回读 SQL 仍无条件
 * 按 {@code TargetNode.tenantColumn()} 拼 {@code tenant_id = ?}，共享表/配置表这类
 * 无租户列的源表一回读就报错（如 {@code SELECT * FROM oms_fulfillment.oms_fulfillment_store_ext
 * WHERE tenant_id = ? AND fulfillment_no = ?}）。</p>
 *
 * <p><b>覆盖范围</b>：源库回读的 8 处拼接全部收敛到 {@link SourceRowQuery}，
 * 本测试覆盖其中 5 条主路径——全量主查询、全量扩展表、增量头行、增量父行、增量扩展表。</p>
 *
 * <p><b>前提</b>：无租户列的源表其业务键（此处为 order_no）必须全局唯一，
 * 否则省略租户谓词后会命中多行。</p>
 */
class TenantlessSourceQueryTest {

    private static final String PROJECTION = "tenantless-source-query";
    private static final String PROJECTION_CHILD_BASE = "tenantless-child-base";
    private static final String TENANT_COL = "tenant_id";
    private static final String ORDER_NO = "order_no";
    private static final String LINE_NO = "line_no";

    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:tenantless-source-query;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);
        CdcEventHolder.clear();
    }

    @Test
    @DisplayName("全量加载：根/子 SUPPORT 均无租户列时回读成功，补列正常合并")
    void fullLoadWithTenantlessSupportSources() {
        compileSupportProjection();

        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);

        ProjectionWriteResult r = writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();

        // 根 SUPPORT（shared_region，无租户列）补列
        assertThat(jdbcTemplate.queryForObject(
                "SELECT region FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class))
                .isEqualTo("华东");
        // 子 SUPPORT（line_ext，无租户列）补列
        assertThat(jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                String.class)).isEqualTo("note1");
        // BASE 子列不受影响
        assertThat(jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                Integer.class)).isEqualTo(3);
    }

    @Test
    @DisplayName("增量子 SUPPORT 变更：无租户列扩展表变更时回读父行与合并补列均成功")
    void childSupportIncrementalWithTenantlessSource() {
        compileSupportProjection();
        fullLoad(PROJECTION);

        // 源库 line_ext（无租户列）变更
        jdbcTemplate.update("UPDATE line_ext SET ext_note='note2' WHERE order_no='O1' AND line_no='L1'");
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put(ORDER_NO, "O1");
        afterImage.put(LINE_NO, "L1");
        afterImage.put("ext_note", "note2");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "line_ext", "UPDATE", afterImage);

        SnapshotResult<SnapshotNode> loaded = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan(PROJECTION), jdbcTemplate, transactionTemplate, null, null, fallbackLoader)
                .load(1L, "O1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);

        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(), loaded.getOwnerVersion(), 2L, 0);
        assertThat(result.isApplied()).isTrue();

        assertThat(jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                String.class)).isEqualTo("note2");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                Integer.class)).isEqualTo(3);
    }

    @Test
    @DisplayName("子 BASE 无租户列：回读 SQL 只带业务键，不拼 tenant_id")
    void childBaseWithoutTenantColumn() {
        compileChildBaseProjection();

        // 修复前此处抛 bad SQL grammar：SELECT * FROM store_ext WHERE tenant_id = ? AND order_no = ?
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);

        ProjectionWriteResult r = writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();

        assertThat(jdbcTemplate.queryForObject(
                "SELECT store_name FROM ext_query WHERE tenant_id=1 AND order_no='O1'", String.class))
                .isEqualTo("旗舰店");
        // 读表仍按 TargetNode.tenantColumn() 写入租户列
        assertThat(jdbcTemplate.queryForObject(
                "SELECT tenant_id FROM ext_query WHERE order_no='O1'", Long.class)).isEqualTo(1L);
    }

    @Test
    @DisplayName("SourceRowQuery：无租户列绑定省略租户谓词，有租户列绑定保持原样")
    void sourceRowQuerySqlShape() {
        SourceBinding withTenant = new SourceBinding("b1", null, "agg_line", SourceRole.BASE,
                ORDER_NO, null, TENANT_COL, 0, List.of());
        SourceBinding tenantless = new SourceBinding("b2", null, "store_ext", SourceRole.BASE,
                ORDER_NO, null, null, 0, List.of());

        Map<String, Object> keys = new LinkedHashMap<>();
        keys.put(ORDER_NO, "O1");

        assertThat(SourceRowQuery.withTenantPredicate(withTenant, TENANT_COL)).isTrue();
        assertThat(SourceRowQuery.buildSql(withTenant, TENANT_COL, keys))
                .isEqualTo("SELECT * FROM agg_line WHERE tenant_id = ? AND order_no = ?");

        assertThat(SourceRowQuery.withTenantPredicate(tenantless, TENANT_COL)).isFalse();
        assertThat(SourceRowQuery.buildSql(tenantless, TENANT_COL, keys))
                .isEqualTo("SELECT * FROM store_ext WHERE order_no = ?");

        // 参数与占位符严格对齐
        assertThat(SourceRowQuery.buildArgs(withTenant, TENANT_COL, 1L, keys))
                .containsExactly(1L, "O1");
        assertThat(SourceRowQuery.buildArgs(tenantless, TENANT_COL, 1L, keys))
                .containsExactly("O1");
    }

    // ─── 投影装配 ───

    private void compileSupportProjection() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "agg_header", source -> source.key(ORDER_NO).tenantColumn(TENANT_COL))
                        .support(null, "shared_region",
                                source -> source.key(ORDER_NO).noTenantColumn())
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns(LINE_NO)
                                .foreignKeyColumn(ORDER_NO)
                                .base(null, "agg_line", source -> source.key(ORDER_NO).tenantColumn(TENANT_COL))
                                .support(null, "line_ext",
                                        source -> source.key(ORDER_NO).noTenantColumn())))
                .build();
        compile(projection);
    }

    private void compileChildBaseProjection() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION_CHILD_BASE)
                .target(null, "header_query_b", header -> header
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "agg_header", source -> source.key(ORDER_NO).tenantColumn(TENANT_COL))
                        .childTarget(null, "ext_query", line -> line
                                .uniqueKeyColumns(ORDER_NO)
                                .foreignKeyColumn(ORDER_NO)
                                .base(null, "store_ext",
                                        source -> source.key(ORDER_NO).noTenantColumn())))
                .build();
        compile(projection);
    }

    private void compile(ProjectionDefinition projection) {
        ProjectionGraph graph = projection.toGraph();
        JdbcProjectionPlan plan = introspection.introspectAndValidate(graph);
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
        fallbackLoader = new AggregateJdbcSnapshotLoader(plan, jdbcTemplate, transactionTemplate, null, null);
    }

    private void fullLoad(String projectionCode) {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult r = writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();
    }

    // ─── 数据准备 ───

    private void seedSource() {
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, remark, version) "
                + "VALUES (888, 1, 'O1', 1, 'BASE_REMARK', 1)");
        jdbcTemplate.update("INSERT INTO agg_line (id, tenant_id, order_no, line_no, qty, amount) "
                + "VALUES (901, 1, 'O1', 'L1', 3, 10.50)");
        // 无租户列的共享/扩展源表，按业务键 order_no 定位
        jdbcTemplate.update("INSERT INTO shared_region (order_no, region) VALUES ('O1', '华东')");
        jdbcTemplate.update("INSERT INTO line_ext (order_no, line_no, ext_note) VALUES ('O1', 'L1', 'note1')");
        jdbcTemplate.update("INSERT INTO store_ext (order_no, store_name) VALUES ('O1', '旗舰店')");
    }

    private void createTables() throws SQLException {
        try (java.sql.Connection conn = jdbcTemplate.getDataSource().getConnection();
             java.sql.Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");

            // ─── 源表 ───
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
            // 无租户列：共享区域表
            stmt.execute("CREATE TABLE shared_region ("
                    + "order_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "region VARCHAR(64))");
            // 无租户列：子行扩展表
            stmt.execute("CREATE TABLE line_ext ("
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "ext_note VARCHAR(64),"
                    + "PRIMARY KEY(order_no, line_no))");
            // 无租户列：门店扩展表
            stmt.execute("CREATE TABLE store_ext ("
                    + "order_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "store_name VARCHAR(64))");

            // ─── 读表 ───
            stmt.execute("CREATE TABLE header_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "remark VARCHAR(64),"
                    + "region VARCHAR(64),"
                    + "applied_owner_version BIGINT,"
                    + "applied_revision BIGINT,"
                    + "applied_writer_epoch INT,"
                    + "UNIQUE(tenant_id, order_no))");
            stmt.execute("CREATE TABLE line_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "ext_note VARCHAR(64),"
                    + "UNIQUE(tenant_id, order_no, line_no))");
            stmt.execute("CREATE TABLE header_query_b ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "remark VARCHAR(64),"
                    + "applied_owner_version BIGINT,"
                    + "applied_revision BIGINT,"
                    + "applied_writer_epoch INT,"
                    + "UNIQUE(tenant_id, order_no))");
            stmt.execute("CREATE TABLE ext_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "store_name VARCHAR(64),"
                    + "UNIQUE(tenant_id, order_no))");
        }
    }
}
