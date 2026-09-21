package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 水位强校验关闭（默认）模式下的写入集成测试（H2 MySQL 模式）。
 *
 * <p>回归目标：投影未声明 {@code watermark(...)} 时，目标读表即使
 * <b>没有 {@code applied_*} 三个水位列</b>，全量头表写入、重复覆盖写入
 * 与纯子表 delta 增量也都正常完成——写路径不再引用水位列，
 * 不再做水位锁读与 CAS 比较（无幂等短路/旧写拒绝）。</p>
 *
 * @author lsym
 */
class WatermarkDisabledWriteTest {

    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";
    private static final String LINE_FK = "order_no";
    private static final String LINE_UK = "line_no";

    private JdbcTemplate jdbcTemplate;
    private AggregateJdbcQueryWriter writer;
    private ProjectionGraph projectionGraph;
    private TargetNode lineTarget;

    @BeforeEach
    void setUp() throws SQLException {
        jdbcTemplate = new JdbcTemplate(new DriverManagerDataSource(
                "jdbc:h2:mem:watermark-disabled-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", ""));
        TransactionTemplate transactionTemplate = new TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(
                        jdbcTemplate.getDataSource()));

        // 关键前提：header_query 刻意不含 applied_owner_version / applied_revision /
        // applied_writer_epoch 三个水位列——水位未禁用改造前，写入 SQL 直接失败
        createTables();

        // 默认不调用 watermark(...)：禁用水位强校验
        ProjectionDefinition projection = ProjectionDefinition.builder("watermark-disabled-test")
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(HEADER_UK)
                        .base(null, "agg_header", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL))
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns(LINE_UK)
                                .foreignKeyColumn(LINE_FK)
                                .base(null, "agg_line", source -> source.key(LINE_FK).tenantColumn(TENANT_COL))))
                .build();
        projectionGraph = projection.toGraph();
        assertNull(projectionGraph.watermark(), "未声明 watermark 时应禁用水位强校验");
        lineTarget = projectionGraph.rootTarget().children().get(0);

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        JdbcProjectionPlan plan = new DdlIntrospectionService(reader)
                .introspectAndValidate(projectionGraph);
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
    }

    @Test
    @DisplayName("目标表无水位列：全量头表写入成功，INSERT 不含水位三元组")
    void fullWriteSucceedsWithoutWatermarkColumns() {
        SnapshotNode snapshot = headerSnapshot(1, "PAID");
        ProjectionWriteResult result = writer.write(1L, "O1", snapshot, 1L, 1L, 0);

        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        assertEquals("PAID", queryStatus());
    }

    @Test
    @DisplayName("目标表无水位列：同 revision 重复写入不短路，正常覆盖")
    void repeatedWriteStillAppliesWithoutCas() {
        writer.write(1L, "O1", headerSnapshot(1, "PAID"), 1L, 1L, 0);

        // 水位禁用后无幂等判定：同 revision 二次写入仍 applied 并覆盖业务列
        ProjectionWriteResult second = writer.write(1L, "O1", headerSnapshot(1, "SHIPPED"), 1L, 1L, 0);
        assertTrue(second.isApplied(),
                () -> "second write failed: " + second.getOutcome() + " / " + second.getErrorCode());
        assertEquals("SHIPPED", queryStatus(), "禁用水位后重复写入应正常覆盖业务列");
    }

    @Test
    @DisplayName("目标表无水位列：纯子表 delta 增量跳过水位推进，正常 upsert")
    void childDeltaAppliesWithoutAdvanceWatermark() {
        writer.write(1L, "O1", headerSnapshot(1, "PAID"), 1L, 1L, 0);

        // 纯子表增量（root data 为空）：走 writeIncremental，
        // 未启用水位时必须跳过 advanceWatermark（否则 SQL 引用不存在的水位列直接失败）
        Map<String, Object> deltaData = new LinkedHashMap<>();
        deltaData.put("id", 901L);
        deltaData.put(TENANT_COL, 1);
        deltaData.put(LINE_FK, "O1");
        deltaData.put(LINE_UK, "L1");
        deltaData.put("qty", 9);
        deltaData.put(SnapshotNode.DELTA_MARKER, Boolean.TRUE);
        SnapshotNode delta = new SnapshotNode(deltaData, Map.of());
        SnapshotNode incremental = new SnapshotNode(Map.of(), Map.of(lineTarget, List.of(delta)));

        ProjectionWriteResult result = writer.write(1L, "O1", incremental, 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "incremental write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        Integer qty = jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'",
                Integer.class);
        assertEquals(9, qty, "子表 delta 应正常 upsert");
    }

    // ─── 工具 ───

    private SnapshotNode headerSnapshot(int status, String sourceSystem) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(TENANT_COL, 1);
        data.put(HEADER_UK, "O1");
        data.put("status", status);
        data.put("source_system", sourceSystem);
        return new SnapshotNode(data, Map.of());
    }

    private String queryStatus() {
        return jdbcTemplate.queryForObject(
                "SELECT source_system FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                String.class);
    }

    private void createTables() throws SQLException {
        try (Connection conn = jdbcTemplate.getDataSource().getConnection();
             Statement stmt = conn.createStatement()) {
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
                    + "amount DECIMAL(10,4),"
                    + "shelf_life VARCHAR(32),"
                    + "shelf_expire_date DATE)");
            // 无 applied_* 水位列的目标读表
            stmt.execute("CREATE TABLE header_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "source_system VARCHAR(32))");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_header ON header_query(tenant_id, order_no)");
            stmt.execute("CREATE TABLE line_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "amount DECIMAL(10,4),"
                    + "shelf_life VARCHAR(32),"
                    + "shelf_expire_date DATE)");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_line ON line_query(tenant_id, order_no, line_no)");
        }
    }
}
