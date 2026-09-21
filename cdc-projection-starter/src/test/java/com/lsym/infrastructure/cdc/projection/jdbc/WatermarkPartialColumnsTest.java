package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteOutcome;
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
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 部分水位列配置下的强校验集成测试（H2 MySQL 模式）。
 *
 * <p>回归目标：{@code watermark(...)} 支持按列部分配置——配置了哪些列就只用哪些列
 * 做强校验（锁读/CAS 比较/写入），未配置的列完全不参与。本测试目标读表
 * <b>只有 {@code applied_revision} 一个水位列</b>，投影声明
 * {@code watermark(null, "applied_revision", null)}：写入成功、同 revision 幂等短路、
 * 更旧 revision 拒绝、更新 revision 应用且 {@code applied_revision} 被推进。</p>
 *
 * @author lsym
 */
class WatermarkPartialColumnsTest {

    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";

    private JdbcTemplate jdbcTemplate;
    private AggregateJdbcQueryWriter writer;

    @BeforeEach
    void setUp() throws SQLException {
        jdbcTemplate = new JdbcTemplate(new DriverManagerDataSource(
                "jdbc:h2:mem:watermark-partial-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", ""));
        TransactionTemplate transactionTemplate = new TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(
                        jdbcTemplate.getDataSource()));

        createTables();

        // 关键前提：header_query 只有 applied_revision 一个水位列。
        // 只校验 revision：ownerVersion / writerEpoch 传 null 表示不校验、不锁读、不写入
        ProjectionDefinition projection = ProjectionDefinition.builder("watermark-partial-test")
                .watermark(null, "applied_revision", null)
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(HEADER_UK)
                        .base(null, "agg_header", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL)))
                .build();
        ProjectionGraph graph = projection.toGraph();
        assertEquals("applied_revision", graph.watermark().revisionColumn());
        assertTrue(graph.watermark().ownerVersionColumn() == null
                        && graph.watermark().writerEpochColumn() == null,
                "部分配置下未声明列应为 null");

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        JdbcProjectionPlan plan = new DdlIntrospectionService(reader)
                .introspectAndValidate(graph);
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
    }

    @Test
    @DisplayName("只配 revision：写入成功并推进 applied_revision，未配置列不参与写入")
    void fullWriteAppliesAndAdvancesRevisionOnly() {
        ProjectionWriteResult result = writer.write(1L, "O1", headerSnapshot("PAID"), 1L, 5L, 0);

        assertEquals(ProjectionWriteOutcome.APPLIED, result.getOutcome(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        assertEquals("PAID", queryStatus());
        assertEquals(5L, queryRevision().longValue(), "配置的 revision 列应被推进");
    }

    @Test
    @DisplayName("只配 revision：同 revision 重复写入幂等短路，业务列不被覆盖")
    void sameRevisionReplayIsIdempotent() {
        writer.write(1L, "O1", headerSnapshot("PAID"), 1L, 5L, 0);

        ProjectionWriteResult second = writer.write(1L, "O1", headerSnapshot("SHIPPED"), 1L, 5L, 0);
        assertEquals(ProjectionWriteOutcome.IDEMPOTENT, second.getOutcome(),
                "同 revision 重复写入应幂等短路");
        assertEquals("PAID", queryStatus(), "幂等短路不应覆盖业务列");
    }

    @Test
    @DisplayName("只配 revision：更旧 revision 被拒绝，业务列保持不变")
    void olderRevisionIsRejected() {
        writer.write(1L, "O1", headerSnapshot("PAID"), 1L, 5L, 0);

        ProjectionWriteResult stale = writer.write(1L, "O1", headerSnapshot("SHIPPED"), 1L, 4L, 0);
        assertEquals(ProjectionWriteOutcome.STALE_REJECTED, stale.getOutcome(),
                "更旧 revision 应被拒绝");
        assertEquals("PAID", queryStatus(), "旧写拒绝后业务列保持不变");
        assertEquals(5L, queryRevision().longValue(), "旧写拒绝后 revision 不回退");
    }

    @Test
    @DisplayName("只配 revision：更新 revision 正常应用并推进")
    void newerRevisionApplies() {
        writer.write(1L, "O1", headerSnapshot("PAID"), 1L, 5L, 0);

        ProjectionWriteResult newer = writer.write(1L, "O1", headerSnapshot("SHIPPED"), 1L, 6L, 0);
        assertEquals(ProjectionWriteOutcome.APPLIED, newer.getOutcome());
        assertEquals("SHIPPED", queryStatus(), "更新 revision 应覆盖业务列");
        assertEquals(6L, queryRevision().longValue(), "revision 应推进到最新值");
    }

    // ─── 工具 ───

    private SnapshotNode headerSnapshot(String sourceSystem) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(TENANT_COL, 1);
        data.put(HEADER_UK, "O1");
        data.put("status", 1);
        data.put("source_system", sourceSystem);
        return new SnapshotNode(data, Map.of());
    }

    private String queryStatus() {
        return jdbcTemplate.queryForObject(
                "SELECT source_system FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                String.class);
    }

    private Long queryRevision() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_revision FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Long.class);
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
            // 目标读表只有 applied_revision 一个水位列
            stmt.execute("CREATE TABLE header_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "source_system VARCHAR(32),"
                    + "applied_revision BIGINT)");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_header ON header_query(tenant_id, order_no)");
        }
    }
}
