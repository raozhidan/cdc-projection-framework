package pi.bullet.cdc.projection.jdbc;

import pi.bullet.cdc.projection.mapping.dsl.ProjectionDefinition;
import pi.bullet.cdc.projection.mapping.ir.ProjectionGraph;
import pi.bullet.cdc.projection.mapping.ir.TargetNode;
import pi.bullet.cdc.projection.model.ProjectionWriteOutcome;
import pi.bullet.cdc.projection.model.ProjectionWriteResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link AggregateJdbcQueryWriter} 删除/清理语义回归测试（H2 MySQL 模式）。
 *
 * <p>覆盖 Review 报告 D1/D2/D4 三个正确性缺陷：</p>
 * <ul>
 *   <li>D1：根 BASE DELETE 必须删除读表头行，并连带清理子行/孙行；重放幂等</li>
 *   <li>D2：SUPPORT 补列数据未携带 UK 时不得追加 {@code uk=NULL} 恒假谓词</li>
 *   <li>D4：全量快照显式 0 行必须按外键清理残留子行；未携带子表 key 时不动子行</li>
 * </ul>
 *
 * @author bullet
 */
class AggregateJdbcDeleteCleanupTest {

    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";
    private static final String LINE_FK = "order_no";
    private static final String LINE_UK = "line_no";
    private static final String DETAIL_FK = "line_no";
    private static final String DETAIL_UK = "detail_no";

    private DataSource dataSource;
    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private AggregateJdbcQueryWriter writer;
    private ProjectionGraph projectionGraph;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:delete-cleanup-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(dataSource));

        createTables();

        ProjectionDefinition projection = ProjectionDefinition.builder("delete-cleanup-test")
                .watermark()
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(HEADER_UK)
                        .base(null, "agg_header", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL))
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns(LINE_UK)
                                .foreignKeyColumn(LINE_FK)
                                .base(null, "agg_line", source -> source.key(LINE_FK).tenantColumn(TENANT_COL))
                                .childTarget(null, "detail_query", detail -> detail
                                        .uniqueKeyColumns(DETAIL_UK)
                                        .foreignKeyColumn(DETAIL_FK)
                                        .base(null, "agg_detail", source -> source.key(DETAIL_FK).tenantColumn(TENANT_COL)))))
                .build();
        projectionGraph = projection.toGraph();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        DdlIntrospectionService introspection = new DdlIntrospectionService(reader);
        JdbcProjectionPlan plan = introspection.introspectAndValidate(projectionGraph);
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
    }

    // ─── D1：根删除 ───

    @Test
    @DisplayName("D1：根删除删除头行并连带清理子行/孙行，重放幂等")
    void rootDeleteRemovesHeaderAndAllDescendants() {
        writeFullTree();
        assertEquals(1, countHeader());
        assertEquals(2, countLines());
        assertEquals(3, countDetails());

        ProjectionWriteResult result = writer.write(1L, "O1", rootDeleteSnapshot(), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "root delete failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(0, countHeader(), "头行必须删除");
        assertEquals(0, countLines(), "子行必须按外键连带删除");
        assertEquals(0, countDetails(), "孙行必须级联删除");

        ProjectionWriteResult replay = writer.write(1L, "O1", rootDeleteSnapshot(), 1L, 3L, 0);
        assertEquals(ProjectionWriteOutcome.IDEMPOTENT, replay.getOutcome(),
                "头行已不存在时根删除应幂等，不报错");
        assertEquals(0, countHeader());
    }

    @Test
    @DisplayName("D1：根删除不得误删其它聚合")
    void rootDeleteDoesNotTouchOtherAggregates() {
        writeFullTree();
        // 孙表外键是 line_no，测试内保持 line_no 全局唯一，避免与既有定位语义混淆
        writer.write(2L, "O2", fullSnapshotOf("O2", 1, lineOf("O2", "L9", 1, "90天")), 1L, 2L, 0);

        writer.write(1L, "O1", rootDeleteSnapshot(), 1L, 3L, 0);

        assertEquals(1, countHeader(), "O2 头行应保留");
        assertEquals(1, countLines(), "O2 子行应保留");
        assertEquals(1, jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM header_query WHERE order_no='O2'", Integer.class));
    }

    // ─── D2：SUPPORT 补列谓词 ───

    @Test
    @DisplayName("D2：SUPPORT 补列未携带 UK → 按外键定位更新，不得因 uk=NULL 静默丢更新")
    void supportPatchWithoutUniqueKeyStillUpdates() {
        writeFullTree();
        assertEquals("30天", queryShelfLife("L1"));

        // 补列数据只带外键 + 扩展列，不含 line_no（SUPPORT 补列的典型形态）
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put(TENANT_COL, 1L);
        patch.put(LINE_FK, "O1");
        patch.put("shelf_life", "90天");
        patch.put(SnapshotNode.SUPPORT_PATCH_MARKER, true);
        patch.put(SnapshotNode.DELTA_MARKER, true);
        TargetNode lineNode = lineNode();
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(lineNode, List.of(new SnapshotNode(patch, Map.of())));
        // 头表数据非空但只含定位列：走混合增量路径，子表按补列更新
        Map<String, Object> header = new LinkedHashMap<>();
        header.put(TENANT_COL, 1L);
        header.put(HEADER_UK, "O1");

        ProjectionWriteResult result = writer.write(1L, "O1", new SnapshotNode(header, children), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "support patch failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals("90天", queryShelfLife("L1"), "补列必须落库，不得因 uk=NULL 谓词恒假被静默丢弃");
    }

    @Test
    @DisplayName("D2：SUPPORT 补列携带 UK → 仍可精确定位单行")
    void supportPatchWithUniqueKeyTargetsSingleRow() {
        writeFullTree();

        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put(TENANT_COL, 1L);
        patch.put(LINE_FK, "O1");
        patch.put(LINE_UK, "L2");
        patch.put("shelf_life", "45天");
        patch.put(SnapshotNode.SUPPORT_PATCH_MARKER, true);
        patch.put(SnapshotNode.DELTA_MARKER, true);
        TargetNode lineNode = lineNode();
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(lineNode, List.of(new SnapshotNode(patch, Map.of())));
        Map<String, Object> header = new LinkedHashMap<>();
        header.put(TENANT_COL, 1L);
        header.put(HEADER_UK, "O1");

        writer.write(1L, "O1", new SnapshotNode(header, children), 1L, 2L, 0);

        assertEquals("30天", queryShelfLife("L1"), "携带 UK 时只更新目标行");
        assertEquals("45天", queryShelfLife("L2"));
    }

    // ─── D4：显式 0 行清理 ───

    @Test
    @DisplayName("D4：全量快照显式 0 行 → 按外键清理残留子行/孙行")
    void explicitEmptyChildSnapshotClearsResidualRows() {
        writeFullTree();
        assertEquals(2, countLines());
        assertEquals(3, countDetails());

        // 全量快照：头表有数据，line key 存在但列表为空（源库明细已清空）
        Map<String, Object> header = headerOf(1);
        TargetNode lineNode = lineNode();
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(lineNode, List.of());
        ProjectionWriteResult result = writer.write(1L, "O1", new SnapshotNode(header, children), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "explicit empty write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(1, countHeader(), "头行保留");
        assertEquals(0, countLines(), "显式 0 行必须清理残留子行");
        assertEquals(0, countDetails(), "残留孙行必须级联清理");
    }

    @Test
    @DisplayName("D4：头表增量快照不携带子表 key → 子行保持不动")
    void headerOnlySnapshotKeepsChildRows() {
        writeFullTree();

        // 头表增量：children 为空 Map（不含子表 key），不得触发子表清理
        Map<String, Object> header = headerOf(2);
        ProjectionWriteResult result = writer.write(1L, "O1", new SnapshotNode(header, Map.of()), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "header-only write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(2, countLines(), "未携带子表数据时不得删除子行");
        assertEquals(3, countDetails());
        assertEquals(2, headerStatus());
    }

    @Test
    @DisplayName("D4：子行显式 0 行但孙表 key 缺失 → 只清子行，不按空 key 误删孙行")
    void explicitEmptyChildCascadesToGrandchildren() {
        writeFullTree();

        Map<String, Object> header = headerOf(1);
        TargetNode lineNode = lineNode();
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(lineNode, List.of());
        writer.write(1L, "O1", new SnapshotNode(header, children), 1L, 2L, 0);

        assertEquals(0, countDetails(), "子行删除后孙行不得残留");
    }

    // ─── 构造工具 ───

    private void writeFullTree() {
        Map<String, Object> l1 = lineOf("O1", "L1", 3, "30天");
        Map<String, Object> l2 = lineOf("O1", "L2", 2, "60天");
        List<SnapshotNode> lineSnapshots = new ArrayList<>();
        lineSnapshots.add(new SnapshotNode(l1, grandChildren("L1", "D1", "D2")));
        lineSnapshots.add(new SnapshotNode(l2, grandChildren("L2", "D3")));
        TargetNode lineNode = lineNode();
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(lineNode, lineSnapshots);
        ProjectionWriteResult result = writer.write(1L, "O1",
                new SnapshotNode(headerOf(1), children), 1L, 1L, 0);
        assertTrue(result.isApplied(),
                () -> "seed write failed: " + result.getOutcome() + " / " + result.getErrorCode());
    }

    private SnapshotNode rootDeleteSnapshot() {
        Map<String, Object> marker = new LinkedHashMap<>();
        marker.put(SnapshotNode.ROOT_DELETE_MARKER, true);
        return new SnapshotNode(marker, Map.of());
    }

    private SnapshotNode fullSnapshotOf(String orderNo, int status, Map<String, Object>... lines) {
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("id", 100L);
        header.put(TENANT_COL, 1L);
        header.put(HEADER_UK, orderNo);
        header.put("status", status);
        List<SnapshotNode> lineSnapshots = new ArrayList<>();
        for (Map<String, Object> line : lines) {
            lineSnapshots.add(new SnapshotNode(line, Map.of()));
        }
        TargetNode lineNode = lineNode();
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(lineNode, lineSnapshots);
        return new SnapshotNode(header, children);
    }

    private Map<String, Object> headerOf(int status) {
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("id", 888L);
        header.put(TENANT_COL, 1L);
        header.put(HEADER_UK, "O1");
        header.put("status", status);
        return header;
    }

    private Map<String, Object> lineOf(String orderNo, String lineNo, int qty, String shelfLife) {
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("id", 900L + (lineNo.charAt(lineNo.length() - 1) - '0'));
        line.put(TENANT_COL, 1L);
        line.put(LINE_FK, orderNo);
        line.put(LINE_UK, lineNo);
        line.put("qty", qty);
        line.put("shelf_life", shelfLife);
        return line;
    }

    private Map<TargetNode, List<SnapshotNode>> grandChildren(String lineNo, String... detailNos) {
        TargetNode detailNode = detailNode();
        List<SnapshotNode> details = new ArrayList<>();
        for (String detailNo : detailNos) {
            Map<String, Object> d = new LinkedHashMap<>();
            d.put("id", 7000L + (detailNo.charAt(detailNo.length() - 1) - '0'));
            d.put(TENANT_COL, 1L);
            d.put(DETAIL_FK, lineNo);
            d.put(DETAIL_UK, detailNo);
            d.put("sku_code", "SKU-" + detailNo);
            details.add(new SnapshotNode(d, Map.of()));
        }
        Map<TargetNode, List<SnapshotNode>> map = new LinkedHashMap<>();
        map.put(detailNode, details);
        return map;
    }

    private TargetNode lineNode() {
        return projectionGraph.rootTarget().children().get(0);
    }

    private TargetNode detailNode() {
        return lineNode().children().get(0);
    }

    private String queryShelfLife(String lineNo) {
        return jdbcTemplate.queryForObject(
                "SELECT shelf_life FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                String.class, lineNo);
    }

    private int countHeader() {
        return jdbcTemplate.queryForObject("SELECT COUNT(*) FROM header_query", Integer.class);
    }

    private int countLines() {
        return jdbcTemplate.queryForObject("SELECT COUNT(*) FROM line_query", Integer.class);
    }

    private int countDetails() {
        return jdbcTemplate.queryForObject("SELECT COUNT(*) FROM detail_query", Integer.class);
    }

    private int headerStatus() {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).intValue();
    }

    // ─── DDL ───

    private void createTables() throws SQLException {
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            stmt.execute("CREATE TABLE agg_header ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "version BIGINT NOT NULL DEFAULT 0)");
            stmt.execute("CREATE TABLE agg_line ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "shelf_life VARCHAR(32))");
            stmt.execute("CREATE TABLE agg_detail ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "detail_no VARCHAR(64) NOT NULL,"
                    + "sku_code VARCHAR(64))");
            stmt.execute("CREATE TABLE header_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "applied_owner_version BIGINT,"
                    + "applied_revision BIGINT NOT NULL,"
                    + "applied_writer_epoch INT NOT NULL)");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_header ON header_query(tenant_id, order_no)");
            stmt.execute("CREATE TABLE line_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "shelf_life VARCHAR(32))");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_line ON line_query(tenant_id, order_no, line_no)");
            stmt.execute("CREATE TABLE detail_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "detail_no VARCHAR(64) NOT NULL,"
                    + "sku_code VARCHAR(64))");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_detail ON detail_query(tenant_id, line_no, detail_no)");
        }
    }
}
