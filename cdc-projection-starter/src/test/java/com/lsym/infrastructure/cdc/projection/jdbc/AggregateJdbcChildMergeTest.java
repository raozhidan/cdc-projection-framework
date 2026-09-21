package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link AggregateJdbcQueryWriter} 全量模式子表三路合并集成测试（H2 MySQL 模式）。
 *
 * <p>回归目标：全量快照中某子行缺失扩展表列（扩展表合并 miss）时，
 * 三路合并不得把目标读表中已有的扩展列值刷成 NULL；同时类型差异
 * （Integer/Long/BigDecimal）不得触发误判变更。</p>
 *
 * @author lsym
 */
class AggregateJdbcChildMergeTest {

    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";
    private static final String LINE_FK = "order_no";
    private static final String LINE_UK = "line_no";

    private DataSource dataSource;
    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private ProjectionGraph projectionGraph;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:child-merge-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(dataSource));

        createTables();

        ProjectionDefinition projection = ProjectionDefinition.builder("child-merge-test")
                // 本测试断言水位 CAS 语义（applied_revision 推进），显式启用强校验
                .watermark()
                .target(null, "header_query", header -> header
                        .uniqueKeyColumns(HEADER_UK)
                        .base(null, "agg_header", source -> source.key(HEADER_UK).tenantColumn(TENANT_COL))
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns(LINE_UK)
                                .foreignKeyColumn(LINE_FK)
                                .base(null, "agg_line", source -> source.key(LINE_FK).tenantColumn(TENANT_COL))))
                .build();
        projectionGraph = projection.toGraph();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);

        JdbcProjectionPlan plan = introspection.introspectAndValidate(projectionGraph);

        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
    }

    @Test
    @DisplayName("回归：二次全量中某行缺扩展列 → 该行不更新、已有扩展列保留")
    void partialExtensionMissPreservesExistingValues() {
        // 首次全量：两行都携带扩展列
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"), fullLine("L2", 2, "60天"));
        assertEquals("30天", queryShelfLife("L1"));
        assertEquals("60天", queryShelfLife("L2"));

        // 二次全量：L1 业务变更且带扩展列；L2 业务不变但扩展表合并 miss（快照缺 shelf_life）
        SnapshotNode snapshot = snapshotOf(
                headerData(1),
                fullLine("L1", 5, "45天"),
                lineWithoutExtension("L2", 2));
        ProjectionWriteResult result = writer.write(1L, "O1", snapshot, 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "second write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals("45天", queryShelfLife("L1"), "真实变更应正常写入");
        assertEquals(5, queryQty("L1"));

        assertEquals("60天", queryShelfLife("L2"), "扩展列旧值不得被 NULL 覆盖");
        assertEquals(2, queryQty("L2"), "未变更行业务值保持");
    }

    @Test
    @DisplayName("跨类型数值一致 + 行内多列 → 不判变更、数据保持")
    void typeMismatchNoFalseUpdate() {
        writeFullSnapshot(1L,
                fullLineWithTypes("L1", 3, "30天"),
                fullLine("L2", 2, "60天"));

        // 二次快照：qty 用 Long 表达同一数值（源库 BIGINT vs 读表 INT 的典型差异）
        Map<String, Object> l1 = fullLineWithTypes("L1", 3L, "30天");
        l1.put("amount", new java.math.BigDecimal("10.100")); // 与首次写入 scale 不同但数值同
        SnapshotNode snapshot = snapshotOf(headerData(1), l1, fullLine("L2", 2, "60天"));
        writer.write(1L, "O1", snapshot, 1L, 2L, 0);

        assertEquals("30天", queryShelfLife("L1"));
        assertEquals(3, queryQty("L1"));
    }

    @Test
    @DisplayName("全量子表行减少 → 多余行被 DELETE")
    void removedLineDeleted() {
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"), fullLine("L2", 2, "60天"));

        SnapshotNode snapshot = snapshotOf(headerData(1), fullLine("L1", 3, "30天"));
        writer.write(1L, "O1", snapshot, 1L, 2L, 0);

        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM line_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
        assertEquals(1, count, "快照中不存在的行应被删除");
    }

    @Test
    @DisplayName("新增子行只写该行拥有的列 → INSERT 成功")
    void insertRowWritesOwnedColumnsOnly() {
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"));

        SnapshotNode snapshot = snapshotOf(headerData(1),
                fullLine("L1", 3, "30天"),
                lineWithoutExtension("L9", 9));
        ProjectionWriteResult result = writer.write(1L, "O1", snapshot, 1L, 2L, 0);
        assertTrue(result.isApplied());

        assertEquals(9, queryQty("L9"));
        Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT shelf_life FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no='L9'");
        assertTrue(row.get("SHELF_LIFE") == null, "新行无扩展数据时应为 NULL 而非脏数据");
    }

    @Test
    @DisplayName("写列原则：INSERT 显式写源表主键值，UPDATE 不得改主键")
    void insertUsesSourceIdAndUpdateKeepsIt() {
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"), fullLine("L2", 2, "60天"));

        // INSERT 口径：读表主键 = 源表主键（自增主键显式写入，幂等重放同主键）
        assertEquals(888L, queryHeaderId(), "header_query.id 应取头表源主键值 888");
        assertEquals(901L, queryLineId("L1"), "line_query.id 应取行源主键值 901");
        assertEquals(902L, queryLineId("L2"), "line_query.id 应取行源主键值 902");

        // 二次全量走 UPDATE 分支：头表列变更 + 子表 L3 新增，主键均不得漂移
        SnapshotNode snapshot = snapshotOf(headerData(1),
                fullLine("L1", 3, "30天"),
                fullLine("L2", 2, "60天"),
                fullLine("L3", 4, "90天"));
        ProjectionWriteResult result = writer.write(1L, "O1", snapshot, 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(888L, queryHeaderId(), "头表 UPDATE 不得改主键");
        assertEquals(901L, queryLineId("L1"), "子表 UPDATE 不得改主键");
        assertEquals(903L, queryLineId("L3"), "子表新行 INSERT 用源主键值");
    }

    @Test
    @DisplayName("增量链路：子表事件只写行与水位，头表业务列保持读表当前值")
    void childDeltaDoesNotRewriteHeaderColumns() {
        // 源库准备头表行（status=1），并预先全量投影建读表行
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, version) "
                + "VALUES (888, 1, 'O1', 1, 1)");
        writer.write(1L, "O1", snapshotOf(headerData(1), fullLine("L1", 3, "30天")), 1L, 1L, 0);
        assertEquals(1, headerStatus());

        // 模拟源库头表随后被更新（status=5）而头表 CDC 事件尚未被处理：
        // 此时到达的子表 INSERT 事件不得把读表头表列覆盖为源库当前值
        jdbcTemplate.update("UPDATE agg_header SET status = 5 WHERE tenant_id = 1 AND order_no = 'O1'");

        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put("id", 902L);
        afterImage.put(TENANT_COL, 1);
        afterImage.put(LINE_FK, "O1");
        afterImage.put(LINE_UK, "L2");
        afterImage.put("qty", 7);
        afterImage.put("shelf_life", "45天");
        CdcEventHolder.put("child-merge-test", 1L, "O1", "agg_line", "INSERT", afterImage);

        IncrementalAggregateJdbcLoader loader = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan("child-merge-test"), jdbcTemplate, transactionTemplate,
                null, null, null);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertTrue(loaded.getOutcome() == SnapshotOutcome.READY);
        assertTrue(loaded.getSnapshot().getData().isEmpty(),
                "子表事件不构建头表写入数据（谁的列谁写）");

        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(2, countLines(), "delta 新行 L2 应写入");
        assertEquals(7, queryQty("L2"));
        assertEquals(1, headerStatus(),
                "子表事件不得重写头表业务列（源库 status=5 尚未通过头表事件同步）");
        assertEquals(2L, appliedRevision(), "水位应推进到 revision=2");
        assertEquals(888L, queryHeaderId());
    }

    @Test
    @DisplayName("增量头表更新：afterImage 走 buildHeaderSnapshot，只更新携带列")
    void headerIncrementalUpdateWritesCarriedColumnsOnly() {
        // 源库准备头表行并全量建读表行（含扩展合并列 source_system）
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, version) "
                + "VALUES (888, 1, 'O1', 1, 1)");
        Map<String, Object> header = headerData(1);
        header.put("source_system", "OMS");
        writer.write(1L, "O1", new SnapshotNode(header, Map.of()), 1L, 1L, 0);
        assertEquals(1, headerStatus());

        // 头表 CDC 事件：只带 status 变更（最小 afterImage）
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put("id", 888L);
        afterImage.put(TENANT_COL, 1);
        afterImage.put(HEADER_UK, "O1");
        afterImage.put("status", 9);
        afterImage.put("version", 2);
        CdcEventHolder.put("child-merge-test", 1L, "O1", "agg_header", "UPDATE", afterImage);

        IncrementalAggregateJdbcLoader loader = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan("child-merge-test"), jdbcTemplate, transactionTemplate,
                null, null, null);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertTrue(loaded.getOutcome() == SnapshotOutcome.READY,
                () -> "load outcome: " + loaded.getOutcome());
        assertFalse(loaded.getSnapshot().getData().isEmpty(),
                "头表事件应构建头表写入数据");

        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(9, headerStatus(), "头表 status 应更新为 9");
        assertEquals("OMS", jdbcTemplate.queryForObject(
                "SELECT source_system FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class),
                "未携带的 source_system 列应保持原值");
        assertEquals(2L, appliedRevision(), "水位应推进到 revision=2");
    }

    @Test
    @DisplayName("增量头表事件 table 带 schema 前缀 → 仍命中 rootTable 走增量而非退化全量")
    void headerIncrementalWithSchemaPrefixStillRoutes() {
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, version) "
                + "VALUES (888, 1, 'O1', 1, 1)");
        writer.write(1L, "O1", snapshotOf(headerData(1), fullLine("L1", 3, "30天")), 1L, 1L, 0);
        assertEquals(1, headerStatus());

        // table 带 schema 前缀（模拟 MQ 消息 oms_hub.agg_header）
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put("id", 888L);
        afterImage.put(TENANT_COL, 1);
        afterImage.put(HEADER_UK, "O1");
        afterImage.put("status", 7);
        afterImage.put("version", 2);
        CdcEventHolder.put("child-merge-test", 1L, "O1", "oms_hub.agg_header", "UPDATE", afterImage);

        IncrementalAggregateJdbcLoader loader = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan("child-merge-test"), jdbcTemplate, transactionTemplate,
                null, null, null);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertTrue(loaded.getOutcome() == SnapshotOutcome.READY);
        assertFalse(loaded.getSnapshot().getData().isEmpty(),
                "带前缀的头表事件仍应命中 rootTable 构建头表增量快照");

        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        assertEquals(7, headerStatus(), "头表 status 应更新为 7");
    }

    @Test
    @DisplayName("跨实例回退：进程内 Holder miss → SnapshotEventStore 命中 → 走增量而非退化全量")
    void crossInstanceSnapshotStoreFallback() {
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, version) "
                + "VALUES (888, 1, 'O1', 1, 1)");
        writer.write(1L, "O1", snapshotOf(headerData(1), fullLine("L1", 3, "30天")), 1L, 1L, 0);

        // 模拟跨实例：写入 SnapshotEventStore 但进程内 Holder 为空（不 put）
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put("id", 888L);
        afterImage.put(TENANT_COL, 1);
        afterImage.put(HEADER_UK, "O1");
        afterImage.put("status", 8);
        afterImage.put("version", 2);
        SnapshotEventStore store = new SnapshotEventStore() {
            private Map<String, Object> snapshot;
            private String table;
            private String changeType;

            @Override
            public void put(String p, Long t, String a, Map<String, Object> img) {
                snapshot = img;
            }

            @Override
            public Map<String, Object> get(String p, Long t, String a) {
                return snapshot;
            }

            @Override
            public void remove(String p, Long t, String a) {
                snapshot = null;
            }

            @Override
            public void putContext(String p, Long t, String a, String tbl, String ct, Map<String, Object> img) {
                snapshot = img;
                table = tbl;
                changeType = ct;
            }

            @Override
            public SnapshotEventStore.EventContextSnapshot getContext(String p, Long t, String a) {
                return snapshot == null ? null
                        : new SnapshotEventStore.EventContextSnapshot(table, changeType, snapshot);
            }
        };
        store.putContext("child-merge-test", 1L, "O1", "agg_header", "UPDATE", afterImage);

        // 进程内 Holder 不 put，模拟跨实例领取
        IncrementalAggregateJdbcLoader loader = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan("child-merge-test"), jdbcTemplate, transactionTemplate,
                null, null, null, store, null);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertTrue(loaded.getOutcome() == SnapshotOutcome.READY,
                "跨实例快照命中应走增量而非退化全量");
        assertFalse(loaded.getSnapshot().getData().isEmpty(),
                "头表增量快照应携带头表数据");

        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        assertEquals(8, headerStatus(), "跨实例快照回退后头表 status 应更新");
    }

    @Test
    @DisplayName("回归：快照携带目标读表缺失的列 → 跳过该列正常写入，不触发 Unknown column 回滚")
    void unknownSnapshotColumnSkippedNotFatal() {
        // 快照行携带 line_query 表中不存在的列（模拟源侧新增列而宽表 DDL 未同步）
        Map<String, Object> line = fullLine("L1", 3, "30天");
        line.put("order_direction", "FORWARD");

        SnapshotNode snapshot = snapshotOf(headerData(1), line);
        ProjectionWriteResult result = writer.write(1L, "O1", snapshot, 1L, 2L, 0);

        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        assertEquals(3, queryQty("L1"), "其余列正常写入");
        assertEquals("30天", queryShelfLife("L1"));
    }

    @Test
    @DisplayName("回归：最小化头表 afterImage UPDATE → 只更新携带列，其余业务列保持原值")
    void minimalHeaderUpdateOnlyTouchesCarriedColumns() {
        // 首次全量写入完整行（含 source_system 等扩展合并列）
        Map<String, Object> header = headerData(1);
        header.put("source_system", "OMS");
        header.put("biz_type", "STORE_REPLENISHMENT");
        writer.write(1L, "O1", new SnapshotNode(header, Map.of()), 1L, 1L, 0);

        // 二次事件只带 main_status（模拟手工构造的最小 afterImage）
        Map<String, Object> minimal = new LinkedHashMap<>();
        minimal.put(TENANT_COL, 1L);
        minimal.put(HEADER_UK, "O1");
        minimal.put("status", 2);
        ProjectionWriteResult result = writer.write(1L, "O1",
                new SnapshotNode(minimal, Map.of()), 2L, 2L, 0);

        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        assertEquals(2, ((Number) jdbcTemplate.queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no='O1'", Number.class)).intValue());
        assertEquals("OMS", jdbcTemplate.queryForObject(
                "SELECT source_system FROM header_query WHERE tenant_id=1 AND order_no='O1'", String.class),
                "未携带的列必须保持原值，不得被 SET NULL");
    }

    @Test
    @DisplayName("增量：__delta__ 单行 INSERT 只 upsert 本行，兄弟行不得被误删")
    void deltaInsertKeepsSiblingRows() {
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"), fullLine("L2", 2, "60天"));

        Map<String, Object> delta = fullLine("L3", 9, "90天");
        delta.put(SnapshotNode.DELTA_MARKER, true);
        ProjectionWriteResult result = writer.write(1L, "O1",
                snapshotOf(headerData(1), delta), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "delta write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(3, countLines(), "单行 delta 不得触发兄弟行删除");
        assertEquals(3, queryQty("L1"));
        assertEquals(2, queryQty("L2"));
        assertEquals(9, queryQty("L3"), "delta 新行应正常写入");
        assertEquals("90天", queryShelfLife("L3"));
    }

    @Test
    @DisplayName("增量：同一子行重复事件使用幂等 upsert，不触发唯一键冲突")
    void repeatedDeltaUpsertIsIdempotent() {
        Map<String, Object> delta = fullLine("L3", 9, "90天");
        delta.put(SnapshotNode.DELTA_MARKER, true);

        ProjectionWriteResult first = writer.write(1L, "O1",
                snapshotOf(headerData(1), delta), 1L, 2L, 0);
        ProjectionWriteResult second = writer.write(1L, "O1",
                snapshotOf(headerData(1), delta), 1L, 3L, 0);

        assertTrue(first.isApplied(), () -> "first write failed: " + first.getErrorCode());
        assertTrue(second.isApplied(), () -> "repeated write failed: " + second.getErrorCode());
        assertEquals(1, countLines());
        assertEquals(9, queryQty("L3"));
    }

    @Test
    @DisplayName("增量后头表全量：已有子行不得再次裸 INSERT")
    void fullSnapshotAfterChildDeltaIsIdempotent() {
        Map<String, Object> delta = fullLine("L3", 9, "90天");
        delta.put(SnapshotNode.DELTA_MARKER, true);

        ProjectionWriteResult deltaResult = writer.write(1L, "O1",
                snapshotOf(headerData(1), delta), 1L, 2L, 0);
        ProjectionWriteResult fullResult = writer.write(1L, "O1",
                snapshotOf(headerData(1), fullLine("L3", 9, "90天")), 2L, 3L, 0);

        assertTrue(deltaResult.isApplied(), () -> "delta failed: " + deltaResult.getErrorCode());
        assertTrue(fullResult.isApplied(), () -> "full replay failed: " + fullResult.getErrorCode());
        assertEquals(1, countLines());
        assertEquals(9, queryQty("L3"));
    }

    @Test
    @DisplayName("增量：__delta__ 单行 UPDATE 只改本行，兄弟行保持")
    void deltaUpdateKeepsSiblingRows() {
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"), fullLine("L2", 2, "60天"));

        Map<String, Object> delta = fullLine("L1", 5, "45天");
        delta.put(SnapshotNode.DELTA_MARKER, true);
        ProjectionWriteResult result = writer.write(1L, "O1",
                snapshotOf(headerData(1), delta), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "delta write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(2, countLines(), "单行 delta 不得触发兄弟行删除");
        assertEquals(5, queryQty("L1"), "delta 行应更新");
        assertEquals("45天", queryShelfLife("L1"));
        assertEquals(2, queryQty("L2"), "兄弟行保持不变");
        assertEquals("60天", queryShelfLife("L2"));
    }

    @Test
    @DisplayName("增量：__delete__ 标记按唯一键删除本行，兄弟行保留")
    void deltaDeleteKeepsSiblingRows() {
        writeFullSnapshot(1L, fullLine("L1", 3, "30天"), fullLine("L2", 2, "60天"),
                fullLine("L3", 9, "90天"));

        Map<String, Object> marker = new LinkedHashMap<>();
        marker.put(SnapshotNode.DELETE_MARKER, true);
        marker.put(LINE_FK, "O1");
        marker.put(LINE_UK, "L2");
        ProjectionWriteResult result = writer.write(1L, "O1",
                snapshotOf(headerData(1), marker), 1L, 2L, 0);
        assertTrue(result.isApplied(),
                () -> "delta write failed: " + result.getOutcome() + " / " + result.getErrorCode());

        assertEquals(2, countLines(), "只删除标记行");
        assertEquals(3, queryQty("L1"));
        assertEquals(9, queryQty("L3"));
    }

    @Test
    @DisplayName("回归：order_time 传毫秒时间戳 → 按目标列 DATETIME 类型自动转换写入")
    void epochMillisCoercedToDatetimeColumn() {
        Map<String, Object> header = headerData(1);
        header.put("source_system", "OMS");
        // 模拟源侧把时间存成毫秒时间戳（Long），目标列为 DATETIME
        header.put("order_time", 1787477937773L);

        ProjectionWriteResult result = writer.write(1L, "O1",
                new SnapshotNode(header, Map.of()), 1L, 1L, 0);

        assertTrue(result.isApplied(),
                () -> "write failed: " + result.getOutcome() + " / " + result.getErrorCode());
        java.sql.Timestamp ts = jdbcTemplate.queryForObject(
                "SELECT order_time FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                java.sql.Timestamp.class);
        assertEquals(new java.sql.Timestamp(1787477937773L), ts);
    }

    // ─── 快照构造工具 ───

    @SafeVarargs
    private final ProjectionWriteResult writeFullSnapshot(long revision, Map<String, Object>... lines) {
        SnapshotNode snapshot = snapshotOf(headerData((int) revision - 1), lines);
        return writer.write(1L, "O1", snapshot, 1L, revision, 0);
    }

    @SafeVarargs
    private SnapshotNode snapshotOf(Map<String, Object> header, Map<String, Object>... lines) {
        List<SnapshotNode> children = new ArrayList<>();
        for (Map<String, Object> line : lines) {
            children.add(new SnapshotNode(line, Map.of()));
        }
        return new SnapshotNode(header, Map.of(projectionGraph.rootTarget().children().get(0), children));
    }

    private Map<String, Object> headerData(int status) {
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("id", 888L);
        header.put(TENANT_COL, 1L);
        header.put(HEADER_UK, "O1");
        header.put("status", status);
        return header;
    }

    /** 完整子行：源库全部列 + 扩展表合并列。源行 id 按行号稳定推导（L2→902），
     *  模拟源库每行唯一主键——INSERT 会显式写入该值，多行不得共用同一 id。 */
    private Map<String, Object> fullLine(String lineNo, int qty, String shelfLife) {
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("id", sourceLineId(lineNo));
        line.put(TENANT_COL, 1);
        line.put(LINE_FK, "O1");
        line.put(LINE_UK, lineNo);
        line.put("qty", qty);
        line.put("shelf_life", shelfLife);
        return line;
    }

    private long sourceLineId(String lineNo) {
        return 900L + (lineNo.charAt(lineNo.length() - 1) - '0');
    }

    private Map<String, Object> fullLineWithTypes(String lineNo, Number qty, String shelfLife) {
        Map<String, Object> line = new LinkedHashMap<>();
        line.put(TENANT_COL, 1);
        line.put(LINE_FK, "O1");
        line.put(LINE_UK, lineNo);
        line.put("qty", qty);
        line.put("amount", new java.math.BigDecimal("10.1"));
        line.put("shelf_life", shelfLife);
        return line;
    }

    /** 扩展表合并 miss 的子行：只有源库基础列。 */
    private Map<String, Object> lineWithoutExtension(String lineNo, int qty) {
        Map<String, Object> line = new LinkedHashMap<>();
        line.put(TENANT_COL, 1);
        line.put(LINE_FK, "O1");
        line.put(LINE_UK, lineNo);
        line.put("qty", qty);
        return line;
    }

    // ─── 断言工具 ───

    private String queryShelfLife(String lineNo) {
        return jdbcTemplate.queryForObject(
                "SELECT shelf_life FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                String.class, lineNo);
    }

    private int queryQty(String lineNo) {
        Number n = jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                Number.class, lineNo);
        return n == null ? -1 : n.intValue();
    }

    private int countLines() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM line_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
        return count == null ? 0 : count;
    }

    private long queryHeaderId() {
        return jdbcTemplate.queryForObject(
                "SELECT id FROM header_query WHERE tenant_id=1 AND order_no='O1'", Number.class).longValue();
    }

    private long queryLineId(String lineNo) {
        return jdbcTemplate.queryForObject(
                "SELECT id FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                Number.class, lineNo).longValue();
    }

    private int headerStatus() {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).intValue();
    }

    private long appliedRevision() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_revision FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).longValue();
    }

    // ─── DDL ───

    private void createTables() throws SQLException {
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            // 源库：头表 + 子表（+ 子表扩展表概念上存在，测试直接构造合并后快照）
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
            // 目标：头宽表 + 行读表
            stmt.execute("CREATE TABLE header_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "order_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "source_system VARCHAR(32),"
                    + "order_time DATETIME,"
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
                    + "amount DECIMAL(10,4),"
                    + "shelf_life VARCHAR(32),"
                    + "shelf_expire_date DATE)");
            stmt.execute("CREATE UNIQUE INDEX idx_uk_line ON line_query(tenant_id, order_no, line_no)");
        }
    }
}
