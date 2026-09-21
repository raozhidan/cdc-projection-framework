package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.spi.DefaultIncrementalRouter;
import com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 子表（行级）增量变更完整链路复现测试：CdcEventHolder → IncrementalAggregateJdbcLoader
 * → AggregateJdbcQueryWriter 真实 JDBC 写入。
 *
 * <p>与 {@link AggregateJdbcChildMergeTest} 的区别：那个测试直接构造标记快照调用 writer，
 * 绕过了 loader 的路由决策；本测试驱动完整的增量链路，用于定位「增量行变更未写入数据」。</p>
 *
 * @author lsym
 */
class CdcChildRowDeltaReproTest {

    private static final String PROJECTION = "child-delta-repro";
    private static final String TENANT_COL = "tenant_id";
    private static final String HEADER_UK = "order_no";
    private static final String LINE_FK = "order_no";
    private static final String LINE_UK = "line_no";

    private DataSource dataSource;
    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;
    private ProjectionGraph projectionGraph;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:child-delta-repro;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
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
        fallbackLoader = new AggregateJdbcSnapshotLoader(
                plan, jdbcTemplate, transactionTemplate, null, null);
        CdcEventHolder.clear();
    }

    // ─── 场景 ───

    @Test
    @DisplayName("对照：子表 INSERT 事件 → 完整增量链路应写入新行")
    void childInsertIsWritten() {
        // 先全量建读表行
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(full.getOutcome() == SnapshotOutcome.READY);
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());
        assertEquals(2, countLines());

        // 源库新增一行的 CDC 事件
        jdbcTemplate.update("INSERT INTO agg_line (id, tenant_id, order_no, line_no, qty, shelf_life) "
                + "VALUES (903, 1, 'O1', 'L3', 9, '90天')");
        Map<String, Object> afterImage = lineImage("L3", 9, "90天");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line", "INSERT", afterImage);

        ProjectionWriteResult result = driveIncremental(2L);
        assertTrue(result.isApplied(), () -> "write failed: " + result.getErrorCode());

        assertEquals(3, countLines(), "子表 INSERT 增量事件应写入新行");
        assertEquals(9, queryQty("L3"));
    }

    @Test
    @DisplayName("对照：子表 UPDATE 事件 → 完整增量链路应更新该行")
    void childUpdateIsWritten() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());

        jdbcTemplate.update("UPDATE agg_line SET qty = 5 WHERE tenant_id=1 AND order_no='O1' AND line_no='L1'");
        Map<String, Object> afterImage = lineImage("L1", 5, "30天");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line", "UPDATE", afterImage);

        ProjectionWriteResult result = driveIncremental(2L);
        assertTrue(result.isApplied(), () -> "write failed: " + result.getErrorCode());

        assertEquals(5, queryQty("L1"), "子表 UPDATE 增量事件应更新该行");
        assertEquals(2, countLines(), "兄弟行不得被误删");
    }

    /**
     * 已知缺陷复现用例（暂挂，修复后移除 {@code @Disabled}）。
     *
     * <p>缺陷：子表 DELETE 事件经完整增量链路后读表行不会被删除，且水位照常推进、
     * 任务被标记成功，不一致被静默吞掉。根因见 {@link DefaultIncrementalRouter#route}：
     * 删除事件一律判定为 {@code DELETE_ROW}，与头表删除共用同一动作；
     * 而 {@code IncrementalAggregateJdbcLoader} 对 {@code DELETE_ROW} 调用
     * {@code buildHeaderSnapshot(isDelete=true)}，该方法直接返回空快照。</p>
     *
     * <p>修复方向：{@code DELETE_ROW} 在 loader 内按 target 是否为 root 分流，
     * 子表走 {@code buildChildDelta(..., isDelete=true)}（该方法已实现行级删除标记，
     * 但目前是死代码）。</p>
     */
    @Test
    @DisplayName("复现：子表 DELETE 事件 → 完整增量链路应删除该行")
    void childDeleteIsRemoved() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());
        assertEquals(2, countLines());

        // 源库删除 L2，CDC DELETE 事件的 data 行即被删行（作为定位镜像传入 afterImage）
        jdbcTemplate.update("DELETE FROM agg_line WHERE tenant_id=1 AND order_no='O1' AND line_no='L2'");
        Map<String, Object> deletedRow = lineImage("L2", 2, "60天");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line", "DELETE", deletedRow);

        // 断点证据 1：路由把子表删除判定为 DELETE_ROW（与头表删除同动作）
        List<IncrementalRouter.IncrementalRoute> routes = new DefaultIncrementalRouter()
                .route(PROJECTION, "agg_line", deletedRow, true, projectionGraph);
        assertEquals(1, routes.size());
        assertEquals(IncrementalRouter.IncrementalAction.DELETE_ROW, routes.get(0).action(),
                "子表删除被路由为 DELETE_ROW，与头表删除共用同一动作");

        // 断点证据 2：DELETE_ROW 走 buildHeaderSnapshot(isDelete=true)，产出空快照，子行删除数据被丢弃
        IncrementalAggregateJdbcLoader loader = newLoader();
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        int childDeltaCount = loaded.getSnapshot().getChildren().size();

        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(), () -> "write failed: " + result.getErrorCode());

        assertAll("子表 DELETE 增量链路",
                () -> assertEquals(1, childDeltaCount,
                        "根因：子表 DELETE 应产出 1 个行级 delete delta，实际为 0 说明删除数据被丢弃"),
                () -> assertEquals(1, countLines(), "结果：子表 DELETE 增量事件应删除该行"),
                () -> assertFalse(lineExists("L2"), "结果：L2 应从读表删除"),
                () -> assertTrue(lineExists("L1"), "结果：兄弟行必须保留"),
                () -> assertEquals(2L, appliedRevision(),
                        "危害：水位照常推进，任务被标记成功，不一致被静默吞掉"));
    }

    @Test
    @DisplayName("复现：真实 MQ 语义下 DELETE 的 afterImage 为空 → 登记端不缓存 → 增量链路整体失效")
    void deleteEventNeverCachedByRegistrar() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());

        // CdcProjectionBaseMqListener 对 DELETE 事件把 afterImage 置为 emptyMap，
        // ProjectionRegistrar.cacheAfterImage 遇到空 afterImage 直接 return，不写 holder
        Map<String, Object> emptyAfterImage = Map.of();
        assertTrue(emptyAfterImage.isEmpty(), "Canal DELETE 事件的 afterImage 恒为空");

        // 模拟登记端守卫：空 afterImage 不缓存
        if (!emptyAfterImage.isEmpty()) {
            CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line", "DELETE", emptyAfterImage);
        }
        assertTrue(CdcEventHolder.get(PROJECTION, 1L, "O1") == null,
                "DELETE 事件不会进入进程内事件缓存");

        jdbcTemplate.update("DELETE FROM agg_line WHERE tenant_id=1 AND order_no='O1' AND line_no='L2'");

        // 缓存为空 → loader 退化全量：功能上可自愈，但每次 DELETE 都要整单回源
        SnapshotResult<SnapshotNode> loaded = newLoader().load(1L, "O1");
        assertEquals(SnapshotOutcome.READY, loaded.getOutcome());
        assertFalse(loaded.getSnapshot().getData().isEmpty(),
                "holder miss 时应退化全量，快照必须携带头表数据");
    }

    // ─── 事件序列（随任务落 Redis）链路 ───

    @Test
    @DisplayName("事件序列：同聚合两个子行 UPDATE 应各自落库（单槽缓存被覆盖的问题修复）")
    void multiChildEventsAreMerged() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());
        assertEquals(2, countLines());

        // 同一聚合短时间内两条子行事件（旧实现会互相覆盖，只留最后一条）
        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        taskStore.registerOrUpdate(register("O1"),
                new CdcEventPayload("agg_line", "UPDATE", lineImage("L1", 5, "30天"), null));
        taskStore.registerOrUpdate(register("O1"),
                new CdcEventPayload("agg_line", "UPDATE", lineImage("L2", 8, "90天"), null));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertEquals(SnapshotOutcome.READY, loaded.getOutcome());
        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(), () -> "write failed: " + result.getErrorCode());

        assertAll("同聚合多事件不互盖",
                () -> assertEquals(5, queryQty("L1"), "L1 的 UPDATE 必须落库"),
                () -> assertEquals(8, queryQty("L2"), "L2 的 UPDATE 必须落库（不再被 L1 覆盖）"),
                () -> assertEquals(2, countLines(), "行数不得被误增误删"));
    }

    @Test
    @DisplayName("事件序列：头表 UPDATE + 子行 UPDATE 混合应一次合并写入")
    void headerAndChildEventsMixed() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());
        assertEquals(2, countLines());

        Map<String, Object> headerImage = new LinkedHashMap<>();
        headerImage.put(TENANT_COL, 1);
        headerImage.put(HEADER_UK, "O1");
        headerImage.put("status", 2);
        headerImage.put("version", 2);

        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        taskStore.registerOrUpdate(register("O1"),
                new CdcEventPayload("agg_header", "UPDATE", headerImage, null));
        taskStore.registerOrUpdate(register("O1"),
                new CdcEventPayload("agg_line", "UPDATE", lineImage("L1", 5, "30天"), null));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertEquals(SnapshotOutcome.READY, loaded.getOutcome());
        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(), () -> "write failed: " + result.getErrorCode());

        assertAll("头表+子行混合一次写入",
                () -> assertEquals(2, queryHeaderStatus("O1"), "头表 UPDATE 必须落库"),
                () -> assertEquals(5, queryQty("L1"), "子行 UPDATE 必须落库"),
                () -> assertEquals(2, countLines()));
    }

    @Test
    @DisplayName("事件序列：DELETE 子行事件应产出行级删除（携带 beforeImage 入列）")
    void deleteChildViaEventSequence() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 1L, 1L, 0).isApplied());
        assertEquals(2, countLines());

        // DELETE 事件：afterImage 为空，beforeImage=被删行；CdcEventPayload 定位镜像取 beforeImage
        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        taskStore.registerOrUpdate(register("O1"),
                new CdcEventPayload("agg_line", "DELETE", null, lineImage("L2", 2, "60天")));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "O1");
        assertEquals(SnapshotOutcome.READY, loaded.getOutcome());
        ProjectionWriteResult result = writer.write(1L, "O1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertTrue(result.isApplied(), () -> "write failed: " + result.getErrorCode());

        assertAll("事件序列 DELETE 子行",
                () -> assertEquals(1, countLines(), "L2 应从读表删除"),
                () -> assertFalse(lineExists("L2"), "L2 应删除"),
                () -> assertTrue(lineExists("L1"), "兄弟行 L1 必须保留"));
    }

    @Test
    @DisplayName("回归 B1：读表 owner_version 领先源库头表版本时，子表增量水位按 revision 推进而非被误拒")
    void childDeltaAdvancesRevisionWhenReadWatermarkLeadsSource() {
        // 头表版本 2 先落库（读表 owner_version=2、revision=1），源库 agg_header.version 仍为 1（滞后）。
        // 模拟头表事件先于子表事件落库、且源库回读尚未追平的并发/乱序场景。
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "O1");
        assertTrue(writer.write(1L, "O1", full.getSnapshot(), 2L, 1L, 0).isApplied());
        assertEquals(2, countLines());
        assertEquals(2L, appliedOwnerVersion(), "前置：读表 owner_version 领先源库头表版本(1)");
        assertEquals(1L, appliedRevision(), "前置：revision 停留在 1");

        // 子表新行 CDC INSERT（revision=5，落后头表版本但属真实后续变更）
        jdbcTemplate.update("INSERT INTO agg_line (id, tenant_id, order_no, line_no, qty, shelf_life) "
                + "VALUES (903, 1, 'O1', 'L3', 9, '90天')");
        CdcEventHolder.put(PROJECTION, 1L, "O1", "agg_line", "INSERT", lineImage("L3", 9, "90天"));

        // 驱动子表增量：修复前 loader 取源库头表 version=1 作候选 owner_version，
        // advanceWatermark 在 owner 维度 1<2 被判 STALE_REJECTED，跳过水位 UPDATE 与汇总重算，
        // 子表变更被静默吞掉（任务仍被 Worker 当成功完成）→ revision 卡在 1。
        // 修复后子表增量 owner_version 维度中性(null)，只比 revision → 5>1 正常推进。
        ProjectionWriteResult result = driveIncremental(5L);
        assertTrue(result.isApplied(), () -> "write 应被应用, 实际 outcome=" + result.getOutcome());

        assertAll("子表增量：行落库且水位按 revision 推进",
                () -> assertEquals(3, countLines(), "子表 INSERT 应写入新行"),
                () -> assertEquals(9, queryQty("L3"), "L3 的 qty 应落库"),
                () -> assertEquals(5L, appliedRevision(),
                        "修复前 owner_version 维度误判 STALE_REJECTED 会跳过水位 UPDATE，revision 卡在 1"),
                () -> assertEquals(2L, appliedOwnerVersion(),
                        "owner_version 维度中性：不应被子表增量覆盖为源库版本 1"));
    }

    @Test
    @DisplayName("事件序列：loader 加载后不清空，写失败重试时序列保留（清理在 complete 成功分支）")
    void eventsKeptUntilComplete() {
        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        taskStore.registerOrUpdate(register("O1"),
                new CdcEventPayload("agg_line", "UPDATE", lineImage("L1", 5, "30天"), null));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        loader.load(1L, "O1");

        assertFalse(taskStore.readPendingEvents(PROJECTION, 1L, "O1").isEmpty(),
                "loader 不得清理事件序列；若 writer 失败，序列必须保留供重试");
    }

    // ─── 工具 ───

    private ProjectionRegister register(String aggregateId) {
        return ProjectionRegister.builder()
                .projectionCode(PROJECTION)
                .tenantId(1L)
                .aggregateId(aggregateId)
                .requestedVersion(0L)
                .sourceType(SourceType.CDC)
                .build();
    }

    private IncrementalAggregateJdbcLoader newLoaderWithTaskStore(InMemoryProjectionTaskStore taskStore) {
        return new IncrementalAggregateJdbcLoader(introspection.currentPlan(PROJECTION),
                jdbcTemplate, transactionTemplate, null, null, fallbackLoader,
                null, null, null, taskStore);
    }

    /**
     * 驱动一次完整增量：loader 加载 → writer 写入。
     */
    private ProjectionWriteResult driveIncremental(long revision) {
        SnapshotResult<SnapshotNode> loaded = newLoader().load(1L, "O1");
        assertEquals(SnapshotOutcome.READY, loaded.getOutcome());
        return writer.write(1L, "O1", loaded.getSnapshot(), loaded.getOwnerVersion(), revision, 0);
    }

    private IncrementalAggregateJdbcLoader newLoader() {
        return new IncrementalAggregateJdbcLoader(introspection.currentPlan(PROJECTION),
                jdbcTemplate, transactionTemplate, null, null, fallbackLoader);
    }

    private Map<String, Object> lineImage(String lineNo, int qty, String shelfLife) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 900L + (lineNo.charAt(lineNo.length() - 1) - '0'));
        row.put(TENANT_COL, 1);
        row.put(LINE_FK, "O1");
        row.put(LINE_UK, lineNo);
        row.put("qty", qty);
        row.put("shelf_life", shelfLife);
        return row;
    }

    private int queryQty(String lineNo) {
        Number n = jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                Number.class, lineNo);
        return n == null ? -1 : n.intValue();
    }

    private int queryHeaderStatus(String orderNo) {
        Number n = jdbcTemplate.queryForObject(
                "SELECT status FROM header_query WHERE tenant_id=1 AND order_no=?",
                Number.class, orderNo);
        return n == null ? -1 : n.intValue();
    }

    private boolean lineExists(String lineNo) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM line_query WHERE tenant_id=1 AND order_no='O1' AND line_no=?",
                Integer.class, lineNo);
        return count != null && count > 0;
    }

    private int countLines() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM line_query WHERE tenant_id=1 AND order_no='O1'", Integer.class);
        return count == null ? 0 : count;
    }

    private long appliedRevision() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_revision FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).longValue();
    }

    private long appliedOwnerVersion() {
        return jdbcTemplate.queryForObject(
                "SELECT applied_owner_version FROM header_query WHERE tenant_id=1 AND order_no='O1'",
                Number.class).longValue();
    }

    private void seedSource() {
        jdbcTemplate.update("INSERT INTO agg_header (id, tenant_id, order_no, status, version) "
                + "VALUES (888, 1, 'O1', 1, 1)");
        jdbcTemplate.update("INSERT INTO agg_line (id, tenant_id, order_no, line_no, qty, shelf_life) "
                + "VALUES (901, 1, 'O1', 'L1', 3, '30天')");
        jdbcTemplate.update("INSERT INTO agg_line (id, tenant_id, order_no, line_no, qty, shelf_life) "
                + "VALUES (902, 1, 'O1', 'L2', 2, '60天')");
    }

    private void createTables() throws SQLException {
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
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
