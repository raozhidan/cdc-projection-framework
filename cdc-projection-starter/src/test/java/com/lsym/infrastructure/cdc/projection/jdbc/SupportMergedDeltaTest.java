package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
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
 * 多事件序列（随任务落存储）下的 SUPPORT 增量传播测试：验证 {@code buildMergedDelta}
 * 对 {@code MERGE_SUPPORT_ROOT} / {@code MERGE_SUPPORT_CHILD} 复用单事件轻量补列逻辑，
 * 不再退化全量回读整棵聚合树。
 *
 * <p><b>判别法</b>：fullLoad 后删除源扩展表（store_ext/line_ext）。若走全量回读，
 * 读表补列会因源表缺失而落空为 NULL；若走轻量补列，仅用事件 afterImage 做部分 UPDATE，
 * 读表补列应等于事件值。以此区分「补列」与「全量回读」。</p>
 */
class SupportMergedDeltaTest {

    private static final String PROJECTION = "support-merged-delta-test";
    private static final String TENANT = "tenant_id";
    private static final String ORDER_NO = "delivery_order_no";
    private static final String FULFILLMENT_NO = "fulfillment_no";
    private static final String LINE_NO = "line_no";

    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:support-merged-delta;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);
        CdcEventHolder.clear();
        compileJoinTargetProjection();
    }

    @Test
    @DisplayName("序列仅含 SUPPORT 根补列：按 joinKey 部分 UPDATE，不整树回读")
    void supportRootOnlyInSequenceDoesPartialUpdate() {
        fullLoad();
        // 删除源 store_ext：若退化全量，读表 store_name 会被回读为 NULL
        jdbcTemplate.update("DELETE FROM store_ext WHERE fulfillment_no='F1'");

        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        taskStore.registerOrUpdate(register("D1"),
                new CdcEventPayload("store_ext", "UPDATE", storeExtImage("新门店F1"), null));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "D1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult result = writer.write(1L, "D1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertThat(result.isApplied()).as("write failed: %s / %s", result.getOutcome(), result.getErrorCode()).isTrue();

        assertThat(jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class))
                .isEqualTo("新门店F1");
        // 其他列不受影响（部分 UPDATE，非全量重建）
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", Integer.class))
                .isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT tag FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class))
                .isEqualTo("VIP");
    }

    @Test
    @DisplayName("序列含 SUPPORT 根补列 + BASE 头表事件：两者合并一次写入（根走正常 UPSERT）")
    void supportRootPlusBaseHeaderInSequenceMerges() {
        fullLoad();
        // 删除源 store_ext：若退化全量，store_name 会回读为 NULL
        jdbcTemplate.update("DELETE FROM store_ext WHERE fulfillment_no='F1'");

        Map<String, Object> headerImage = new LinkedHashMap<>();
        headerImage.put(TENANT, 1);
        headerImage.put(ORDER_NO, "D1");
        headerImage.put("status", 2);
        headerImage.put("version", 2);

        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        // 头表事件在前、SUPPORT 补列在后，顺序无关，合并后一同应用
        taskStore.registerOrUpdate(register("D1"),
                new CdcEventPayload("delivery_order", "UPDATE", headerImage, null));
        taskStore.registerOrUpdate(register("D1"),
                new CdcEventPayload("store_ext", "UPDATE", storeExtImage("新门店F1"), null));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "D1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult result = writer.write(1L, "D1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertThat(result.isApplied()).isTrue();

        assertThat(jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class))
                .isEqualTo("新门店F1");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", Integer.class))
                .isEqualTo(2);
    }

    @Test
    @DisplayName("序列仅含 SUPPORT 子补列：按 joinKey 部分 UPDATE 子行扩展列，不整树回读")
    void supportChildOnlyInSequenceDoesPartialUpdate() {
        fullLoad();
        // 删除源 line_ext：若退化全量，读表 ext_note 会回读为 NULL
        jdbcTemplate.update("DELETE FROM line_ext WHERE fulfillment_no='F1' AND line_no='L1'");

        Map<String, Object> lineExtImage = new LinkedHashMap<>();
        lineExtImage.put(FULFILLMENT_NO, "F1");
        lineExtImage.put(LINE_NO, "L1");
        lineExtImage.put("ext_note", "备注-更新");

        InMemoryProjectionTaskStore taskStore = new InMemoryProjectionTaskStore();
        taskStore.registerOrUpdate(register("D1"),
                new CdcEventPayload("line_ext", "UPDATE", lineExtImage, null));

        IncrementalAggregateJdbcLoader loader = newLoaderWithTaskStore(taskStore);
        SnapshotResult<SnapshotNode> loaded = loader.load(1L, "D1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult result = writer.write(1L, "D1", loaded.getSnapshot(),
                loaded.getOwnerVersion(), 2L, 0);
        assertThat(result.isApplied()).isTrue();

        assertThat(jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND delivery_order_no='D1' AND line_no='L1'",
                String.class)).isEqualTo("备注-更新");
        // 子行 BASE 列不变（部分 UPDATE）
        assertThat(jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND delivery_order_no='D1' AND line_no='L1'",
                Integer.class)).isEqualTo(5);
    }

    // ─── 投影装配 ───

    private void compileJoinTargetProjection() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "delivery_order", source -> source.key(ORDER_NO).tenantColumn(TENANT))
                        .support(null, "store_ext", source -> source
                                .key(FULFILLMENT_NO).noTenantColumn()
                                .parentKey(FULFILLMENT_NO))
                        .support(null, "tag_ext", source -> source
                                .key(ORDER_NO).noTenantColumn())
                        .childTarget(null, "line_query", line -> line
                                .uniqueKeyColumns(LINE_NO)
                                .foreignKeyColumn(ORDER_NO)
                                .base(null, "order_line", source -> source.key(ORDER_NO).tenantColumn(TENANT))
                                .support(null, "line_ext", source -> source
                                        .key(FULFILLMENT_NO).noTenantColumn()
                                        .parentKey(FULFILLMENT_NO))))
                .build();
        JdbcProjectionPlan plan = introspection.introspectAndValidate(projection.toGraph());
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
        fallbackLoader = new AggregateJdbcSnapshotLoader(plan, jdbcTemplate, transactionTemplate, null, null);
    }

    private void fullLoad() {
        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "D1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);
        ProjectionWriteResult r = writer.write(1L, "D1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();
    }

    private IncrementalAggregateJdbcLoader newLoaderWithTaskStore(InMemoryProjectionTaskStore taskStore) {
        return new IncrementalAggregateJdbcLoader(introspection.currentPlan(PROJECTION),
                jdbcTemplate, transactionTemplate, null, null, fallbackLoader, null, null, null, taskStore);
    }

    private ProjectionRegister register(String aggregateId) {
        return ProjectionRegister.builder()
                .projectionCode(PROJECTION)
                .tenantId(1L)
                .aggregateId(aggregateId)
                .requestedVersion(0L)
                .sourceType(SourceType.CDC)
                .build();
    }

    // ─── 数据准备 ───

    private Map<String, Object> storeExtImage(String storeName) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(FULFILLMENT_NO, "F1");
        row.put("store_name", storeName);
        return row;
    }

    private void seedSource() {
        jdbcTemplate.update("INSERT INTO delivery_order (id, tenant_id, delivery_order_no, fulfillment_no, status) "
                + "VALUES (101, 1, 'D1', 'F1', 1)");
        jdbcTemplate.update("INSERT INTO order_line (id, tenant_id, delivery_order_no, fulfillment_no, line_no, qty) "
                + "VALUES (201, 1, 'D1', 'F1', 'L1', 5)");
        jdbcTemplate.update("INSERT INTO store_ext (fulfillment_no, store_name) VALUES ('F1', '门店F1')");
        jdbcTemplate.update("INSERT INTO line_ext (fulfillment_no, line_no, ext_note) VALUES ('F1', 'L1', '备注F1')");
        jdbcTemplate.update("INSERT INTO tag_ext (delivery_order_no, tag) VALUES ('D1', 'VIP')");
    }

    private void createTables() throws SQLException {
        try (java.sql.Connection conn = jdbcTemplate.getDataSource().getConnection();
             java.sql.Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");

            stmt.execute("CREATE TABLE delivery_order ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "delivery_order_no VARCHAR(64) NOT NULL,"
                    + "fulfillment_no VARCHAR(64) NOT NULL,"
                    + "status INT,"
                    + "UNIQUE(tenant_id, delivery_order_no))");
            stmt.execute("CREATE TABLE order_line ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "delivery_order_no VARCHAR(64) NOT NULL,"
                    + "fulfillment_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT)");
            stmt.execute("CREATE TABLE store_ext ("
                    + "fulfillment_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "store_name VARCHAR(64))");
            stmt.execute("CREATE TABLE line_ext ("
                    + "fulfillment_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "ext_note VARCHAR(64),"
                    + "PRIMARY KEY(fulfillment_no, line_no))");
            stmt.execute("CREATE TABLE tag_ext ("
                    + "delivery_order_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "tag VARCHAR(64))");

            stmt.execute("CREATE TABLE order_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "delivery_order_no VARCHAR(64) NOT NULL,"
                    + "fulfillment_no VARCHAR(64),"
                    + "status INT,"
                    + "store_name VARCHAR(64),"
                    + "tag VARCHAR(64),"
                    + "applied_owner_version BIGINT,"
                    + "applied_revision BIGINT,"
                    + "applied_writer_epoch INT,"
                    + "UNIQUE(tenant_id, delivery_order_no))");
            stmt.execute("CREATE TABLE line_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "delivery_order_no VARCHAR(64) NOT NULL,"
                    + "fulfillment_no VARCHAR(64),"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "ext_note VARCHAR(64),"
                    + "UNIQUE(tenant_id, delivery_order_no, line_no))");
        }
    }
}
