package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.MappingProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentLookup;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 父表侧关联列映射（{@code parentKey}）测试：support 绑定的父表关联列与聚合键不同名时，
 * 按<b>父表行</b>在映射列上的值回读 support 源表，而不是沿用「聚合键值透传」。
 *
 * <p><b>背景</b>：历史模型隐含要求 support 末位 joinKey 的值恒等于根聚合键值。
 * 如发货单投影（聚合键 {@code delivery_order_no}）按履约单号 {@code fulfillment_no}
 * 富化履约扩展表——两个单号取值不同，透传模型下全量与增量关联全部落空：
 * 全量按 {@code WHERE fulfillment_no = '<发货单号>'} 查不到，增量 support 事件
 * 以履约单号为聚合键回查 {@code WHERE delivery_order_no = '<履约单号>'} 同样落空。</p>
 *
 * <p><b>覆盖范围</b>：全量加载（根/子 support）、增量子 BASE 事件（{@code mergeTargetExtraSources}）、
 * 未声明 parentKey 时的向后兼容（仍按聚合键值透传）、根级 SUPPORT 声明 parentKey 时的扇出元数据生成。</p>
 *
 * <p><b>范围说明</b>：support 源表变更事件的增量传播（1:N fan-out）不在本轮范围，
 * 依赖定时对账兜底。</p>
 */
class SupportJoinTargetTest {

    private static final String PROJECTION = "join-target-test";
    private static final String PROJECTION_NO_MAPPING = "join-target-no-mapping-test";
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
                "jdbc:h2:mem:join-target-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);
        CdcEventHolder.clear();
    }

    @Test
    @DisplayName("全量加载：joinTargetKeys 按父行 fulfillment_no 关联 store_ext/line_ext，聚合键透传的 tag_ext 不受影响")
    void fullLoadEnrichesViaJoinTargetKeys() {
        compileJoinTargetProjection();

        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "D1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);

        ProjectionWriteResult r = writer.write(1L, "D1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).as("full load write failed: %s / %s", r.getOutcome(), r.getErrorCode()).isTrue();

        // store_ext.fulfillment_no='F1' ≠ 聚合键 'D1'：透传模型下查不到，joinTargetKeys 下命中
        assertThat(jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class))
                .isEqualTo("门店F1");
        // 未声明 joinTargetKeys 的 tag_ext 仍按聚合键值透传关联（向后兼容）
        assertThat(jdbcTemplate.queryForObject(
                "SELECT tag FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class))
                .isEqualTo("VIP");
        // 子 support：order_line.fulfillment_no='F1' 关联 line_ext
        assertThat(jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND delivery_order_no='D1' AND line_no='L1'",
                String.class)).isEqualTo("备注F1");
        // BASE 列正常写入
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", Integer.class))
                .isEqualTo(1);
    }

    @Test
    @DisplayName("未声明 joinTargetKeys：维持历史透传模型，support 按聚合键值关联（关联不上则补列为空）")
    void withoutJoinTargetKeysKeepsLegacyPassThrough() {
        compileNoMappingProjection();

        SnapshotResult<SnapshotNode> full = fallbackLoader.load(1L, "D1");
        assertThat(full.getOutcome()).isEqualTo(SnapshotOutcome.READY);

        ProjectionWriteResult r = writer.write(1L, "D1", full.getSnapshot(), 1L, 1L, 0);
        assertThat(r.isApplied()).isTrue();

        // 透传模型：按 WHERE fulfillment_no='D1' 查 store_ext → 查不到 → store_name 为空
        assertThat(jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class))
                .isNull();
    }

    @Test
    @DisplayName("增量子 BASE 事件：mergeTargetExtraSources 按事件行的 fulfillment_no 关联 line_ext")
    void childBaseIncrementalMergesViaJoinTargetKeys() {
        compileJoinTargetProjection();
        fullLoad();

        // 源库子行变更，事件 afterImage 携带完整行（含 fulfillment_no）
        jdbcTemplate.update("UPDATE order_line SET qty=9 WHERE delivery_order_no='D1' AND line_no='L1'");
        jdbcTemplate.update("UPDATE line_ext SET ext_note='备注F1-更新' WHERE fulfillment_no='F1' AND line_no='L1'");
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put(ORDER_NO, "D1");
        afterImage.put(FULFILLMENT_NO, "F1");
        afterImage.put(LINE_NO, "L1");
        afterImage.put("qty", 9);
        CdcEventHolder.put(PROJECTION, 1L, "D1", "order_line", "UPDATE", afterImage);

        SnapshotResult<SnapshotNode> loaded = new IncrementalAggregateJdbcLoader(
                introspection.currentPlan(PROJECTION), jdbcTemplate, transactionTemplate, null, null, fallbackLoader)
                .load(1L, "D1");
        assertThat(loaded.getOutcome()).isEqualTo(SnapshotOutcome.READY);

        ProjectionWriteResult result = writer.write(1L, "D1", loaded.getSnapshot(), loaded.getOwnerVersion(), 2L, 0);
        assertThat(result.isApplied()).isTrue();

        // joinTargetKeys 生效：按事件行的 fulfillment_no='F1' 关联 line_ext
        assertThat(jdbcTemplate.queryForObject(
                "SELECT ext_note FROM line_query WHERE tenant_id=1 AND delivery_order_no='D1' AND line_no='L1'",
                String.class)).isEqualTo("备注F1-更新");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT qty FROM line_query WHERE tenant_id=1 AND delivery_order_no='D1' AND line_no='L1'",
                Integer.class)).isEqualTo(9);
    }

    @Test
    @DisplayName("根级 SUPPORT 声明 parentKey 时生成父行反查元数据（扇出），未声明则透传不反查")
    void rootSupportParentKeyRegistersFanOut() {
        ProjectionDefinition definition = ProjectionDefinition.builder("fanout-meta")
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "delivery_order", s -> s.key(ORDER_NO).tenantColumn(TENANT))
                        .support(null, "store_ext", s -> s.key(FULFILLMENT_NO).noTenantColumn().parentKey(FULFILLMENT_NO))
                        .support(null, "tag_ext", s -> s.key(ORDER_NO).noTenantColumn()))
                .build();
        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        // 声明 parentKey：生成反查元数据，parentForeignKeyColumn 即 parentKey
        SupportParentLookup fanOut = descriptor.supportParentLookupFor("store_ext", null);
        assertThat(fanOut).isNotNull();
        assertThat(fanOut.parentForeignKeyColumn()).isEqualTo(FULFILLMENT_NO);
        assertThat(fanOut.rootAggregateKeyColumn()).isEqualTo(ORDER_NO);
        // 未声明 parentKey：透传模型，不反查
        assertThat(descriptor.supportParentLookupFor("tag_ext", null)).isNull();
    }

    // ─── 投影装配 ───

    private void compileJoinTargetProjection() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "delivery_order", source -> source.key(ORDER_NO).tenantColumn(TENANT))
                        // 父表关联列与聚合键不同名：声明 parentKey 映射
                        .support(null, "store_ext", source -> source
                                .key(FULFILLMENT_NO).noTenantColumn()
                                .parentKey(FULFILLMENT_NO))
                        // 未声明映射：仍按聚合键值透传（向后兼容）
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
        compile(projection);
    }

    private void compileNoMappingProjection() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION_NO_MAPPING)
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "delivery_order", source -> source.key(ORDER_NO).tenantColumn(TENANT))
                        .support(null, "store_ext", source -> source
                                .key(FULFILLMENT_NO).noTenantColumn()))
                .build();
        compile(projection);
    }

    private void compile(ProjectionDefinition projection) {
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

    // ─── 数据准备 ───

    private void seedSource() {
        // 发货单：聚合键 delivery_order_no='D1'，关联履约单号 fulfillment_no='F1'（取值不同）
        jdbcTemplate.update("INSERT INTO delivery_order (id, tenant_id, delivery_order_no, fulfillment_no, status) "
                + "VALUES (101, 1, 'D1', 'F1', 1)");
        jdbcTemplate.update("INSERT INTO order_line (id, tenant_id, delivery_order_no, fulfillment_no, line_no, qty) "
                + "VALUES (201, 1, 'D1', 'F1', 'L1', 5)");
        // 履约级扩展表（无租户列），按履约单号关联
        jdbcTemplate.update("INSERT INTO store_ext (fulfillment_no, store_name) VALUES ('F1', '门店F1')");
        jdbcTemplate.update("INSERT INTO line_ext (fulfillment_no, line_no, ext_note) VALUES ('F1', 'L1', '备注F1')");
        // 聚合键透传型扩展表（无租户列），按发货单号关联
        jdbcTemplate.update("INSERT INTO tag_ext (delivery_order_no, tag) VALUES ('D1', 'VIP')");
    }

    private void createTables() throws SQLException {
        try (java.sql.Connection conn = jdbcTemplate.getDataSource().getConnection();
             java.sql.Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");

            // ─── 源表 ───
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
            // 无租户列：履约级扩展表，按 fulfillment_no 关联（值 ≠ 聚合键）
            stmt.execute("CREATE TABLE store_ext ("
                    + "fulfillment_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "store_name VARCHAR(64))");
            stmt.execute("CREATE TABLE line_ext ("
                    + "fulfillment_no VARCHAR(64) NOT NULL,"
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "ext_note VARCHAR(64),"
                    + "PRIMARY KEY(fulfillment_no, line_no))");
            // 无租户列：聚合键透传型扩展表
            stmt.execute("CREATE TABLE tag_ext ("
                    + "delivery_order_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "tag VARCHAR(64))");

            // ─── 读表（水位 OFF：applied_* 可空） ───
            stmt.execute("CREATE TABLE order_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "delivery_order_no VARCHAR(64) NOT NULL,"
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
                    + "line_no VARCHAR(64) NOT NULL,"
                    + "qty INT,"
                    + "ext_note VARCHAR(64),"
                    + "UNIQUE(tenant_id, delivery_order_no, line_no))");
        }
    }
}
