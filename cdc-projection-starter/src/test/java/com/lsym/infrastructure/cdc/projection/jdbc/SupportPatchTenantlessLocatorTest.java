package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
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
 * 无租户列 SUPPORT 补列定位测试：验证 {@code hasTenantColumn=false} 的 SUPPORT 源表变更，
 * 其补列 UPDATE 直接按 joinKey（如 {@code fulfillment_no}）定位目标行、省略租户谓词。
 *
 * <p>核心证明：同一 joinKey 下存在不同 {@code tenant_id} 的两行，单个 SUPPORT 补列事件
 * 应同时命中两行（租户无关）。若仍按 {@code tenant + 聚合键} 定位，则只会命中路由聚合出的那一行，
 * 另一行的补列会丢失——这正是此前「tenant=0 查不到行」类问题的根因。</p>
 */
class SupportPatchTenantlessLocatorTest {

    private static final String PROJECTION = "support-patch-locator";
    private static final String TENANT = "tenant_id";
    private static final String ORDER_NO = "delivery_order_no";
    private static final String FULFILLMENT_NO = "fulfillment_no";

    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private DdlIntrospectionService introspection;
    private AggregateJdbcQueryWriter writer;
    private AggregateJdbcSnapshotLoader fallbackLoader;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource dataSource = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:support-patch-locator;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        createTables();
        seedSource();

        JdbcTableSchemaReader reader = new JdbcTableSchemaReader(jdbcTemplate);
        introspection = new DdlIntrospectionService(reader);
    }

    @Test
    @DisplayName("无租户 SUPPORT 补列：同一 fulfillment_no 下不同租户的两行都被 UPDATE 命中（省略 tenant 谓词）")
    void tenantlessSupportPatchUpdatesAllRowsSharingJoinKey() {
        compileProjection();

        // 两行共享 fulfillment_no='F1'，但 tenant_id 不同（1 与 2），聚合键也不同（D1 与 D2）
        jdbcTemplate.update("INSERT INTO order_query (tenant_id, delivery_order_no, fulfillment_no, store_name) "
                + "VALUES (1, 'D1', 'F1', 'old')");
        jdbcTemplate.update("INSERT INTO order_query (tenant_id, delivery_order_no, fulfillment_no, store_name) "
                + "VALUES (2, 'D2', 'F1', 'old')");

        // 手工构造 SUPPORT 补列快照（与 Loader buildSupportRootMerge 产出一致）
        Map<String, Object> supportData = new LinkedHashMap<>();
        supportData.put("store_name", "new");
        supportData.put(SnapshotNode.SUPPORT_PATCH_MARKER, true);
        supportData.put(SnapshotNode.SUPPORT_PATCH_LOCATOR, Map.of(FULFILLMENT_NO, "F1"));
        SnapshotNode snapshot = new SnapshotNode(supportData, Map.of());

        // 路由聚合出的 tenant/aggId 是其中任意一行（此处取 tenant=1/D1），但补列应无关租户
        ProjectionWriteResult result = writer.write(1L, "D1", snapshot, null, 1L, 0);
        assertThat(result.isApplied()).isTrue();

        // 两行都被 fulfillment_no='F1' 命中
        String tenant1Name = jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class);
        String tenant2Name = jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=2 AND delivery_order_no='D2'", String.class);
        assertThat(tenant1Name).isEqualTo("new");
        assertThat(tenant2Name).isEqualTo("new");
    }

    @Test
    @DisplayName("带租户 SUPPORT 源表（hasTenantColumn=true）不设置定位标记：语义回归——仍按 tenant+聚合键 定位")
    void tenantfulSupportPatchStillUsesTenantLocator() {
        // 该场景验证默认（有租户）绑定不触发新路径：构造无定位标记的快照，写入仅命中路由行
        compileProjectionTenantful();

        jdbcTemplate.update("INSERT INTO order_query (tenant_id, delivery_order_no, fulfillment_no, store_name) "
                + "VALUES (1, 'D1', 'F1', 'old')");
        jdbcTemplate.update("INSERT INTO order_query (tenant_id, delivery_order_no, fulfillment_no, store_name) "
                + "VALUES (2, 'D2', 'F1', 'old')");

        Map<String, Object> supportData = new LinkedHashMap<>();
        supportData.put("store_name", "new");
        supportData.put(SnapshotNode.SUPPORT_PATCH_MARKER, true);
        // 注意：无 SUPPORT_PATCH_LOCATOR 标记 → Writer 走兼容的 tenant+aggId 定位
        SnapshotNode snapshot = new SnapshotNode(supportData, Map.of());

        ProjectionWriteResult result = writer.write(1L, "D1", snapshot, null, 1L, 0);
        assertThat(result.isApplied()).isTrue();

        // 仅路由行（tenant=1/D1）被更新；tenant=2/D2 行不变（租户作用域隔离）
        String tenant1Name = jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=1 AND delivery_order_no='D1'", String.class);
        String tenant2Name = jdbcTemplate.queryForObject(
                "SELECT store_name FROM order_query WHERE tenant_id=2 AND delivery_order_no='D2'", String.class);
        assertThat(tenant1Name).isEqualTo("new");
        assertThat(tenant2Name).isEqualTo("old");
    }

    // ─── 投影装配 ───

    private void compileProjection() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION)
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "delivery_order", source -> source.key(ORDER_NO).tenantColumn(TENANT))
                        .support(null, "store_ext", source -> source
                                .key(FULFILLMENT_NO).noTenantColumn()
                                .parentKey(FULFILLMENT_NO)))
                .build();
        compile(projection);
    }

    private void compileProjectionTenantful() {
        ProjectionDefinition projection = ProjectionDefinition.builder(PROJECTION + "-tf")
                .target(null, "order_query", root -> root
                        .uniqueKeyColumns(ORDER_NO)
                        .base(null, "delivery_order", source -> source.key(ORDER_NO).tenantColumn(TENANT))
                        .support(null, "store_ext", source -> source
                                .key(FULFILLMENT_NO).tenantColumn(TENANT)
                                .parentKey(FULFILLMENT_NO)))
                .build();
        compile(projection);
    }

    private void compile(ProjectionDefinition projection) {
        JdbcProjectionPlan plan = introspection.introspectAndValidate(projection.toGraph());
        writer = new AggregateJdbcQueryWriter(plan, jdbcTemplate, transactionTemplate);
        fallbackLoader = new AggregateJdbcSnapshotLoader(plan, jdbcTemplate, transactionTemplate, null, null);
    }

    // ─── 数据准备 ───

    private void seedSource() {
        jdbcTemplate.update("INSERT INTO delivery_order (id, tenant_id, delivery_order_no, fulfillment_no, status) "
                + "VALUES (101, 1, 'D1', 'F1', 1)");
        jdbcTemplate.update("INSERT INTO store_ext (fulfillment_no, tenant_id, store_name) VALUES ('F1', 1, '门店F1')");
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
            // 无租户列：履约级扩展表，按 fulfillment_no 关联（tenant_id 仅为兼容 hasTenantColumn=true 校验）
            stmt.execute("CREATE TABLE store_ext ("
                    + "fulfillment_no VARCHAR(64) NOT NULL PRIMARY KEY,"
                    + "tenant_id BIGINT,"
                    + "store_name VARCHAR(64))");
            // 读表：包含 fulfillment_no 列（现实 oms_fulfillment_delivery_order 含该列）
            stmt.execute("CREATE TABLE order_query ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "delivery_order_no VARCHAR(64) NOT NULL,"
                    + "fulfillment_no VARCHAR(64) NOT NULL,"
                    + "store_name VARCHAR(64),"
                    + "applied_owner_version BIGINT,"
                    + "applied_revision BIGINT,"
                    + "applied_writer_epoch INT,"
                    + "UNIQUE(tenant_id, delivery_order_no))");
        }
    }
}
