package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DdlIntrospectionService#validatePlan} 回归测试。
 *
 * <p>缺陷：{@code validatePlan} 用 {@code rule.sourceBinding()}（源绑定<b>表名</b>，如 {@code orders_ext}）
 * 去查以 {@code binding.bindingId()}（复合 ID {@code schema.table#ROLE#joinKeys}）为 key 的
 * {@code node.sourceSchemas()}，二者口径不匹配，导致任何带 {@code .binding(...)} 的列规则都会被误报
 * “CDC 投影源绑定不存在”而无法通过校验。</p>
 *
 * <p>修复：先按表名在 {@code node.target().sourceBindings()} 中解析出对应的 {@link com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding}，
 * 再用其 {@code bindingId()} 回查 schema。</p>
 *
 * @author lsym
 */
class DdlIntrospectionServiceValidatePlanTest {

    private static final String PROJECTION = "validate-plan-binding-key";

    private JdbcTemplate jdbcTemplate;
    private DdlIntrospectionService introspection;

    @BeforeEach
    void setUp() {
        DataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:validate-plan-binding-key;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbcTemplate = new JdbcTemplate(dataSource);
        createTables();
        introspection = new DdlIntrospectionService(new JdbcTableSchemaReader(jdbcTemplate));
    }

    @Test
    @DisplayName("回归：列规则按表名绑定 support 源，validatePlan 应能解析到源 schema 而非误报源绑定不存在")
    void resolvesSourceBindingByTableName() {
        ProjectionGraph graph = ProjectionDefinition.builder(PROJECTION)
                .target(null, "orders_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .base(null, "orders", source -> source.key("order_no").tenantColumn("tenant_id"))
                        .support(null, "orders_ext", source -> source.key("order_no").tenantColumn("tenant_id"))
                        .column("status_text", column -> column.from("status").binding("orders_ext")))
                .build()
                .toGraph();

        JdbcProjectionPlan plan = introspection.introspectAndValidate(graph);

        assertThat(plan).isNotNull();
        assertThat(plan.projectionCode()).isEqualTo(PROJECTION);
        // 关键断言：列规则 sourceBinding=orders_ext（表名）被正确解析为 support 源 schema
        assertThat(plan.root().columnRules()).anyMatch(rule ->
                "orders_ext".equals(rule.sourceBinding())
                        && rule.sourceColumn() != null
                        && plan.root().sourceSchemas().values().stream()
                        .anyMatch(schema -> schema.findColumn(rule.sourceColumn()) != null));
    }

    /**
     * 说明：非法绑定（{@code .binding()} 指向不存在的源表）由 DSL 层的
     * {@code IrValidator} 在 {@code ProjectionDefinition.build()} 时即抛出
     * “声明的源绑定不存在”，是权威守卫；{@code validatePlan} 内的同名判断属于防御性兜底，
     * 因此本回归只覆盖「合法表名绑定必须被正确解析」这一修复点。
     */
    private void createTables() {
        try (Connection conn = jdbcTemplate.getDataSource().getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            stmt.execute("CREATE TABLE orders ("
                    + "tenant_id BIGINT NOT NULL, order_no VARCHAR(64) NOT NULL, status VARCHAR(32))");
            stmt.execute("CREATE TABLE orders_ext ("
                    + "tenant_id BIGINT NOT NULL, order_no VARCHAR(64) NOT NULL, status VARCHAR(32))");
            stmt.execute("CREATE TABLE orders_query ("
                    + "tenant_id BIGINT NOT NULL, order_no VARCHAR(64) NOT NULL, status_text VARCHAR(32))");
        } catch (Exception e) {
            throw new IllegalStateException("初始化 H2 表失败", e);
        }
    }
}
