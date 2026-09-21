package com.lsym.infrastructure.cdc.projection.jdbc.transform;

import com.lsym.infrastructure.cdc.projection.jdbc.SqlIdentifiers;
import com.lsym.infrastructure.cdc.projection.mapping.transform.FieldTransform;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformConfig;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformContext;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 聚合计算转换器：从行读表聚合查询（COUNT、SUM、AVG 等）。
 *
 * <p>配置示例：</p>
 * <pre>
 * transform:
 *   type: aggregate
 *   function: "COUNT(*)"
 *   source-query-table: oms_order_query.oms_order_line_forward_query
 *   source-foreign-key-column: order_no
 * </pre>
 *
 * @author lsym
 */
@Slf4j
public class AggregateTransform implements FieldTransform {

    private final JdbcTemplate jdbcTemplate;

    public AggregateTransform(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public String type() { return "aggregate"; }

    @Override
    public Object apply(Object input, TransformConfig config, TransformContext ctx) {
        String function = config.getString("function");
        String sourceTable = config.getString("source-query-table");
        String foreignKeyColumn = config.getString("source-foreign-key-column");
        String tenantColumn = config.getString("source-tenant-column", "tenant_id");

        if (function == null || sourceTable == null || foreignKeyColumn == null) {
            log.warn( "aggregate 转换配置不完整, function={}, sourceTable={}, foreignKey={}",
                    function, sourceTable, foreignKeyColumn);
            return input;
        }

        // 聚合函数片段与标识符直接内插进 SQL 文本，必须先过白名单校验防注入
        try {
            SqlIdentifiers.requireSafeAggregateFunction(function);
            SqlIdentifiers.requireSafe(sourceTable);
            SqlIdentifiers.requireSafe(tenantColumn);
            SqlIdentifiers.requireSafe(foreignKeyColumn);
        } catch (IllegalArgumentException e) {
            log.warn( "aggregate 转换配置不安全已跳过, reason={}", e.getMessage());
            return input;
        }

        String sql = "SELECT COALESCE(" + function + ", 0) FROM " + sourceTable
                + " WHERE " + tenantColumn + " = ? AND " + foreignKeyColumn + " = ?";

        try {
            Object result = jdbcTemplate.queryForObject(sql, Object.class,
                    ctx.tenantId(), ctx.aggregateId());
            return result;
        } catch (Exception e) {
            log.warn( "aggregate 转换查询失败, sql={}, error={}", sql, e.getMessage());
            return input;
        }
    }

    /**
     * 注册 aggregate 转换器（需要 JdbcTemplate 实例，由 starter 自动装配调用）。
     */
    public static void register(JdbcTemplate jdbcTemplate) {
        TransformRegistry.register(new AggregateTransform(jdbcTemplate));
    }
}
