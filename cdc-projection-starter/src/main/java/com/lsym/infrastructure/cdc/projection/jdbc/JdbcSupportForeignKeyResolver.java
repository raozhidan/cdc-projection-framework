package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.SupportForeignKeyResolver;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentHit;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentLookup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 基于源库回读的 SUPPORT 关联列值 → 父行（根聚合键 + 真实租户）反查实现。
 *
 * <p>按 {@link SupportParentLookup} 查父表（根 BASE 源表）：
 * {@code SELECT <rootAggregateKeyColumn>[, <tenantColumn>] FROM <parentTable>
 * WHERE <parentForeignKeyColumn> = ?}，一次取回根聚合键列与（父表有租户列时的）真实租户。
 * 一个关联列值可能命中多个父行（1:N），全部命中行各生成一个 {@link SupportParentHit}，
 * 交由路由引擎扇出登记。</p>
 *
 * <p><b>定位前提</b>：父表关联列须能定位父行（1:1 或 1:N 均可，与 {@code parentKey} 前提一致），
 * 反查不附加租户谓词——无租户列的共享/履约级扩展表本就无法按租户过滤，
 * 与 {@link SourceRowQuery#withTenantPredicate} 的收敛口径一致。</p>
 *
 * <p><b>数据源</b>：经 {@link DataSourceResolver#resolve(String)} 按投影解析源库连接，
 * 每个投影缓存一个 {@link JdbcTemplate}。数据源不可用等底层异常按契约向上抛出，
 * 由路由/登记链路重试并最终转 MQ 重投，不静默丢事件。</p>
 *
 * @author lsym
 */
public class JdbcSupportForeignKeyResolver implements SupportForeignKeyResolver {

    private static final Logger log = LoggerFactory.getLogger(JdbcSupportForeignKeyResolver.class);

    /**
     * 业务数据源解析器，非空
     */
    private final DataSourceResolver dataSourceResolver;

    /**
     * 投影编码 → 源库 JdbcTemplate 缓存
     */
    private final ConcurrentMap<String, JdbcTemplate> templates = new ConcurrentHashMap<>();

    /**
     * 构造源库反查实现。
     *
     * @param dataSourceResolver 业务数据源解析器，非空
     */
    public JdbcSupportForeignKeyResolver(DataSourceResolver dataSourceResolver) {
        if (dataSourceResolver == null) {
            throw new IllegalArgumentException("DataSourceResolver 不能为空");
        }
        this.dataSourceResolver = dataSourceResolver;
    }

    @Override
    public List<SupportParentHit> resolveParents(String projectionCode, SupportParentLookup lookup,
                                                 String foreignKeyValue) {
        if (lookup == null || foreignKeyValue == null || foreignKeyValue.isBlank()) {
            return List.of();
        }
        JdbcTemplate template = template(projectionCode);
        String tenantColumn = lookup.tenantColumn();
        boolean withTenant = tenantColumn != null && !tenantColumn.isBlank();
        String sql = "SELECT " + lookup.rootAggregateKeyColumn()
                + (withTenant ? ", " + tenantColumn : "")
                + " FROM " + lookup.parentTable()
                + " WHERE " + lookup.parentForeignKeyColumn() + " = ?";
        List<Map<String, Object>> rows = template.queryForList(sql, foreignKeyValue);
        if (rows.isEmpty()) {
            log.warn( "SUPPORT 外键反查父表未命中, projectionCode={}, parentTable={}, foreignKeyCol={}, foreignKeyValue={}",
                    projectionCode, lookup.parentTable(), lookup.parentForeignKeyColumn(), foreignKeyValue);
            return List.of();
        }
        List<SupportParentHit> hits = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            String rootId = readString(row, lookup.rootAggregateKeyColumn());
            if (rootId == null || rootId.isBlank()) {
                continue;
            }
            Long tenantId = withTenant ? toLong(row.get(tenantColumn)) : null;
            hits.add(new SupportParentHit(rootId.trim(), tenantId));
        }
        return hits;
    }

    private static String readString(Map<String, Object> row, String column) {
        Object value = row.get(column);
        if (value == null) {
            // 列名大小写不一致时兜底按忽略大小写查找
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(column)) {
                    value = entry.getValue();
                    break;
                }
            }
        }
        return value == null ? null : value.toString().trim();
    }

    private static Long toLong(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        String text = value.toString().trim();
        if (text.isEmpty()) {
            return null;
        }
        try {
            return Long.valueOf(text);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private JdbcTemplate template(String projectionCode) {
        return templates.computeIfAbsent(projectionCode,
                code -> new JdbcTemplate(dataSourceResolver.resolve(code)));
    }
}
