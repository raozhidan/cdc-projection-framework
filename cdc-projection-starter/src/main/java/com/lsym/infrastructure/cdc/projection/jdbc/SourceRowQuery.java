package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 源库回读查询构造器：按源绑定的 {@code hasTenantColumn} 声明决定是否携带租户谓词。
 *
 * <p><b>背景</b>：历史实现无条件按 {@code TargetNode.tenantColumn()} 在源库回读 SQL 中
 * 拼接 {@code tenant_id = ?}，共享表/配置表/参照表这类「源表无租户列」的绑定一回读就
 * 抛 {@code bad SQL grammar}。而 {@code hasTenantColumn=false} 此前只作用于路由期的
 * 租户解析（{@code CdcRouteEngine#resolveTenantId} 直接落到默认租户 0L），
 * 完全不参与 SQL 拼接——两者是正交维度，配置前者不会自动关闭后者。</p>
 *
 * <p><b>收敛点</b>：本类把「是否拼接租户谓词」的决策收在一处——源绑定声明无租户列、
 * 或目标节点未声明租户列名时，仅按业务键定位，不拼租户谓词。</p>
 *
 * <p><b>作用域</b>：仅影响<b>源库</b>回读（SELECT）。读表（目标库）一侧不受影响，
 * 仍按 {@code TargetNode.tenantColumn()} 写入租户列，值为路由解析出的租户
 * （无租户列源表为默认租户 0L）。</p>
 *
 * <p><b>使用前提</b>：省略租户谓词后，行仅由业务键定位，业务键必须全局唯一，
 * 否则会命中多行甚至跨租户串数据。</p>
 *
 * @author lsym
 */
final class SourceRowQuery {

    private SourceRowQuery() {
    }

    /**
     * 本源绑定回读时是否需要拼接租户谓词。
     *
     * @param source       源绑定（BASE 或 SUPPORT）
     * @param tenantColumn 目标节点声明的租户列名，为空表示不按租户过滤
     * @return 需要拼接返回 true
     */
    static boolean withTenantPredicate(SourceBinding source, String tenantColumn) {
        return source.hasTenantColumn()
                && tenantColumn != null
                && !tenantColumn.isBlank();
    }

    /**
     * 构造源库回读 SQL。
     *
     * @param source       源绑定（BASE 或 SUPPORT）
     * @param tenantColumn 目标节点声明的租户列名
     * @param keys         业务键（列名 → 值），保持插入顺序；为 null 或空表示仅按租户定位
     * @return {@code SELECT * FROM <源表> WHERE ...}
     */
    static String buildSql(SourceBinding source, String tenantColumn, Map<String, Object> keys) {
        StringBuilder sql = new StringBuilder("SELECT * FROM ").append(source.qualifiedName());
        boolean hasWhere = false;
        if (withTenantPredicate(source, tenantColumn)) {
            sql.append(" WHERE ").append(tenantColumn).append(" = ?");
            hasWhere = true;
        }
        if (keys != null) {
            for (String col : keys.keySet()) {
                if (col == null || col.isBlank()) {
                    continue;
                }
                sql.append(hasWhere ? " AND " : " WHERE ").append(col).append(" = ?");
                hasWhere = true;
            }
        }
        return sql.toString();
    }

    /**
     * 构造与 {@link #buildSql} 严格对应的参数：租户标识在前，业务键值按列顺序在后。
     */
    static Object[] buildArgs(SourceBinding source, String tenantColumn,
                              Long tenantId, Map<String, Object> keys) {
        List<Object> args = new ArrayList<>();
        if (withTenantPredicate(source, tenantColumn)) {
            args.add(tenantId);
        }
        if (keys != null) {
            for (Object value : keys.values()) {
                args.add(value);
            }
        }
        return args.toArray();
    }

    /**
     * 执行源库回读。
     *
     * @param sourceJdbcTemplate 源库模板
     * @param source             源绑定（BASE 或 SUPPORT）
     * @param tenantColumn       目标节点声明的租户列名
     * @param tenantId           租户标识，无租户谓词时不作为参数
     * @param keys               业务键（列名 → 值），保持插入顺序
     * @return 命中行清单，无命中返回空列表
     */
    static List<Map<String, Object>> query(JdbcTemplate sourceJdbcTemplate, SourceBinding source,
                                           String tenantColumn, Long tenantId,
                                           Map<String, Object> keys) {
        return sourceJdbcTemplate.queryForList(
                buildSql(source, tenantColumn, keys),
                buildArgs(source, tenantColumn, tenantId, keys));
    }

    /**
     * 便捷构造单个业务键（列名 → 值）的有序映射。
     */
    static Map<String, Object> keysOf(String column, Object value) {
        Map<String, Object> keys = new LinkedHashMap<>();
        keys.put(column, value);
        return keys;
    }
}
