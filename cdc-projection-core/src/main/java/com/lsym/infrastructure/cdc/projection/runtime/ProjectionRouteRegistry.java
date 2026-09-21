package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 投影路由索引，启动期由 {@link ProjectionDescriptor} 清单构建的不可变索引。
 *
 * <p>索引方向为「源表 -&gt; 有序路由列表」，供 {@link CdcRouteEngine} 在每条行变更事件
 * 到达时做 O(1) 表级查找并 fan-out 到多个投影。构建后内部结构不可变，
 * 可安全在多线程下并发读取。</p>
 *
 * <p>构建规则：</p>
 * <ul>
 *     <li>入参列表、单个描述符、描述符的投影编码或源表清单为空时整条跳过，不抛异常；</li>
 *     <li>源表名统一按去空格后的小写形式作为索引键，查找时同样归一化，避免大小写差异漏路由；</li>
 *     <li>带 schema 的源绑定通过 {@link ProjectionDescriptor#qualifiedSourceTables()} 精确索引；
 *         非空 schema 命中失败时只回退 bare-only 描述符，避免跨 schema 串路由；</li>
 *     <li>同一源表下的路由顺序与描述符清单声明顺序一致，保证登记顺序可预期。</li>
 * </ul>
 *
 * @author lsym
 */
public final class ProjectionRouteRegistry {

    /**
     * schema.table（归一化后） -&gt; 有序路由列表，精确命中专用。
     */
    private final Map<String, List<ProjectionRoute>> routesByQualifiedTable;

    /**
     * 裸表名（归一化后） -&gt; 有序路由列表，兼容旧描述符与 schema 为空事件。
     */
    private final Map<String, List<ProjectionRoute>> routesByBareTable;

    /**
     * 仅由裸表声明构成的回退索引，用于 schema 非空但未命中精确键时的安全兜底。
     */
    private final Map<String, List<ProjectionRoute>> legacyRoutesByBareTable;

    /**
     * 全部已注册的投影编码（归一化后，去重保序）
     */
    private final Set<String> projectionCodes;

    /**
     * 按描述符清单构建路由索引。
     *
     * @param descriptors 投影描述符清单，可为 null 或含 null 元素（自动忽略）
     */
    public ProjectionRouteRegistry(List<ProjectionDescriptor> descriptors) {
        Map<String, List<ProjectionRoute>> qualifiedMutable = new LinkedHashMap<>();
        Map<String, List<ProjectionRoute>> bareMutable = new LinkedHashMap<>();
        Map<String, List<ProjectionRoute>> legacyBareMutable = new LinkedHashMap<>();
        Set<String> codes = new LinkedHashSet<>();
        if (descriptors != null) {
            for (ProjectionDescriptor descriptor : descriptors) {
                appendDescriptor(qualifiedMutable, bareMutable, legacyBareMutable, codes, descriptor);
            }
        }
        Map<String, List<ProjectionRoute>> qualifiedImmutable = new LinkedHashMap<>(qualifiedMutable.size());
        for (Map.Entry<String, List<ProjectionRoute>> entry : qualifiedMutable.entrySet()) {
            qualifiedImmutable.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
        }
        Map<String, List<ProjectionRoute>> bareImmutable = new LinkedHashMap<>(bareMutable.size());
        for (Map.Entry<String, List<ProjectionRoute>> entry : bareMutable.entrySet()) {
            bareImmutable.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
        }
        Map<String, List<ProjectionRoute>> legacyBareImmutable = new LinkedHashMap<>(legacyBareMutable.size());
        for (Map.Entry<String, List<ProjectionRoute>> entry : legacyBareMutable.entrySet()) {
            legacyBareImmutable.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
        }
        this.routesByQualifiedTable = Collections.unmodifiableMap(qualifiedImmutable);
        this.routesByBareTable = Collections.unmodifiableMap(bareImmutable);
        this.legacyRoutesByBareTable = Collections.unmodifiableMap(legacyBareImmutable);
        this.projectionCodes = Collections.unmodifiableSet(codes);
    }

    /**
     * 构建空索引，用于消费方未声明任何投影的场景。
     *
     * @return 空路由索引
     */
    public static ProjectionRouteRegistry empty() {
        return new ProjectionRouteRegistry(Collections.<ProjectionDescriptor>emptyList());
    }

    /**
     * 按 schema.table 精确查询路由。
     *
     * <p>schema 非空时先查 {@code schema.table} 精确键；精确命中则直接返回，
     * 不与裸表路由合并。只有精确键缺失时，才回退到旧式裸表路由；且回退仅限
     * 裸表声明构成的兼容索引，避免把另一个 schema 的同名表串进来。</p>
     *
     * @param schemaName 源 schema，可空；空值表示只按裸表查找
     * @param tableName 源表名，可空；内部按去空格小写归一化匹配
     * @return 有序路由列表；无命中或入参为空时返回空列表，永不返回 null
     */
    public List<ProjectionRoute> routesFor(String schemaName, String tableName) {
        String tableKey = normalize(tableName);
        if (tableKey == null) {
            return Collections.emptyList();
        }
        String schemaKey = normalize(schemaName);
        if (schemaKey != null) {
            List<ProjectionRoute> routes = routesByQualifiedTable.get(qualifiedKey(schemaKey, tableKey));
            if (routes != null) {
                return routes;
            }
            List<ProjectionRoute> legacyRoutes = legacyRoutesByBareTable.get(tableKey);
            return legacyRoutes == null ? Collections.<ProjectionRoute>emptyList() : legacyRoutes;
        }
        List<ProjectionRoute> routes = routesByBareTable.get(tableKey);
        return routes == null ? Collections.<ProjectionRoute>emptyList() : routes;
    }

    /**
     * 查询某源表命中的路由列表。
     *
     * @param tableName 源表名，可空；内部按去空格小写归一化匹配
     * @return 有序路由列表；无命中或入参为空时返回空列表，永不返回 null
     */
    public List<ProjectionRoute> routesFor(String tableName) {
        return routesFor(null, tableName);
    }

    /**
     * 判断某源表是否被任一投影订阅。
     *
     * @param tableName 源表名，可空
     * @return true 表示存在订阅该表的投影
     */
    public boolean containsTable(String tableName) {
        return !routesFor(tableName).isEmpty();
    }

    /**
     * 返回全部被订阅的源表名集合（归一化后的不可变视图），用于订阅白名单校验与观测。
     *
     * @return 源表名集合
     */
    public Set<String> sourceTables() {
        Set<String> tables = new LinkedHashSet<>(routesByQualifiedTable.keySet());
        tables.addAll(routesByBareTable.keySet());
        return Collections.unmodifiableSet(tables);
    }

    /**
     * 返回索引内路由总数（同一投影订阅 N 张表计为 N 条）。
     *
     * @return 路由条数
     */
    public int routeCount() {
        Map<ProjectionRoute, Set<String>> tablesByRoute = new LinkedHashMap<>();
        for (Map.Entry<String, List<ProjectionRoute>> entry : routesByQualifiedTable.entrySet()) {
            appendRouteTables(tablesByRoute, bareTable(entry.getKey()), entry.getValue());
        }
        for (Map.Entry<String, List<ProjectionRoute>> entry : routesByBareTable.entrySet()) {
            appendRouteTables(tablesByRoute, entry.getKey(), entry.getValue());
        }
        int total = 0;
        for (Set<String> tables : tablesByRoute.values()) {
            total += tables.size();
        }
        return total;
    }

    /**
     * 返回全部已注册投影编码（去重保序）。
     *
     * @return 不可修改的投影编码集合
     */
    public Set<String> projectionCodes() {
        return projectionCodes;
    }

    /**
     * 将单个描述符的源表清单展开写入可变索引，并收集投影编码。
     *
     * @return 归一化后的投影编码；描述符非法时返回 null
     */
    private static String appendDescriptor(Map<String, List<ProjectionRoute>> qualifiedTarget,
                                           Map<String, List<ProjectionRoute>> bareTarget,
                                           Map<String, List<ProjectionRoute>> legacyBareTarget,
                                           Set<String> codes,
                                           ProjectionDescriptor descriptor) {
        if (descriptor == null) {
            return null;
        }
        String projectionCode = normalizeCode(descriptor.projectionCode());
        if (projectionCode == null) {
            return null;
        }
        codes.add(projectionCode);
        Set<String> sourceTables = descriptor.sourceTables();
        if (sourceTables == null || sourceTables.isEmpty()) {
            return projectionCode;
        }
        ProjectionRoute route = new ProjectionRoute(projectionCode, descriptor);
        Set<String> qualifiedTables = normalizeQualifiedTables(descriptor.qualifiedSourceTables());
        Set<String> qualifiedBareTables = new LinkedHashSet<>(qualifiedTables.size());
        for (String qualifiedTable : qualifiedTables) {
            addRoute(qualifiedTarget, qualifiedTable, route);
            qualifiedBareTables.add(bareTable(qualifiedTable));
        }
        for (String sourceTable : sourceTables) {
            String key = normalize(sourceTable);
            if (key == null || key.indexOf('.') >= 0) {
                continue;
            }
            addRoute(bareTarget, key, route);
            if (!qualifiedBareTables.contains(key)) {
                addRoute(legacyBareTarget, key, route);
            }
        }
        return projectionCode;
    }

    private static Set<String> normalizeQualifiedTables(Set<String> sourceTables) {
        if (sourceTables == null || sourceTables.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> qualifiedTables = new LinkedHashSet<>();
        for (String sourceTable : sourceTables) {
            String key = normalize(sourceTable);
            if (key != null && key.indexOf('.') > 0) {
                qualifiedTables.add(key);
            }
        }
        return qualifiedTables;
    }

    private static void addRoute(Map<String, List<ProjectionRoute>> target, String key, ProjectionRoute route) {
        List<ProjectionRoute> routes = target.get(key);
        if (routes == null) {
            routes = new ArrayList<>(2);
            target.put(key, routes);
        }
        routes.add(route);
    }

    private static void appendRouteTables(Map<ProjectionRoute, Set<String>> tablesByRoute,
                                          String tableName,
                                          List<ProjectionRoute> routes) {
        for (ProjectionRoute route : routes) {
            tablesByRoute.computeIfAbsent(route, ignored -> new LinkedHashSet<>()).add(tableName);
        }
    }

    private static String qualifiedKey(String schemaName, String tableName) {
        return schemaName + '.' + tableName;
    }

    private static String bareTable(String qualifiedTable) {
        return qualifiedTable.substring(qualifiedTable.lastIndexOf('.') + 1);
    }

    /**
     * 归一化源表名：去除首尾空格并转小写。
     *
     * @param value 原始值，可空
     * @return 归一化结果，空白输入返回 null
     */
    private static String normalize(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed.toLowerCase(java.util.Locale.ROOT);
    }

    /**
     * 归一化投影编码：仅去除首尾空格，保留大小写（编码是唯一键的一部分）。
     *
     * @param value 原始值，可空
     * @return 归一化结果，空白输入返回 null
     */
    private static String normalizeCode(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    /**
     * 单条投影路由，绑定投影编码与其描述符。
     *
     * <p>不可变值对象，可在多线程环境下共享。</p>
     *
     * @author lsym
     */
    public static final class ProjectionRoute {

        /**
         * 投影编码
         */
        private final String projectionCode;

        /**
         * 投影描述符
         */
        private final ProjectionDescriptor descriptor;

        /**
         * 构造路由。
         *
         * @param projectionCode 投影编码，非空
         * @param descriptor     投影描述符，非空
         */
        ProjectionRoute(String projectionCode, ProjectionDescriptor descriptor) {
            this.projectionCode = projectionCode;
            this.descriptor = descriptor;
        }

        /**
         * 投影编码。
         *
         * @return 投影编码
         */
        public String projectionCode() {
            return projectionCode;
        }

        /**
         * 投影描述符。
         *
         * @return 投影描述符
         */
        public ProjectionDescriptor descriptor() {
            return descriptor;
        }

        @Override
        public String toString() {
            return "ProjectionRoute(projectionCode=" + projectionCode + ")";
        }
    }
}
