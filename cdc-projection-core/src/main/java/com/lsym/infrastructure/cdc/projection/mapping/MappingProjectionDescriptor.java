package com.lsym.infrastructure.cdc.projection.mapping;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentLookup;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 图驱动的投影描述符，从 {@link ProjectionGraph} 派生全部 SPI 方法。
 *
 * <p>由 ProjectionDefinition 自动装配合成此 Bean，无需手写
 * {@link ProjectionDescriptor} 实现类。</p>
 *
 * <p>聚合投影中，行表/扩展表的外键列名可能与头表聚合键列名不同，
 * {@link #aggregateKeyColumnFor(String)} 按事件源表返回对应的聚合根定位列；
 * 行表无版本列时 {@link #versionColumnFor(String)} 返回 null，
 * 路由引擎将 requestedVersion 兜底为 0，由 Worker 按头表实际版本追赶。</p>
 *
 * @author lsym
 */
public class MappingProjectionDescriptor implements ProjectionDescriptor {

    private final ProjectionGraph graph;

    /**
     * 源表名（小写）→ 聚合根定位列名。
     * 每个源绑定取其自身的末位 joinKey（外键列）：头表 base 即聚合键，行表/扩展表
     * （含 SUPPORT）取其各自外键。SUPPORT 外键与根聚合键不同名时（如履约单号关联
     * 发货单号），必须以绑定自身外键为准，否则路由按根聚合键取值会得到空，事件被丢弃。
     */
    private final Map<String, String> aggregateKeyColumnByTable;

    /**
     * 源表名（小写）→ 版本列名。头表取 sourceVersionColumn，行表/扩展表为 null（无版本列）。
     */
    private final Map<String, String> versionColumnByTable;

    /**
     * 无租户列源表集合（裸表名与 {@code schema.table} 全名混合，小写）。
     * 由源绑定 {@code hasTenantColumn=false} 声明推导，路由引擎命中即跳过租户列校验。
     */
    private final Set<String> tenantlessSourceTables;

    /**
     * 根级 SUPPORT 源表（小写）→ 「外键 → 根聚合键」反查元数据。
     * 仅对声明了 {@code joinTargetKeys} 的根级 SUPPORT 绑定构建（父表关联列与
     * 根聚合键不同名，SUPPORT 自身变更事件需要反查才能定位根聚合）。
     * 子级 SUPPORT 与父行 1:N，反查存在歧义，不构建。
     */
    private final Map<String, SupportParentLookup> supportParentLookup;

    /**
     * 构造 IR 驱动的投影描述符。
     *
     * @param graph 已校验的投影图
     */
    public MappingProjectionDescriptor(ProjectionGraph graph) {
        if (graph == null) {
            throw new IllegalArgumentException("投影图不能为空");
        }
        this.graph = graph;
        this.aggregateKeyColumnByTable = buildAggregateKeyColumnMap(graph);
        this.versionColumnByTable = buildVersionColumnMap(graph);
        this.tenantlessSourceTables = buildTenantlessSourceTables(graph);
        this.supportParentLookup = buildSupportParentLookup(graph);
    }

    @Override
    public String projectionCode() {
        return graph.projectionCode();
    }

    @Override
    public Set<String> sourceTables() {
        Set<String> tables = new LinkedHashSet<>();
        collectSourceTables(List.of(graph.rootTarget()), tables);
        return Collections.unmodifiableSet(tables);
    }

    @Override
    public Set<String> qualifiedSourceTables() {
        Set<String> tables = new LinkedHashSet<>();
        collectQualifiedSourceTables(List.of(graph.rootTarget()), tables);
        return Collections.unmodifiableSet(tables);
    }

    @Override
    public String aggregateKeyColumn() {
        return graph.rootTarget().baseBinding().joinColumn();
    }

    @Override
    public String aggregateKeyColumnFor(String sourceTable) {
        if (sourceTable == null) {
            return aggregateKeyColumn();
        }
        String column = aggregateKeyColumnByTable.get(sourceTable.trim().toLowerCase());
        return column != null ? column : aggregateKeyColumn();
    }

    @Override
    public String versionColumn() {
        return graph.rootTarget().versionColumn();
    }

    @Override
    public String versionColumnFor(String sourceTable) {
        if (sourceTable == null) {
            return versionColumn();
        }
        String key = sourceTable.trim().toLowerCase();
        if (versionColumnByTable.containsKey(key)) {
            return versionColumnByTable.get(key);
        }
        return versionColumn();
    }

    @Override
    public String tenantColumn() {
        return graph.rootTarget().tenantColumn();
    }

    @Override
    public Set<String> tenantlessSourceTables() {
        return Collections.unmodifiableSet(tenantlessSourceTables);
    }

    @Override
    public SupportParentLookup supportParentLookupFor(String sourceTable, String schema) {
        if (sourceTable == null || supportParentLookup.isEmpty()) {
            return null;
        }
        String bare = sourceTable.trim().toLowerCase();
        if (schema != null && !schema.trim().isEmpty()) {
            SupportParentLookup qualified = supportParentLookup
                    .get((schema.trim() + "." + sourceTable.trim()).toLowerCase());
            if (qualified != null) {
                return qualified;
            }
        }
        int dot = bare.lastIndexOf('.');
        if (dot > 0 && dot < bare.length() - 1) {
            bare = bare.substring(dot + 1);
        }
        return supportParentLookup.get(bare);
    }

    @Override
    public String queryTable() {
        return graph.rootTarget().table();
    }

    @Override
    public Set<String> queryUniqueKeys() {
        return new LinkedHashSet<>(graph.rootTarget().uniqueKeyColumns());
    }

    @Override
    public String driver() {
        String d = graph.driver();
        return d == null || d.isBlank() ? "CDC" : d;
    }

    private static Map<String, String> buildAggregateKeyColumnMap(ProjectionGraph graph) {
        Map<String, String> map = new LinkedHashMap<>();
        collectAggregateKeys(List.of(graph.rootTarget()), map);
        return Collections.unmodifiableMap(map);
    }

    private static Map<String, String> buildVersionColumnMap(ProjectionGraph graph) {
        Map<String, String> map = new LinkedHashMap<>();
        collectVersions(List.of(graph.rootTarget()), map);
        return Collections.unmodifiableMap(map);
    }

    private static Set<String> buildTenantlessSourceTables(ProjectionGraph graph) {
        Set<String> tables = new LinkedHashSet<>();
        collectTenantless(List.of(graph.rootTarget()), tables);
        return Collections.unmodifiableSet(tables);
    }

    /**
     * 构建根级 SUPPORT「外键 → 根聚合键」反查元数据。
     *
     * <p>仅取根目标的 SUPPORT 绑定、且声明了 {@code parentKey(...)}
     * （{@code parentJoinColumn} 非空）者：反查父表即根 BASE 源表，
     * 读父行在根聚合键列上的值。裸名与 {@code schema.table} 全名双登记，
     * 与源表索引的匹配口径一致。</p>
     */
    private static Map<String, SupportParentLookup> buildSupportParentLookup(ProjectionGraph graph) {
        TargetNode root = graph.rootTarget();
        SourceBinding rootBase = root.baseBinding();
        String rootAggregateKeyColumn = rootBase == null ? null : rootBase.joinColumn();
        String parentTable = rootBase == null ? null : rootBase.qualifiedName();
        Map<String, SupportParentLookup> map = new LinkedHashMap<>();
        if (parentTable == null || rootAggregateKeyColumn == null) {
            return Collections.unmodifiableMap(map);
        }
        for (SourceBinding binding : root.sourceBindings()) {
            if (binding.role() != SourceRole.SUPPORT) {
                continue;
            }
            String parentForeignKeyColumn = binding.parentJoinColumn();
            if (parentForeignKeyColumn == null) {
                // 未声明 parentKey：沿用聚合键值透传模型，外键值即根聚合键值，无需反查
                continue;
            }
            SupportParentLookup lookup = new SupportParentLookup(
                    parentTable, parentForeignKeyColumn, rootAggregateKeyColumn, rootBase.tenantColumn());
            map.put(normalizeTable(binding.table()), lookup);
            if (binding.schema() != null && !binding.schema().isBlank()) {
                map.put(binding.qualifiedName().toLowerCase(), lookup);
            }
        }
        return Collections.unmodifiableMap(map);
    }

    private static void collectSourceTables(List<TargetNode> targets, Set<String> tables) {
        for (TargetNode target : targets) {
            for (SourceBinding binding : target.sourceBindings()) {
                tables.add(binding.qualifiedName());
                tables.add(binding.table());
            }
            collectSourceTables(target.children(), tables);
        }
    }

    private static void collectQualifiedSourceTables(List<TargetNode> targets, Set<String> tables) {
        for (TargetNode target : targets) {
            for (SourceBinding binding : target.sourceBindings()) {
                if (binding.schema() != null && !binding.schema().isBlank()) {
                    tables.add(binding.qualifiedName());
                }
            }
            collectQualifiedSourceTables(target.children(), tables);
        }
    }

    private static void collectAggregateKeys(List<TargetNode> targets, Map<String, String> map) {
        for (TargetNode target : targets) {
            for (SourceBinding binding : target.sourceBindings()) {
                // 每个源绑定取其自身关联列 key(...)，不沿用目标级聚合键。
                // 头表 base 的关联列即聚合键；SUPPORT/子扩展表各自关联列可能不同于根聚合键。
                String key = binding.joinColumn();
                if (key != null) {
                    map.put(normalizeTable(binding.table()), key);
                }
            }
            collectAggregateKeys(target.children(), map);
        }
    }

    private static void collectVersions(List<TargetNode> targets, Map<String, String> map) {
        for (TargetNode target : targets) {
            SourceBinding base = target.baseBinding();
            if (base != null) {
                map.put(normalizeTable(base.table()), target.versionColumn());
            }
            for (SourceBinding binding : target.sourceBindings()) {
                if (binding != base) {
                    map.put(normalizeTable(binding.table()), null);
                }
            }
            collectVersions(target.children(), map);
        }
    }

    private static void collectTenantless(List<TargetNode> targets, Set<String> tables) {
        for (TargetNode target : targets) {
            for (SourceBinding binding : target.sourceBindings()) {
                if (!binding.hasTenantColumn()) {
                    tables.add(normalizeTable(binding.table()));
                    if (binding.schema() != null && !binding.schema().isBlank()) {
                        tables.add(binding.qualifiedName().toLowerCase());
                    }
                }
            }
            collectTenantless(target.children(), tables);
        }
    }

    private static String normalizeTable(String table) {
        return table == null ? null : table.trim().toLowerCase();
    }
}
