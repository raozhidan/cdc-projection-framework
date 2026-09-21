package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRouteRegistry.ProjectionRoute;
import com.lsym.infrastructure.cdc.projection.spi.AggregateIdResolver;
import com.lsym.infrastructure.cdc.projection.spi.DirtyScopeResolver;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.SupportForeignKeyResolver;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentHit;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentLookup;
import com.lsym.infrastructure.cdc.projection.spi.TenantResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * CDC 行变更路由引擎，把一条行变更事件 fan-out 成多条投影任务登记入参。
 *
 * <p>职责边界：只做「路由 + 解析 + 组装」，不写库、不触发扫描，输出交给
 * {@link ProjectionRegistrar} 落库。无状态且线程安全，可被多个消费线程共享。</p>
 *
 * <p>解析优先级：注入的全局 SPI 解析器优先；解析器缺失（null）时退化为
 * 「按描述符声明的列名直接从行镜像取值」的兜底路径。</p>
 *
 * <p>行镜像取值统一遵循 afterImage 优先、beforeImage 兜底（DELETE 只有前镜像）。</p>
 *
 * <p>版本语义：requestedVersion 按描述符声明的版本列（{@link ProjectionDescriptor#versionColumnFor(String)}）
 * 从行镜像读取；描述符声明该源表无版本列（返回 null）或缺列/非法值时取 0L，
 * 表示「本次登记不携带有效 Owner Version」，由 Worker 侧按实际读到的聚合版本追赶，
 * 合并登记时 requestedVersion 取大不会因 0L 覆盖已有更高版本。</p>
 *
 * <p>丢弃语义：</p>
 * <ul>
 *     <li>事件为 null 或表名空白：计数 {@code blank-table} 并告警，返回空列表；</li>
 *     <li>表未被任何投影订阅：静默返回空列表（订阅白名单宽于投影清单属正常态）；</li>
 *     <li>聚合根解析不到：计数 {@code resolve-aggregate} 并告警，跳过该投影，不登记。</li>
 * </ul>
 *
 * @author lsym
 */
public class CdcRouteEngine {

    private static final Logger log = LoggerFactory.getLogger(CdcRouteEngine.class);

    /**
     * 表名空白导致的丢弃原因
     */
    private static final String REASON_BLANK_TABLE = "blank-table";

    /**
     * 聚合根解析失败导致的丢弃原因
     */
    private static final String REASON_RESOLVE_AGGREGATE = "resolve-aggregate";

    /**
     * 租户解析失败导致的丢弃原因
     */
    private static final String REASON_RESOLVE_TENANT = "resolve-tenant";

    /**
     * 租户解析失败时的兜底租户（单租户语义）
     */
    private static final long FALLBACK_TENANT_ID = 0L;

    /**
     * 版本缺失时的兜底版本
     */
    private static final long FALLBACK_VERSION = 0L;

    /**
     * 路由索引，非空
     */
    private final ProjectionRouteRegistry registry;

    /**
     * 全局租户解析器，可空（空则走列名兜底）
     */
    private final TenantResolver tenantResolver;

    /**
     * 全局聚合根解析器，可空（空则走列名兜底）
     */
    private final AggregateIdResolver aggregateIdResolver;

    /**
     * 全局脏范围解析器，可空（空则一律 SCOPE_ALL）
     */
    private final DirtyScopeResolver dirtyScopeResolver;

    /**
     * SUPPORT 外键 → 根聚合键反查器，可空（空则 SUPPORT 事件维持外键值原样登记）。
     *
     * <p>根级 SUPPORT 源表自身变更事件只携带自身外键值，而任务登记与读表写入
     * 一律按根聚合键值定位；启用本反查器后，路由引擎在登记前把外键值翻译成
     * 根聚合键值，使 SUPPORT 自身变更端到端生效。</p>
     */
    private final SupportForeignKeyResolver supportForeignKeyResolver;

    /**
     * 指标门面，可空（空则内部替换为 noop）
     */
    private final CdcProjectionMetrics metrics;

    /**
     * 构造路由引擎（不启用 SUPPORT 外键反查，兼容旧入口）。
     *
     * @param registry            路由索引，为空时内部替换为空索引（所有事件静默丢弃）
     * @param tenantResolver      全局租户解析 SPI，可为 null
     * @param aggregateIdResolver 全局聚合根解析 SPI，可为 null
     * @param dirtyScopeResolver  全局脏范围解析 SPI，可为 null
     * @param metrics             指标门面，可为 null
     */
    public CdcRouteEngine(ProjectionRouteRegistry registry,
                          TenantResolver tenantResolver,
                          AggregateIdResolver aggregateIdResolver,
                          DirtyScopeResolver dirtyScopeResolver,
                          CdcProjectionMetrics metrics) {
        this(registry, tenantResolver, aggregateIdResolver, dirtyScopeResolver, null, metrics);
    }

    /**
     * 构造路由引擎。
     *
     * @param registry                  路由索引，为空时内部替换为空索引（所有事件静默丢弃）
     * @param tenantResolver            全局租户解析 SPI，可为 null
     * @param aggregateIdResolver       全局聚合根解析 SPI，可为 null
     * @param dirtyScopeResolver        全局脏范围解析 SPI，可为 null
     * @param supportForeignKeyResolver SUPPORT 外键反查 SPI，可为 null（不启用反查）
     * @param metrics                   指标门面，可为 null
     */
    public CdcRouteEngine(ProjectionRouteRegistry registry,
                          TenantResolver tenantResolver,
                          AggregateIdResolver aggregateIdResolver,
                          DirtyScopeResolver dirtyScopeResolver,
                          SupportForeignKeyResolver supportForeignKeyResolver,
                          CdcProjectionMetrics metrics) {
        this.registry = registry == null ? ProjectionRouteRegistry.empty() : registry;
        this.tenantResolver = tenantResolver;
        this.aggregateIdResolver = aggregateIdResolver;
        this.dirtyScopeResolver = dirtyScopeResolver;
        this.supportForeignKeyResolver = supportForeignKeyResolver;
        this.metrics = metrics == null ? CdcProjectionMetrics.noop() : metrics;
    }

    /**
     * 把一条行变更事件路由成投影任务登记入参列表。
     *
     * @param event 行变更事件，可为 null（按丢弃处理）
     * @return 登记入参列表，无命中或全部丢弃时返回空列表，永不返回 null
     */
    public List<ProjectionRegister> route(CdcRowChangeEvent event) {
        String tableName = event == null ? null : event.getTable();
        if (isBlank(tableName)) {
            metrics.dropped(REASON_BLANK_TABLE);
            log.warn( "CDC 行变更事件表名为空，已丢弃，changeType={}",
                    event == null ? null : event.getChangeType());
            return Collections.emptyList();
        }

        List<ProjectionRoute> routes = registry.routesFor(event.getSchema(), tableName);
        if (routes.isEmpty()) {
            return Collections.emptyList();
        }

        List<ProjectionRegister> registers = new ArrayList<>(routes.size());
        for (ProjectionRoute route : routes) {
            registers.addAll(buildRegisters(event, route));
        }
        return registers;
    }

    /**
     * 组装单个投影的登记入参列表。
     *
     * <p>通常一个投影一条登记；根级 SUPPORT 源表且反查命中多个父行时（1:N），
     * 为每个根聚合键各生成一条登记，实现 SUPPORT 自身变更的扇出。</p>
     *
     * @param event 行变更事件，非空
     * @param route 命中的路由，非空
     * @return 登记入参列表；聚合根解析失败时返回空列表（表示丢弃该投影）
     */
    private List<ProjectionRegister> buildRegisters(CdcRowChangeEvent event,
                                                    ProjectionRoute route) {
        ProjectionDescriptor descriptor = route.descriptor();
        List<SupportParentHit> hits = resolveParentHits(event, descriptor);
        if (hits.isEmpty()) {
            metrics.dropped(REASON_RESOLVE_AGGREGATE);
            log.warn( "CDC 聚合根定位失败，已丢弃该投影登记，projectionCode={}, table={}, changeType={}, aggregateKeyColumn={}",
                    route.projectionCode(), event.getTable(), event.getChangeType(),
                    descriptor == null ? null : descriptor.aggregateKeyColumnFor(event.getTable()));
            return List.of();
        }

        List<ProjectionRegister> registers = new ArrayList<>(hits.size());
        for (SupportParentHit hit : hits) {
            Long tenantId = resolveTenantId(event, descriptor, hit.tenantId());
            if (tenantId == null) {
                // resolveTenantId 内部已计入 resolve-tenant 丢弃并发出告警
                continue;
            }
            registers.add(ProjectionRegister.builder()
                    .tenantId(tenantId)
                    .projectionCode(route.projectionCode())
                    .aggregateId(hit.rootAggregateId())
                    .requestedVersion(resolveRequestedVersion(event, descriptor))
                    .dirtyScope(resolveDirtyScope(event))
                    .sourceType(SourceType.CDC)
                    .build());
        }
        return registers;
    }

    /**
     * 解析租户标识：优先判定描述符声明的无租户源表，其次全局 SPI，再次描述符声明的租户列，最后兜底 0L。
     *
     * <p>解析顺序：</p>
     * <ol>
     *     <li>描述符显式声明事件源表为无租户列（{@link ProjectionDescriptor#isSourceTableTenantless}）：
     *     直接返回默认非租户租户 {@code 0L}，不做任何租户列校验（共享表/配置表/参照表等）；</li>
     *     <li>全局 SPI 解析失败（{@link IllegalArgumentException}，例如非豁免表租户列缺失/非法）
     *     视为数据错误：计入 {@code resolve-tenant} 丢弃并告警，返回 {@code null}，
     *     由 {@link #buildRegister(CdcRowChangeEvent, ProjectionRoute)} 跳过该投影登记，
     *     避免租户数据被错误写入默认租户；</li>
     *     <li>命中全局豁免清单（{@code RowColumnTenantResolver}）的事件由解析器直接返回默认租户，
     *     属于 1/2 之外的并行兜底路径。</li>
     * </ol>
     *
     * @param event      行变更事件，非空
     * @param descriptor 投影描述符，可空
     * @return 租户标识；SPI 解析失败返回 {@code null}
     */
    private Long resolveTenantId(CdcRowChangeEvent event, ProjectionDescriptor descriptor,
                                  Long hitTenantId) {
        // 反查命中的父行带回了真实租户（父表带租户列时）优先采用：无租户列的 SUPPORT 源表
        // 若按默认租户 0L 登记，根聚合回源按 0L 过滤带租户的父表会命中不到行
        if (hitTenantId != null) {
            return hitTenantId;
        }
        if (descriptor != null && descriptor.isSourceTableTenantless(event.getTable(), event.getSchema())) {
            if (log.isDebugEnabled()) {
                log.debug( "CDC 源表声明为无租户列，跳过租户校验落到默认租户, projectionCode={}, table={}",
                        descriptor == null ? null : descriptor.projectionCode(), event.getTable());
            }
            return Long.valueOf(FALLBACK_TENANT_ID);
        }
        if (tenantResolver != null) {
            try {
                Long resolved = tenantResolver.resolveTenantId(event);
                if (resolved != null) {
                    return resolved;
                }
            } catch (IllegalArgumentException ex) {
                metrics.dropped(REASON_RESOLVE_TENANT);
                log.warn( "CDC 租户解析失败，已丢弃该投影登记, projectionCode={}, table={}, error={}",
                        descriptor == null ? null : descriptor.projectionCode(),
                        event.getTable(), ex.getMessage());
                return null;
            }
        }
        String tenantColumn = descriptor == null ? null : descriptor.tenantColumn();
        Long fromColumn = toLong(readColumn(event, tenantColumn));
        return fromColumn == null ? Long.valueOf(FALLBACK_TENANT_ID) : fromColumn;
    }

    /**
     * 解析本次事件命中的根聚合（可能多个）。
     *
     * <p>优先全局 SPI，其次描述符声明的聚合键列；对声明了反查元数据的根级 SUPPORT
     * 源表，再把它自身关联列的值反查成根聚合键值。</p>
     *
     * <p><b>SUPPORT 反查</b>：SUPPORT 源表自身变更事件按 {@code aggregateKeyColumnFor}
     * 取到的是 SUPPORT 自身关联列的值（如履约单号），而任务登记与读表写入一律按根聚合键值
     * （如发货单号）定位。描述符为该源表声明了 {@link SupportParentLookup} 且容器提供了
     * {@link SupportForeignKeyResolver} 时，路由引擎在登记前完成反查。一个关联列值可能
     * 命中多个父行（1:N），全部命中都会返回，由调用方扇出登记。反查器抛异常（如源库
     * 不可用）时不吞，交由登记链路重试/重投，避免静默丢事件。</p>
     *
     * @param event      行变更事件，非空
     * @param descriptor 投影描述符，可空
     * @return 命中的父行清单；解析失败或反查不到返回空列表
     */
    private List<SupportParentHit> resolveParentHits(CdcRowChangeEvent event,
                                                     ProjectionDescriptor descriptor) {
        String foreignKey = resolveForeignKeyValue(event, descriptor);
        if (isBlank(foreignKey)) {
            return List.of();
        }
        SupportParentLookup lookup = descriptor == null ? null
                : descriptor.supportParentLookupFor(event.getTable(), event.getSchema());
        if (lookup == null) {
            // 透传模型：SUPPORT 关联列的值即根聚合键值，无需反查
            return List.of(new SupportParentHit(foreignKey.trim(), null));
        }
        // 快路径：事件行镜像携带根聚合键列值时直接取用，免一次源库回查
        String carried = toTrimmedString(readColumn(event, lookup.rootAggregateKeyColumn()));
        if (!isBlank(carried)) {
            return List.of(new SupportParentHit(carried, null));
        }
        if (supportForeignKeyResolver == null) {
            log.warn( "SUPPORT 外键需反查根聚合键但未装配反查器，维持外键值登记（下游可能定位失败）, projectionCode={}, table={}, foreignKey={}",
                    descriptor.projectionCode(), event.getTable(), foreignKey);
            return List.of(new SupportParentHit(foreignKey.trim(), null));
        }
        List<SupportParentHit> hits = supportForeignKeyResolver.resolveParents(
                descriptor.projectionCode(), lookup, foreignKey);
        if (hits == null || hits.isEmpty()) {
            log.warn( "SUPPORT 外键反查根聚合键未命中，丢弃该投影登记, projectionCode={}, table={}, foreignKey={}, parentTable={}",
                    descriptor.projectionCode(), event.getTable(), foreignKey, lookup.parentTable());
            return List.of();
        }
        if (log.isDebugEnabled() && hits.size() > 1) {
            log.debug( "SUPPORT 外键反查命中多个父行将扇出登记, projectionCode={}, table={}, foreignKey={}, 命中数={}",
                    descriptor.projectionCode(), event.getTable(), foreignKey, hits.size());
        }
        return hits;
    }

    /**
     * 解析 SUPPORT 外键值（事件行中关联父表的那一列）。
     *
     * <p>优先全局 SPI {@link #aggregateIdResolver}；其次描述符声明的聚合键列从行镜像读取。
     * 该值与父表反查元数据中的 {@code parentForeignKeyColumn} 同值，租户解析与聚合键反查共用，
     * 故抽为一处避免两处解析逻辑分叉。</p>
     *
     * @param event      行变更事件，非空
     * @param descriptor 投影描述符，可空
     * @return SUPPORT 外键值；解析不到返回 null
     */
    private String resolveForeignKeyValue(CdcRowChangeEvent event, ProjectionDescriptor descriptor) {
        if (aggregateIdResolver != null) {
            String resolved = aggregateIdResolver.resolveAggregateId(event);
            if (!isBlank(resolved)) {
                return resolved;
            }
        }
        String aggregateColumn = descriptor == null ? null
                : descriptor.aggregateKeyColumnFor(event.getTable());
        return toTrimmedString(readColumn(event, aggregateColumn));
    }

    /**
     * 解析脏范围位图：优先全局 SPI，SPI 缺失或返回非法值时取 {@link DirtyScope#SCOPE_ALL}。
     *
     * @param event 行变更事件，非空
     * @return Scope 位图
     */
    private Integer resolveDirtyScope(CdcRowChangeEvent event) {
        if (dirtyScopeResolver != null) {
            Set<String> changedColumns = event.getChangedColumns() == null
                    ? Collections.<String>emptySet() : event.getChangedColumns();
            int scope = dirtyScopeResolver.resolveDirtyScope(event, changedColumns);
            if (scope > 0) {
                return scope;
            }
        }
        return DirtyScope.SCOPE_ALL;
    }

    /**
     * 解析本次事件的 Owner Version。
     *
     * <p>按描述符声明的版本列（{@link ProjectionDescriptor#versionColumnFor(String)}）
     * 从行镜像读取（afterImage 优先、beforeImage 兜底）；描述符声明该源表无版本列（返回 null）、
     * 列缺失或值无法转为长整型时返回 0L。</p>
     *
     * @param event      行变更事件，非空
     * @param descriptor 投影描述符，可空
     * @return Owner Version，非 null
     */
    private Long resolveRequestedVersion(CdcRowChangeEvent event, ProjectionDescriptor descriptor) {
        String versionColumn = descriptor == null ? null : descriptor.versionColumnFor(event.getTable());
        if (isBlank(versionColumn)) {
            return Long.valueOf(FALLBACK_VERSION);
        }
        Long version = toLong(readColumn(event, versionColumn));
        return version == null ? Long.valueOf(FALLBACK_VERSION) : version;
    }

    /**
     * 从行镜像读取列值，afterImage 优先、beforeImage 兜底。
     *
     * @param event      行变更事件，非空
     * @param columnName 列名，可空
     * @return 列值，列名为空或两个镜像均无该列时返回 null
     */
    private static Object readColumn(CdcRowChangeEvent event, String columnName) {
        if (isBlank(columnName)) {
            return null;
        }
        String key = columnName.trim();
        Object value = readFrom(event.getAfterImage(), key);
        if (value != null) {
            return value;
        }
        return readFrom(event.getBeforeImage(), key);
    }

    /**
     * 从单个镜像 Map 读取列值，先精确匹配再忽略大小写匹配。
     *
     * @param image 行镜像，可空
     * @param key   列名，非空
     * @return 列值，未命中返回 null
     */
    private static Object readFrom(Map<String, Object> image, String key) {
        if (image == null || image.isEmpty()) {
            return null;
        }
        Object value = image.get(key);
        if (value != null) {
            return value;
        }
        for (Map.Entry<String, Object> entry : image.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * 宽松转换为长整型，失败返回 null（不抛异常）。
     *
     * @param value 原始值，可空
     * @return 长整型值或 null
     */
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

    private static String toTrimmedString(Object value) {
        if (value == null) {
            return null;
        }
        String text = value.toString().trim();
        return text.isEmpty() ? null : text;
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
