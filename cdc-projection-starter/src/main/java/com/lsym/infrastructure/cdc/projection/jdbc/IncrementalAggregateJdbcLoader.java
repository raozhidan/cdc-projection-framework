package com.lsym.infrastructure.cdc.projection.jdbc;

import cn.hutool.core.util.NumberUtil;
import com.lsym.infrastructure.cdc.projection.mapping.expr.ExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;
import com.lsym.infrastructure.cdc.projection.mapping.transform.FieldMapping;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformContext;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformRegistry;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.FieldTransformEngine;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder.EventContext;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter;
import com.lsym.infrastructure.cdc.projection.spi.MergeResolver;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionBound;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 增量聚合加载器：优先使用快照数据（binlog afterImage），快照不可用时退化为源库查询。
 *
 * <p>路径选择：</p>
 * <ol>
 *   <li>快照命中 + 子表变更 → 增量 delta（只构建变更行，不读源库）</li>
 *   <li>快照命中 + 头表/扩展表变更 → 用 afterImage 构建头表快照 + 扩展表合并</li>
 *   <li>快照未命中 → 退化为全量加载（源库回读）</li>
 * </ol>
 *
 * @author lsym
 */
@Slf4j
public class IncrementalAggregateJdbcLoader implements SnapshotLoader<SnapshotNode>, ProjectionBound {

    private final JdbcProjectionPlan plan;
    private final JdbcTemplate sourceJdbcTemplate;
    private final TransactionTemplate sourceTransactionTemplate;
    private final ExpressionEngine expressionEngine;
    private final FieldTransformEngine transformEngine;
    private final AggregateJdbcSnapshotLoader fallbackLoader;
    private final SnapshotEventStore snapshotStore;
    private final com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter incrementalRouter;
    private final com.lsym.infrastructure.cdc.projection.spi.MergeResolver mergeResolver;

    /**
     * 任务事件序列读取器（可选）。
     *
     * <p>非空时优先读取该聚合名下的事件序列（跨实例、多事件、含 DELETE）并合并应用，
     * 解决同聚合多事件单槽缓存互相覆盖的问题；为空时退化为原单槽缓存/全量路径，
     * 保持旧构造器与既有测试兼容。</p>
     */
    private final ProjectionTaskStore taskStore;

    public IncrementalAggregateJdbcLoader(JdbcProjectionPlan plan,
                                           JdbcTemplate sourceJdbcTemplate,
                                           TransactionTemplate sourceTransactionTemplate,
                                           ExpressionEngine expressionEngine,
                                           FieldTransformEngine transformEngine,
                                           AggregateJdbcSnapshotLoader fallbackLoader) {
        this(plan, sourceJdbcTemplate, sourceTransactionTemplate,
                expressionEngine, transformEngine, fallbackLoader,
                SnapshotEventStore.NOOP, null, null, null);
    }

    public IncrementalAggregateJdbcLoader(JdbcProjectionPlan plan,
                                           JdbcTemplate sourceJdbcTemplate,
                                           TransactionTemplate sourceTransactionTemplate,
                                           ExpressionEngine expressionEngine,
                                           FieldTransformEngine transformEngine,
                                           AggregateJdbcSnapshotLoader fallbackLoader,
                                           SnapshotEventStore snapshotStore) {
        this(plan, sourceJdbcTemplate, sourceTransactionTemplate,
                expressionEngine, transformEngine, fallbackLoader,
                snapshotStore, null, null, null);
    }

    public IncrementalAggregateJdbcLoader(JdbcProjectionPlan plan,
                                           JdbcTemplate sourceJdbcTemplate,
                                           TransactionTemplate sourceTransactionTemplate,
                                           ExpressionEngine expressionEngine,
                                           FieldTransformEngine transformEngine,
                                           AggregateJdbcSnapshotLoader fallbackLoader,
                                           SnapshotEventStore snapshotStore,
                                           com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter incrementalRouter) {
        this(plan, sourceJdbcTemplate, sourceTransactionTemplate, expressionEngine, transformEngine,
                fallbackLoader, snapshotStore, incrementalRouter, null, null);
    }

    public IncrementalAggregateJdbcLoader(JdbcProjectionPlan plan,
                                           JdbcTemplate sourceJdbcTemplate,
                                           TransactionTemplate sourceTransactionTemplate,
                                           ExpressionEngine expressionEngine,
                                           FieldTransformEngine transformEngine,
                                           AggregateJdbcSnapshotLoader fallbackLoader,
                                           SnapshotEventStore snapshotStore,
                                           com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter incrementalRouter,
                                           com.lsym.infrastructure.cdc.projection.spi.MergeResolver mergeResolver) {
        this(plan, sourceJdbcTemplate, sourceTransactionTemplate, expressionEngine, transformEngine,
                fallbackLoader, snapshotStore, incrementalRouter, mergeResolver, null);
    }

    public IncrementalAggregateJdbcLoader(JdbcProjectionPlan plan,
                                           JdbcTemplate sourceJdbcTemplate,
                                           TransactionTemplate sourceTransactionTemplate,
                                           ExpressionEngine expressionEngine,
                                           FieldTransformEngine transformEngine,
                                           AggregateJdbcSnapshotLoader fallbackLoader,
                                           SnapshotEventStore snapshotStore,
                                           com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter incrementalRouter,
                                           com.lsym.infrastructure.cdc.projection.spi.MergeResolver mergeResolver,
                                           ProjectionTaskStore taskStore) {
        this.plan = plan;
        this.sourceJdbcTemplate = sourceJdbcTemplate;
        this.sourceTransactionTemplate = sourceTransactionTemplate;
        this.expressionEngine = expressionEngine;
        this.transformEngine = transformEngine;
        this.fallbackLoader = fallbackLoader;
        this.snapshotStore = snapshotStore == null ? SnapshotEventStore.NOOP : snapshotStore;
        this.incrementalRouter = incrementalRouter != null
                ? incrementalRouter
                : new com.lsym.infrastructure.cdc.projection.spi.DefaultIncrementalRouter();
        this.mergeResolver = mergeResolver;
        this.taskStore = taskStore;
    }

    @Override
    public String getProjectionCode() {
        return plan.projectionCode();
    }

    @Override
    public SnapshotResult<SnapshotNode> load(Long tenantId, String aggregateId) {
        // 0) 主路径：读任务事件序列（跨实例、多事件、含 DELETE），按序合并应用。
        //    任务写入成功由 complete 原子清理序列；失败重试时序列保留 → 增量重试不退化全量。
        if (taskStore != null) {
            List<CdcEventPayload> events = taskStore.readPendingEvents(
                    plan.projectionCode(), tenantId, aggregateId);
            if (!events.isEmpty()) {
                if (taskStore.isNeedsFull(plan.projectionCode(), tenantId, aggregateId)) {
                    log.info( "事件序列超限退化全量, projectionCode={}, tenantId={}, aggregateId={}",
                            plan.projectionCode(), tenantId, aggregateId);
                    return fallbackLoader.load(tenantId, aggregateId);
                }
                SnapshotResult<SnapshotNode> merged = buildMergedDelta(tenantId, aggregateId, events);
                if (merged.getOutcome() == SnapshotOutcome.READY) {
                    return merged;
                }
                log.info( "事件序列合并未就绪退化全量, outcome={}, projectionCode={}, tenantId={}, aggregateId={}",
                        merged.getOutcome(), plan.projectionCode(), tenantId, aggregateId);
                return fallbackLoader.load(tenantId, aggregateId);
            }
        }

        EventContext ctx = CdcEventHolder.get(plan.projectionCode(), tenantId, aggregateId);

        if (ctx == null) {
            // 进程内未命中：查跨实例快照存储（Redis），还原表名与变更类型
            SnapshotEventStore.EventContextSnapshot remote = snapshotStore.getContext(
                    plan.projectionCode(), tenantId, aggregateId);
            if (remote != null && remote.afterImage() != null && !remote.afterImage().isEmpty()) {
                String remoteTable = remote.table();
                String remoteChangeType = remote.changeType() != null ? remote.changeType() : "UNKNOWN";
                if (remoteTable == null) {
                    // 仅保留 afterImage 的快照无法判断变更表类型，按根源表变更兜底。
                    log.warn( "跨实例快照未携带表名按根源表变更兜底, projectionCode={}, tenantId={}, aggregateId={}",
                            plan.projectionCode(), tenantId, aggregateId);
                    remoteTable = plan.root().base().table();
                }
                ctx = new EventContext(remoteTable, remoteChangeType, remote.afterImage());
                log.info( "跨实例快照命中, table={}, changeType={}, projectionCode={}, tenantId={}, aggregateId={}",
                        remoteTable, remoteChangeType, plan.projectionCode(), tenantId, aggregateId);
            }
        }

        if (ctx == null) {
            // 快照未命中，退化为全量加载
            log.info( "快照未命中退化全量, projectionCode={}, tenantId={}, aggregateId={}",
                    plan.projectionCode(), tenantId, aggregateId);
            return fallbackLoader.load(tenantId, aggregateId);
        }

        String changedTable = ctx.table();
        Map<String, Object> afterImage = ctx.afterImage();
        boolean isDelete = ctx.isDelete();

        log.info( "快照命中, table={}, changeType={}, projectionCode={}, tenantId={}, aggregateId={}",
                changedTable, ctx.changeType(), plan.projectionCode(), tenantId, aggregateId);

        List<IncrementalRouter.IncrementalRoute> routes = incrementalRouter.route(plan.projectionCode(), changedTable, afterImage, isDelete, graph());
        log.info( "增量路由, table={}, routeCount={}", changedTable, routes.size());

        if (routes.isEmpty()) {
            log.warn( "未知变更表, table={}, 退化全量加载", changedTable);
            CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
            return fallbackLoader.load(tenantId, aggregateId);
        }

        IncrementalRouter.IncrementalRoute route = routes.get(0);
        TargetNode target = route.target();

        switch (route.action()) {
            case UPSERT_ROOT:
                return buildHeaderSnapshot(tenantId, aggregateId, afterImage, isDelete, null);
            case MERGE_SUPPORT_ROOT:
                log.info( "根 SUPPORT 源变更部分合并, table={}, target={}", changedTable, target.table());
                return buildSupportRootMerge(tenantId, aggregateId, route.binding(), afterImage);
            case UPSERT_CHILD_ROW:
                return buildChildDelta(tenantId, aggregateId, target, afterImage, isDelete);
            case MERGE_SUPPORT_CHILD:
                log.info( "子目标 SUPPORT 源变更部分合并, table={}, parent={}", changedTable, target.table());
                return buildChildExtraDelta(tenantId, aggregateId,
                        new ChildExtraSourceMatch(route.target(), route.binding()), afterImage, isDelete);
            case DELETE_ROW:
                // 按目标是否根节点分流：根删除构建头表删除快照；子表删除走行级删除 delta，
                // 修复 DELETE_ROW 一律走 buildHeaderSnapshot(isDelete=true) 导致子行删除被吞的缺陷。
                if (route.target().isRoot()) {
                    return buildHeaderSnapshot(tenantId, aggregateId, afterImage, true, null);
                }
                return buildChildDelta(tenantId, aggregateId, target, afterImage, true);
            case IGNORE:
                log.info( "增量路由忽略事件, table={}, projectionCode={}", changedTable, plan.projectionCode());
                CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
                return SnapshotResult.<SnapshotNode>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new SnapshotNode(Map.of(), Map.of()))
                        .ownerVersion(0L)
                        .build();
            case DEGRADE_FULL:
            default:
                log.info( "增量路由退化全量, table={}, action={}", changedTable, route.action());
                CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
                return fallbackLoader.load(tenantId, aggregateId);
        }
    }

    /**
     * 头表/扩展表变更：构建头表快照。
     *
     * @param afterImage       头表 afterImage（头表变更时非空，扩展表变更时为 null）
     * @param isDelete         是否删除
     * @param changedExtraTable 变更的扩展表名（扩展表变更时非空，头表变更时为 null）
     */
    /**
     * 构建头表/扩展表增量快照。
     *
     * <p>增量语义：谁的 CDC 事件来了就只写谁的列，不预加载其他表：</p>
     * <ul>
     *   <li>头表变更（afterImage 非空）：只用 afterImage 构建头表数据，不查扩展表</li>
     *   <li>扩展表变更（changedExtraTable 非空）：用缓存的 afterImage 作为扩展表数据，
     *       同时加载头表基础数据（用于定位行和填充水位），但只 UPSERT 扩展列</li>
     * </ul>
     * Writer 端通过 UPSERT + 列级快照实现部分列更新，互不覆盖。
     */
    private SnapshotResult<SnapshotNode> buildHeaderSnapshot(Long tenantId, String aggregateId,
                                                              Map<String, Object> afterImage,
                                                              boolean isDelete,
                                                              String changedExtraTable) {
        if (isDelete) {
            CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(new SnapshotNode(Map.of(), Map.of()))
                    .ownerVersion(0L)
                    .build();
        }

        Map<String, Object> headerData;
        if (afterImage != null) {
            // 头表变更：直接用 afterImage 构建快照，不加载任何扩展表数据
            // Writer 端 UPSERT 只更新 afterImage 中的列
                headerData = buildTargetSnapshot(afterImage, plan.root().target(), tenantId, aggregateId);
        } else if (changedExtraTable != null) {
            // 扩展表变更：加载头表基础数据（用于定位行），再只合并变更的那张扩展表
            headerData = loadHeaderFromSource(tenantId, aggregateId);
            if (headerData == null) {
                CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
                return SnapshotResult.<SnapshotNode>builder()
                        .outcome(SnapshotOutcome.NOT_FOUND).build();
            }
            // 只合并变更的那张扩展表，不查询其他扩展表
            mergeSingleExtraSource(headerData, plan.root().target(), tenantId, aggregateId, changedExtraTable);
        } else {
            // 兜底：无 afterImage 无 changedExtraTable，加载头表
            headerData = loadHeaderFromSource(tenantId, aggregateId);
            if (headerData == null) {
                CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
                return SnapshotResult.<SnapshotNode>builder()
                        .outcome(SnapshotOutcome.NOT_FOUND).build();
            }
        }

        Long ownerVersion = extractOwnerVersion(headerData);
        CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);

        return SnapshotResult.<SnapshotNode>builder()
                .outcome(SnapshotOutcome.READY)
                .snapshot(new SnapshotNode(headerData, Map.of()))
                .ownerVersion(ownerVersion)
                .build();
    }

    /**
     * 从源库加载头表数据。
     */
    private Map<String, Object> loadHeaderFromSource(Long tenantId, String aggregateId) {
        TargetNode root = plan.root().target();
        SourceBinding source = plan.root().base();
        String aggregateColumn = aggregateColumn(source);
        Map<String, Object> keys = new LinkedHashMap<>();
        if (aggregateColumn != null) {
            keys.put(aggregateColumn, aggregateId);
        }
        List<Map<String, Object>> rows = SourceRowQuery.query(
                sourceJdbcTemplate, source, root.tenantColumn(), tenantId, keys);
        if (rows.isEmpty()) return null;
        return buildTargetSnapshot(rows.get(0), root, tenantId, aggregateId);
    }

    private String aggregateColumn(SourceBinding source) {
        return source.joinColumn();
    }

    /**
     * 子表变更：用 afterImage 构建单行 delta，不回读、不重写头表业务列。
     *
     * <p>root data 为空：子表事件与头表列无关，头表业务列只由头表/头扩展表事件写入。
     * Writer 走纯行 delta 路径（单行 upsert/delete + 汇总字段重算 + 水位推进），
     * 避免用加载时刻的头表快照覆盖并发到达的头表更新，也省去头扩展表的 N 次回读。</p>
     *
     * <p>头表存在性仍需检查（源库头表行不存在说明事件乱序，退化全量走 NOT_FOUND）；
     * ownerVersion 从源库头表行提取。读表头行尚未建立的极端滞后场景下，
     * Writer 返回技术失败重试，重试时事件缓存已清空，自动退化全量建行，闭环自愈。</p>
     */
    private SnapshotResult<SnapshotNode> buildChildDelta(Long tenantId, String aggregateId,
                                                          TargetNode childNode,
                                                          Map<String, Object> afterImage,
                                                          boolean isDelete) {
        CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);

        // 头表存在性检查（不合并扩展表、不构建头表写入数据）。
        // ownerVersion 取 null（中性）：子行增量不携带 BASE 根 owner_version 作为候选，
        // 避免读表头行水位（可能因头表事件先落库而领先）将其 CAS 误判为 STALE_REJECTED，
        // 导致子行的 INSERT/UPDATE 被连坐丢弃。水位只由 revision/epoch（CDC 消费顺序）推进，
        // 与 SUPPORT 补列语义一致。头表存在性检查保留：源库头行缺失说明事件乱序，退化全量自愈。
        Map<String, Object> headerRow = loadHeaderFromSource(tenantId, aggregateId);
        if (headerRow == null) {
            // 头表不存在，退化全量（走 NOT_FOUND 路径）
            return fallbackLoader.load(tenantId, aggregateId);
        }
        Long ownerVersion = null;

        if (isDelete) {
            // DELETE：用 beforeImage（afterImage 在 DELETE 事件中是 beforeImage）定位要删除的行
            Map<String, Object> deleteMarker = new LinkedHashMap<>();
            deleteMarker.put(SnapshotNode.DELETE_MARKER, true);
            if (afterImage != null) {
                for (String uk : childNode.uniqueKeyColumns()) {
                    Object val = getValue(afterImage, uk);
                    if (val != null) deleteMarker.put(uk, val);
                }
                Object fk = getValue(afterImage, childNode.foreignKeyColumn());
                if (fk != null) deleteMarker.put(childNode.foreignKeyColumn(), fk);
            }

            Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
            children.put(childNode, List.of(new SnapshotNode(deleteMarker, Map.of())));

            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(new SnapshotNode(Map.of(), children))
                    .ownerVersion(ownerVersion)
                    .build();
        }

        // INSERT/UPDATE：用 afterImage 构建行数据
        Map<String, Object> lineData = buildTargetSnapshot(afterImage, childNode, tenantId, aggregateId);

        // 合并子表自身的扩展表数据（如效期表等 extraSource）
        String lineFkValue = getValue(afterImage, childNode.foreignKeyColumn()) != null
                ? String.valueOf(getValue(afterImage, childNode.foreignKeyColumn()))
                : aggregateId;
        if (childNode.supportBindings() != null && !childNode.supportBindings().isEmpty()) {
            mergeTargetExtraSources(lineData, childNode, tenantId, lineFkValue);
        }

        // 标记为单行 delta：Writer 走单行 upsert 路径，禁止三路合并误删兄弟行
        lineData.put(SnapshotNode.DELTA_MARKER, true);

        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(childNode, List.of(new SnapshotNode(lineData, Map.of())));

        return SnapshotResult.<SnapshotNode>builder()
                .outcome(SnapshotOutcome.READY)
                .snapshot(new SnapshotNode(Map.of(), children))
                .ownerVersion(ownerVersion)
                .build();
    }

    /**
     * 多事件合并：把任务事件序列按序合并成单个快照（Writer 的混合增量路径原生支持）。
     *
     * <p>合并规则：</p>
     * <ul>
     *   <li>头表/根级事件（UPSERT_ROOT）：取<b>最后一个</b> afterImage（全列镜像覆盖语义）；</li>
     *   <li>子行事件（UPSERT_CHILD_ROW / DELETE_ROW 非根）：<b>逐条保留</b>，每行独立 delta，
     *       不再被同聚合的其它事件覆盖；</li>
     *   <li>SUPPORT 合并与未知动作：v1 退化全量，保证正确优先；</li>
     *   <li>事件序列由 complete 成功分支原子清理，本方法<b>不清理</b>（失败重试时保留）。</li>
     * </ul>
     */
    private SnapshotResult<SnapshotNode> buildMergedDelta(Long tenantId, String aggregateId,
                                                          List<CdcEventPayload> events) {
        Map<String, Object> headerData = null;
        boolean headerDelete = false;
        boolean hasBaseRoot = false;
        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();

        for (CdcEventPayload ev : events) {
            if (ev == null || ev.table() == null || ev.table().isBlank()) {
                continue;
            }
            boolean isDelete = ev.isDelete();
            Map<String, Object> image = ev.locateImage();
            if (image == null || image.isEmpty()) {
                continue;
            }

            List<IncrementalRouter.IncrementalRoute> routes = incrementalRouter.route(
                    plan.projectionCode(), ev.table(), image, isDelete, graph());
            if (routes.isEmpty()) {
                continue;
            }
            IncrementalRouter.IncrementalRoute route = routes.get(0);

            switch (route.action()) {
                case UPSERT_ROOT -> {
                    headerData = buildTargetSnapshot(image, plan.root().target(), tenantId, aggregateId);
                    headerDelete = false;
                    hasBaseRoot = true;
                }
                case DELETE_ROW -> {
                    if (route.target().isRoot()) {
                        headerDelete = true;
                    } else {
                        addChildDelta(children, route.target(), image, tenantId, aggregateId, true);
                    }
                }
                case UPSERT_CHILD_ROW ->
                        addChildDelta(children, route.target(), image, tenantId, aggregateId, false);
                case MERGE_SUPPORT_ROOT -> {
                    // 根 SUPPORT 补列：复用单事件轻量补列逻辑，按 joinKey/租户定位做部分 UPDATE，
                    // 不再退化全量（与单事件 MERGE_SUPPORT_ROOT 行为一致）。仅当同序列无 BASE 根事件
                    // 时才保留 SUPPORT_PATCH_MARKER 走「只 UPDATE 补列」；若已含 BASE 根，则去掉标记
                    // 走正常 UPSERT（可建行 + 写 BASE+补列）。
                    SnapshotResult<SnapshotNode> supRoot = buildSupportRootMerge(tenantId, aggregateId, route.binding(), image);
                    SnapshotNode supRootNode = supRoot.getSnapshot();
                    if (supRootNode != null && supRootNode.getData() != null && !supRootNode.getData().isEmpty()) {
                        if (headerData == null) headerData = new LinkedHashMap<>();
                        headerData.putAll(supRootNode.getData());
                        if (hasBaseRoot) {
                            headerData.remove(SnapshotNode.SUPPORT_PATCH_MARKER);
                        }
                    }
                }
                case MERGE_SUPPORT_CHILD -> {
                    // 子 SUPPORT 补列：复用单事件轻量补列逻辑，delta 合并进 children 累加器，
                    // 由 Writer 按 DELTA_MARKER+SUPPORT_PATCH_MARKER 走部分 UPDATE。
                    SnapshotResult<SnapshotNode> supChild = buildChildExtraDelta(tenantId, aggregateId,
                            new ChildExtraSourceMatch(route.target(), route.binding()), image, isDelete);
                    SnapshotNode supChildNode = supChild.getSnapshot();
                    if (supChildNode != null && supChildNode.getChildren() != null) {
                        for (Map.Entry<TargetNode, List<SnapshotNode>> e : supChildNode.getChildren().entrySet()) {
                            children.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).addAll(e.getValue());
                        }
                    }
                }
                case DEGRADE_FULL, IGNORE -> {
                    // 复杂变更/未知动作：保守退化全量，保证正确优先
                    return fallbackLoader.load(tenantId, aggregateId);
                }
            }
        }

        if (headerDelete || (headerData == null && children.isEmpty())) {
            // 头表删除 / 无有效变更：退化全量（与单事件 DELETE_ROW(root) 一致的自愈语义）
            return fallbackLoader.load(tenantId, aggregateId);
        }

        Long ownerVersion;
        if (headerData == null) {
            // 仅子行事件（无头表事件）：ownerVersion 取 null（中性），同 buildChildDelta 语义，
            // 避免读表头行水位领先源库头表版本时把子行变更 CAS 误判为 STALE_REJECTED 静默丢弃。
            // 头表存在性检查保留为乱序防护：源库头行缺失则退化全量。
            Map<String, Object> headerRow = loadHeaderFromSource(tenantId, aggregateId);
            if (headerRow == null) {
                return fallbackLoader.load(tenantId, aggregateId);
            }
            ownerVersion = null;
        } else {
            // 含头表事件：沿用头表自身版本作为候选（头表路径 CAS 正当）。
            // 纯 SUPPORT 根补列（headerData 仅含补列、无 BASE 根事件）时版本维度保持中性 null，
            // 避免读表根行水位领先源库扩展表版本时误判 STALE_REJECTED，与单事件 SUPPORT 语义一致。
            if (headerData.containsKey(SnapshotNode.SUPPORT_PATCH_MARKER) && !hasBaseRoot) {
                ownerVersion = null;
            } else {
                ownerVersion = extractOwnerVersion(headerData);
            }
        }

        return SnapshotResult.<SnapshotNode>builder()
                .outcome(SnapshotOutcome.READY)
                .snapshot(new SnapshotNode(headerData, children))
                .ownerVersion(ownerVersion)
                .build();
    }

    /**
     * 往合并快照追加一条子行 delta（upsert 或 delete 标记）。
     *
     * <p>与 {@link #buildChildDelta} 的单事件构造保持一致：DELETE 只携带定位列
     * （唯一键 + 外键），INSERT/UPDATE 携带转换后的行数据 + 子目标扩展表合并 + DELTA_MARKER。</p>
     */
    private void addChildDelta(Map<TargetNode, List<SnapshotNode>> children, TargetNode childNode,
                               Map<String, Object> image, Long tenantId, String aggregateId,
                               boolean isDelete) {
        if (isDelete) {
            Map<String, Object> deleteMarker = new LinkedHashMap<>();
            deleteMarker.put(SnapshotNode.DELETE_MARKER, true);
            for (String uk : childNode.uniqueKeyColumns()) {
                Object v = getValue(image, uk);
                if (v != null) deleteMarker.put(uk, v);
            }
            Object fk = getValue(image, childNode.foreignKeyColumn());
            if (fk != null) deleteMarker.put(childNode.foreignKeyColumn(), fk);
            children.computeIfAbsent(childNode, k -> new ArrayList<>())
                    .add(new SnapshotNode(deleteMarker, Map.of()));
            return;
        }

        Map<String, Object> lineData = buildTargetSnapshot(image, childNode, tenantId, aggregateId);
        String lineFkValue = getValue(image, childNode.foreignKeyColumn()) != null
                ? String.valueOf(getValue(image, childNode.foreignKeyColumn()))
                : aggregateId;
        if (childNode.supportBindings() != null && !childNode.supportBindings().isEmpty()) {
            mergeTargetExtraSources(lineData, childNode, tenantId, lineFkValue);
        }
        lineData.put(SnapshotNode.DELTA_MARKER, true);
        children.computeIfAbsent(childNode, k -> new ArrayList<>())
                .add(new SnapshotNode(lineData, Map.of()));
    }

    /**
     * 根 SUPPORT 源变更：只把 SUPPORT 补列部分合并进根目标读表，不再退化全量。
     *
     * <p>语义与全量回读的扩展表合并完全一致（名字匹配 + {@link MergePolicy} 裁决），
     * 但只输出 SUPPORT 列，由 Writer 的 {@code writeRootNode} 做列级 UPSERT，
     * 绝不触碰 BASE 列。SUPPORT 列与 BASE 列重叠时按 MergePolicy 裁决：</p>
     * <ul>
     *   <li>{@code PRIMARY_WINS}：保留主源值，不写 SUPPORT 列；</li>
     *   <li>{@code OVERLAY_WINS}：SUPPORT 覆盖；</li>
     *   <li>{@code FILL_MISSING}：主源为空才补；</li>
     *   <li>{@code STRICT}：冲突即抛错；</li>
     *   <li>{@code CUSTOM}：交给 {@link MergeResolver}，未注册时降级跳过冲突列。</li>
     * </ul>
     */
    private SnapshotResult<SnapshotNode> buildSupportRootMerge(Long tenantId, String aggregateId,
                                                               SourceBinding supportBinding,
                                                               Map<String, Object> afterImage) {
        TargetNode rootTarget = plan.root().target();
        // 不再回溯源库根表（loadHeaderFromSource）：冲突列判定改用静态 BASE 目标列集合，
        // 读表根行是否存在由 Writer 端按 SUPPORT 补列语义（只 UPDATE 不 INSERT）实测，
        // 行不存在 → 忽略，不建行、不退化全量。
        MergePolicy policy = rootTarget.mergePolicy() != null ? rootTarget.mergePolicy() : MergePolicy.PRIMARY_WINS;
        Map<String, Object> supportData = buildSupportColumns(
                resolveBaseTargetColumns(rootTarget), afterImage, supportBinding, policy, rootTarget);
        if (supportData.isEmpty()) {
            // 无补列可写（全冲突/全排除/事件行空）：IGNORE，不写库、不建行。
            log.info( "根 SUPPORT 补列为空, 忽略, table={}, projectionCode={}, aggregateId={}",
                    supportBinding.table(), plan.projectionCode(), aggregateId);
            CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(new SnapshotNode(Map.of(), Map.of()))
                    .ownerVersion(null)
                    .build();
        }
        supportData.put(SnapshotNode.SUPPORT_PATCH_MARKER, true);
        // 无租户列 SUPPORT 源表：补列按 joinKey 直接定位目标行，省略租户谓词。
        // joinKey 全局唯一时租户维度无意义，且避免 tenant=0 查不到行的历史坑。
        if (!supportBinding.hasTenantColumn()) {
            String locatorCol = supportBinding.parentJoinColumn() != null
                    ? supportBinding.parentJoinColumn() : supportBinding.joinColumn();
            Object locatorVal = locatorCol != null ? getValue(afterImage, locatorCol) : null;
            if (locatorCol != null && locatorVal != null) {
                supportData.put(SnapshotNode.SUPPORT_PATCH_LOCATOR, Map.of(locatorCol, locatorVal));
            }
        }
        // SUPPORT 源表变更不产出 BASE 根行的 owner_version：若把源库 BASE 根版本当作候选，
        // 会与读表根行水位（可能更新）产生 skew 而误判 STALE_REJECTED，导致补列静默丢失。
        // 正确语义是 owner_version 维度保持中性（null，CAS 跳过该维度），只由 revision/epoch
        // （任务领取 revision、Worker epoch，即 CDC 消费顺序）推进。纯补列（OVERLAY/PRI）本就
        // 不该和根水位抢。详见 CdcRouteEngine 反查说明。
        Long ownerVersion = null;
        CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
        log.info( "根 SUPPORT 补列部分合并, table={}, 补列数={}, policy={}, aggregateId={}",
                supportBinding.table(), supportData.size(), policy, aggregateId);
        return SnapshotResult.<SnapshotNode>builder()
                .outcome(SnapshotOutcome.READY)
                .snapshot(new SnapshotNode(supportData, Map.of()))
                .ownerVersion(ownerVersion)
                .build();
    }

    /**
     * 按 {@link MergePolicy} 把 SUPPORT 源行（afterImage）合并进 baseData，
     * 返回仅含「应写入的 SUPPORT 补列」的映射。
     *
     * <p>复刻 {@code AggregateJdbcSnapshotLoader.buildNodeSnapshot} 的扩展表合并循环：
     * 非冲突列直接补；冲突列按策略裁决。与全量回读严格一致，保证增量部分合并
     * 后得到的目标行与全量回读相同。</p>
     */
    private Map<String, Object> buildSupportColumns(Set<String> baseTargetCols,
                                                     Map<String, Object> supportRow,
                                                     SourceBinding binding,
                                                     MergePolicy policy,
                                                     TargetNode targetNode) {
        Map<String, Object> supportData = new LinkedHashMap<>();
        if (supportRow == null || supportRow.isEmpty()) {
            return supportData;
        }
        Set<String> existingLower = new java.util.LinkedHashSet<>();
        if (baseTargetCols != null) {
            for (String key : baseTargetCols) {
                existingLower.add(key.toLowerCase(Locale.ROOT));
            }
        }
        Set<String> excludeLower = new java.util.LinkedHashSet<>();
        for (String ec : binding.excludeColumns()) {
            excludeLower.add(ec.toLowerCase(Locale.ROOT));
        }
        for (Map.Entry<String, Object> entry : supportRow.entrySet()) {
            String col = entry.getKey();
            String colLower = col.toLowerCase(Locale.ROOT);
            if (excludeLower.contains(colLower)) {
                continue;
            }
            boolean hasConflict = existingLower.contains(colLower);
            if (hasConflict) {
                // 冲突列（SUPPORT 与 BASE 同名列）：静态裁决。增量路径不回溯源库，无法取 BASE
                // 现值，FILL_MISSING 无法判断 BASE 是否为空 → 保守不写（等价 PRIMARY_WINS）；
                // CUSTOM 以 null 作为 BASE 现值交给 MergeResolver 裁决。
                Object newValue = entry.getValue();
                switch (policy) {
                    case OVERLAY_WINS -> supportData.put(col, newValue);
                    case PRIMARY_WINS -> {
                        // 主源优先：保留 BASE 值，不写 SUPPORT 列
                    }
                    case FILL_MISSING -> {
                        // 无 BASE 现值可判，保守不写，避免覆盖非空 BASE 列
                    }
                    case STRICT -> throw new IllegalStateException("MergePolicy.STRICT 冲突列: "
                            + col + " (target=" + targetNode.table() + ", support=" + binding.table() + ")");
                    case CUSTOM -> {
                        if (mergeResolver != null) {
                            Object resolved = mergeResolver.resolveConflict(
                                    plan.projectionCode(), col, null, newValue,
                                    targetNode.baseBinding(), binding, targetNode);
                            if (resolved != null) supportData.put(col, resolved);
                        }
                    }
                }
            } else {
                supportData.put(col, entry.getValue());
                existingLower.add(colLower);
            }
        }
        return supportData;
    }

    /**
     * 静态推导目标节点的 BASE 目标列集合，用于 SUPPORT 补列冲突判定（替代回源读取 BASE 行）。
     *
     * <p>来源：BASE 源表 schema 列 → 经 {@code columnRules} 映射为目标列名（未声明规则的列
     * 同名直通）；schema 内省缺失（sourceSchemas 未命中）时退化为 BASE joinKeys 关联列，
     * 保证聚合键等定位列始终被视为「已由 BASE 占用」。返回小写列名集合。</p>
     */
    private Set<String> resolveBaseTargetColumns(TargetNode target) {
        Set<String> result = new java.util.LinkedHashSet<>();
        JdbcNodePlan nodePlan = plan.childPlan(target);
        if (nodePlan == null) {
            return result;
        }
        SourceBinding base = nodePlan.base();
        if (base == null) {
            return result;
        }
        TableSchema baseSchema = nodePlan.sourceSchemas().get(base.bindingId());
        if (baseSchema != null && baseSchema.columns() != null) {
            for (ColumnDefinition col : baseSchema.columns()) {
                result.add(mapBaseTargetColumn(target, col.columnName()).toLowerCase(Locale.ROOT));
            }
        }
        String baseJoinColumn = base.joinColumn();
        if (baseJoinColumn != null && !baseJoinColumn.isBlank()) {
            result.add(mapBaseTargetColumn(target, baseJoinColumn).toLowerCase(Locale.ROOT));
        }
        String baseTenantColumn = base.tenantColumn();
        if (baseTenantColumn != null && !baseTenantColumn.isBlank()) {
            result.add(mapBaseTargetColumn(target, baseTenantColumn).toLowerCase(Locale.ROOT));
        }
        return result;
    }

    /**
     * BASE 源列名 → 目标列名映射：命中 {@code columnRules}（sourceColumn 匹配）用其 targetColumn，
     * 否则同名直通。
     */
    private String mapBaseTargetColumn(TargetNode target, String sourceColumn) {
        if (target.columnRules() != null) {
            for (com.lsym.infrastructure.cdc.projection.mapping.ir.ColumnRule rule : target.columnRules()) {
                if (sourceColumn.equalsIgnoreCase(rule.sourceColumn())) {
                    return rule.targetColumn();
                }
            }
        }
        return sourceColumn;
    }

    // ─── 工具方法 ───

    private Map<String, Object> buildTargetSnapshot(Map<String, Object> sourceRow,
                                                     TargetNode targetNode, Long tenantId, String fkValue) {
        Map<String, Object> data = new LinkedHashMap<>(sourceRow == null ? Map.of() : sourceRow);
        if (targetNode.columnRules() == null || targetNode.columnRules().isEmpty()) {
            return data;
        }
        TransformContext ctx = new DefaultTransformContext(sourceRow, tenantId, fkValue);
        for (com.lsym.infrastructure.cdc.projection.mapping.ir.ColumnRule rule : targetNode.columnRules()) {
            if (rule.targetColumn() == null || rule.targetColumn().isBlank()) {
                continue;
            }
            try {
                Object sourceValue = rule.sourceColumn() != null ? ctx.getValue(rule.sourceColumn()) : null;
                Object value = sourceValue;
                for (FieldMapping.TransformStep step : rule.transformChain()) {
                    var transform = TransformRegistry.get(step.config().type());
                    if (transform == null) {
                        throw new IllegalStateException("未知的转换类型: " + step.config().type());
                    }
                    value = transform.apply(value, step.config(), ctx);
                }
                data.put(rule.targetColumn(), value);
            } catch (Exception e) {
                log.warn( "IR 字段转换异常降级, targetColumn={}, error={}",
                        rule.targetColumn(), e.getMessage());
            }
        }
        return data;
    }

    private void mergeTargetExtraSources(Map<String, Object> data, TargetNode targetNode,
                                          Long tenantId, String fkValue) {
        if (targetNode.supportBindings() == null || targetNode.supportBindings().isEmpty()) {
            return;
        }
        Set<String> existingLower = new java.util.LinkedHashSet<>();
        for (String key : data.keySet()) {
            existingLower.add(key.toLowerCase(Locale.ROOT));
        }
        for (SourceBinding binding : targetNode.supportBindings()) {
            // 关联值：声明了父侧关联列映射时按父行该列取值，否则沿用聚合键值透传
            String parentJoinColumn = binding.parentJoinColumn();
            String joinValue = fkValue;
            if (parentJoinColumn != null) {
                Object parentValue = getValue(data, parentJoinColumn);
                if (parentValue == null) {
                    log.warn( "扩展表父侧关联列取值为空，跳过合并, table={}, parentJoinColumn={}, fk={}",
                            binding.qualifiedName(), parentJoinColumn, fkValue);
                    continue;
                }
                joinValue = parentValue.toString();
            }
            List<Map<String, Object>> extraRows = SourceRowQuery.query(sourceJdbcTemplate, binding,
                    targetNode.tenantColumn(), tenantId,
                    SourceRowQuery.keysOf(binding.joinColumn(), joinValue));
            if (extraRows.isEmpty()) {
                continue;
            }
            Set<String> excludeLower = new java.util.LinkedHashSet<>();
            for (String ec : binding.excludeColumns()) {
                excludeLower.add(ec.toLowerCase(Locale.ROOT));
            }
            for (Map.Entry<String, Object> entry : extraRows.get(0).entrySet()) {
                String colLower = entry.getKey().toLowerCase(Locale.ROOT);
                if (existingLower.contains(colLower) || excludeLower.contains(colLower)) {
                    continue;
                }
                data.put(entry.getKey(), entry.getValue());
                existingLower.add(colLower);
            }
        }
    }

    /**
     * 只合并变更的那张扩展表数据（增量模式）。
     *
     * <p>优先使用 CdcEventHolder 中缓存的 afterImage；如果缓存未命中，
     * 从源库查询该扩展表。不查询其他未变更的扩展表。</p>
     */
    private void mergeSingleExtraSource(Map<String, Object> data, TargetNode targetNode,
                                          Long tenantId, String fkValue,
                                          String changedExtraTable) {
        if (changedExtraTable == null || targetNode.supportBindings().isEmpty()) return;

        Set<String> existingLower = new java.util.LinkedHashSet<>();
        for (String key : data.keySet()) {
            existingLower.add(key.toLowerCase(Locale.ROOT));
        }

        EventContext changedCtx = CdcEventHolder.get(
                plan.projectionCode(), tenantId, fkValue);
        Map<String, Object> changedAfterImage = null;
        if (changedCtx != null && sameTable(changedCtx.table(), changedExtraTable)) {
            changedAfterImage = changedCtx.afterImage();
        }

        for (SourceBinding binding : targetNode.supportBindings()) {
            if (!sameTable(binding.qualifiedName(), changedExtraTable)
                    && !sameTable(binding.table(), changedExtraTable)) {
                continue;
            }

            Map<String, Object> extraData = changedAfterImage;
            if (extraData == null) {
                // 关联值：声明了父侧关联列映射时按父行该列取值，否则沿用聚合键值透传
            String parentJoinColumn = binding.parentJoinColumn();
            String joinValue = fkValue;
            if (parentJoinColumn != null) {
                Object parentValue = getValue(data, parentJoinColumn);
                if (parentValue == null) {
                    log.warn( "扩展表父侧关联列取值为空，跳过合并, table={}, parentJoinColumn={}, fk={}",
                            binding.qualifiedName(), parentJoinColumn, fkValue);
                    continue;
                }
                joinValue = parentValue.toString();
            }
            List<Map<String, Object>> extraRows = SourceRowQuery.query(sourceJdbcTemplate, binding,
                    targetNode.tenantColumn(), tenantId,
                    SourceRowQuery.keysOf(binding.joinColumn(), joinValue));
                if (!extraRows.isEmpty()) {
                    extraData = extraRows.get(0);
                }
            }

            if (extraData != null) {
                Set<String> excludeLower = new java.util.LinkedHashSet<>();
                for (String ec : binding.excludeColumns()) {
                    excludeLower.add(ec.toLowerCase(Locale.ROOT));
                }
                for (Map.Entry<String, Object> entry : extraData.entrySet()) {
                    String colLower = entry.getKey().toLowerCase(Locale.ROOT);
                    if (existingLower.contains(colLower) || excludeLower.contains(colLower)) continue;
                    data.put(entry.getKey(), entry.getValue());
                    existingLower.add(colLower);
                }
                log.info( "增量扩展表合并, table={}, fk={}, 扩展列数={}",
                        changedExtraTable, fkValue, extraData.size());
            }
            break;
        }
    }

    private boolean sameTable(String left, String right) {
        if (left == null || right == null) {
            return false;
        }
        if (left.equalsIgnoreCase(right)) {
            return true;
        }
        int dot = right.lastIndexOf('.');
        if (dot > 0 && left.equalsIgnoreCase(right.substring(dot + 1))) {
            return true;
        }
        dot = left.lastIndexOf('.');
        return dot > 0 && left.substring(dot + 1).equalsIgnoreCase(right);
    }

    private Long extractOwnerVersion(Map<String, Object> data) {
        if (plan.root().target().versionColumn() == null || plan.root().target().versionColumn().isBlank()) {
            return 0L;
        }
        Object v = getValue(data, plan.root().target().versionColumn());
        return resolveVersionValue(v);
    }

    private static long resolveVersionValue(Object v) {
        try {
            return v instanceof Number ? ((Number) v).longValue() : NumberUtil.parseLong(v.toString());
        } catch (Exception e) {
            log.error("resolveVersionValue error", e);
        }
        return 0L;
    }


    private List<com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph.SourceHit> sourceHits(String tableName) {
        if (tableName == null || tableName.isBlank()) {
            return List.of();
        }
        String lower = tableName.toLowerCase(Locale.ROOT);
        List<com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph.SourceHit> hits = graph().sourceIndex().get(lower);
        if (hits != null && !hits.isEmpty()) {
            return hits;
        }
        // CDC 消息中表名常带 schema 前缀（如 oms_hub.agg_header），
        // 而配置中可能只声明裸表名；尝试用裸表名再次匹配
        int dot = lower.lastIndexOf('.');
        if (dot > 0) {
            return graph().sourceIndex().getOrDefault(lower.substring(dot + 1), List.of());
        }
        return List.of();
    }

    private com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph graph() {
        return plan.graph();
    }

    private record ChildExtraSourceMatch(TargetNode childNode, SourceBinding extraBinding) {}

    private SnapshotResult<SnapshotNode> buildChildExtraDelta(Long tenantId, String aggregateId,
                                                               ChildExtraSourceMatch match,
                                                               Map<String, Object> afterImage,
                                                               boolean isDelete) {
        TargetNode childNode = match.childNode();
        SourceBinding extraBinding = match.extraBinding();

        // SUPPORT 只补列：子行生命周期由 BASE 源事件驱动，SUPPORT 行删除不删读表子行、
        // 不清补列 → 直接忽略。
        if (isDelete) {
            log.info( "子 SUPPORT 删除事件忽略（子行由 BASE 管理）, table={}, projectionCode={}, aggregateId={}",
                    extraBinding.table(), plan.projectionCode(), aggregateId);
            CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(new SnapshotNode(Map.of(), Map.of()))
                    .ownerVersion(null)
                    .build();
        }

        String lineKey = afterImage != null
                ? String.valueOf(getValue(afterImage, extraBinding.joinColumn()))
                : null;
        if (lineKey == null || "null".equalsIgnoreCase(lineKey)) {
            log.warn( "行扩展表变更无法定位父行, table={}, fkCol={}, 忽略",
                    extraBinding.table(), extraBinding.joinColumn());
            CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(new SnapshotNode(Map.of(), Map.of()))
                    .ownerVersion(null)
                    .build();
        }

        // 不再回溯源库子行/根表（loadParentLineData/loadHeaderFromSource）：仅依赖 binlog 快照
        // 构造补列；子行是否存在由 Writer 端 upsertOrDeleteLine(updateOnly) 实测，不存在 → 忽略。
        MergePolicy policy = childNode.mergePolicy() != null ? childNode.mergePolicy() : MergePolicy.PRIMARY_WINS;
        Map<String, Object> supportCols = buildSupportColumns(
                resolveBaseTargetColumns(childNode), afterImage, extraBinding, policy, childNode);
        if (supportCols.isEmpty()) {
            log.info( "子 SUPPORT 补列为空, 忽略, table={}, projectionCode={}, aggregateId={}",
                    extraBinding.table(), plan.projectionCode(), aggregateId);
            CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);
            return SnapshotResult.<SnapshotNode>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot(new SnapshotNode(Map.of(), Map.of()))
                    .ownerVersion(null)
                    .build();
        }
        // 保留子行定位列（租户/外键/唯一键），供 Writer 按 UPDATE 定位
        Map<String, Object> lineData = new LinkedHashMap<>(supportCols);
        lineData.put(childNode.tenantColumn(), tenantId);
        lineData.put(childNode.foreignKeyColumn(), lineKey);
        for (String uk : childNode.uniqueKeyColumns()) {
            Object v = getValue(afterImage, uk);
            if (v != null) {
                lineData.put(uk, v);
            }
        }
        lineData.put(SnapshotNode.DELTA_MARKER, true);
        lineData.put(SnapshotNode.SUPPORT_PATCH_MARKER, true);
        // 无租户列 SUPPORT 源表：补列按 joinKey 直接定位子行，省略租户谓词。
        if (!extraBinding.hasTenantColumn()) {
            String locatorCol = extraBinding.joinColumn();
            if (locatorCol != null && lineKey != null) {
                lineData.put(SnapshotNode.SUPPORT_PATCH_LOCATOR, Map.of(locatorCol, lineKey));
            }
        }

        Map<TargetNode, List<SnapshotNode>> children = new LinkedHashMap<>();
        children.put(childNode, List.of(new SnapshotNode(lineData, Map.of())));
        CdcEventHolder.remove(plan.projectionCode(), tenantId, aggregateId);

        log.info( "行扩展表 SUPPORT 补列 delta, parentTable={}, extraTable={}, lineKey={}",
                childNode.table(), extraBinding.table(), lineKey);

        return SnapshotResult.<SnapshotNode>builder()
                .outcome(SnapshotOutcome.READY)
                .snapshot(new SnapshotNode(Map.of(), children))
                .ownerVersion(null)
                .build();
    }

    private Object getValue(Map<String, Object> row, String columnName) {
        if (row == null || columnName == null) return null;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(columnName)) return entry.getValue();
        }
        return null;
    }

    private record DefaultTransformContext(
            Map<String, Object> currentRow, Long tenantId, String aggregateId
    ) implements TransformContext {}
}
