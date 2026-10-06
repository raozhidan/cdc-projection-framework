package pi.bullet.cdc.projection.jdbc;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import pi.bullet.cdc.projection.mapping.ir.ColumnRule;
import pi.bullet.cdc.projection.mapping.ir.TargetNode;
import pi.bullet.cdc.projection.mapping.ir.WatermarkPolicy;
import pi.bullet.cdc.projection.mapping.transform.FieldMapping;
import pi.bullet.cdc.projection.mapping.schema.ColumnDefinition;
import pi.bullet.cdc.projection.mapping.schema.TableSchema;
import pi.bullet.cdc.projection.model.ProjectionWriteResult;
import pi.bullet.cdc.projection.spi.ProjectionBound;
import pi.bullet.cdc.projection.spi.QueryWriter;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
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
 * 聚合模式递归写入器：根节点 CAS + 子节点 DELETE/INSERT，全在同一事务内。
 *
 * @author bullet
 */
public class AggregateJdbcQueryWriter implements QueryWriter<SnapshotNode>, ProjectionBound {
    private static final Logger log = LoggerFactory.getLogger(AggregateJdbcQueryWriter.class);
    /**
     * DSL 未声明时的默认水位三元组列名，仅用于快照列过滤（isWatermarkColumn）。
     */
    private static final WatermarkPolicy DEFAULT_WATERMARK = new WatermarkPolicy("applied_owner_version", "applied_revision", "applied_writer_epoch");
    private final JdbcProjectionPlan plan;
    private final JdbcTemplate queryJdbcTemplate;
    private final TransactionTemplate queryTransactionTemplate;
    /**
     * 快照指纹缓存：用于跳过无变化的子表三路合并。
     *
     * <p>key = tenantId:aggregateId:childTable, value = 上次快照的指纹。
     * 使用 ThreadLocal 保证线程安全，每次事务结束后清理。</p>
     */
    private final ThreadLocal<Map<String, String>> snapshotFingerprintCache = ThreadLocal.withInitial(java.util.HashMap::new);

    public AggregateJdbcQueryWriter(JdbcProjectionPlan plan, JdbcTemplate queryJdbcTemplate, TransactionTemplate queryTransactionTemplate) {
        this.plan = plan;
        this.queryJdbcTemplate = queryJdbcTemplate;
        this.queryTransactionTemplate = queryTransactionTemplate;
    }

    @Override
    public String getProjectionCode() {
        return plan.projectionCode();
    }

    @Override
    public ProjectionWriteResult write(Long tenantId, String aggregateId, SnapshotNode snapshot, Long candidateOwnerVersion, Long candidateRevision, Integer candidateWriterEpoch) {
        if (snapshot == null) {
            return ProjectionWriteResult.technicalFailure("SNAPSHOT_NULL");
        }
        int epoch = candidateWriterEpoch == null ? 0 : candidateWriterEpoch;
        long revision = candidateRevision == null ? 0L : candidateRevision;
        try {
            return queryTransactionTemplate.execute(status -> {
                // 根删除标记必须最先分发：空头数据 + 子 delta 的既有分支会把删除吞掉，
                // 导致源库已删聚合的读模型头/子行永久残留（D1）。
                if (isRootDelete(snapshot)) {
                    return writeRootDelete(tenantId, aggregateId);
                }
                boolean hasHeaderData = snapshot.getData() != null && !snapshot.getData().isEmpty();
                // 检查是否携带行级 delta 标记：
                // __delete__ = 单行删除；__delta__ = 单行 INSERT/UPDATE upsert。
                // 两者都必须走单行增量路径——三路合并按"旧有新无 → DELETE"语义
                // 会把快照未包含的兄弟行全部误删
                boolean hasLineDelta = hasLineDelta(snapshot);
                if (!hasHeaderData) {
                    // 纯子表增量（无头表数据）：只处理子表 delta + 推进水位
                    return writeIncremental(snapshot, tenantId, aggregateId, candidateOwnerVersion, revision, epoch);
                }
                if (hasLineDelta) {
                    // 含行级 delta 标记：子表单行 upsert/delete + 头表全量写入 + 汇总重算
                    return writeMixedIncremental(snapshot, tenantId, aggregateId, candidateOwnerVersion, revision, epoch);
                }
                // 全量模式（含头表数据 + 完整子表快照）：
                // 先子表三路合并（自动处理 INSERT/UPDATE/无变化），后头表全量写入，
                // 最后重算头表汇总字段（加载期聚合值在子表写入前计算，必然滞后一轮）
                // SUPPORT 补列标记：Loader 侧已剔除冲突列，只允许对已存在的读表行做
                // 列级 UPDATE（行不存在忽略），禁止 UPSERT 建行——行创建/删除只由 BASE 驱动。
                boolean supportPatch = snapshot.getData().containsKey(SnapshotNode.SUPPORT_PATCH_MARKER);
                ProjectionWriteResult childResult = writeChildNodes(plan.root(), snapshot, tenantId, aggregateId);
                if (!childResult.isApplied()) {
                    return childResult;
                }
                ProjectionWriteResult rootResult = writeRootNode(plan.root(), tenantId, aggregateId, snapshot.getData(), candidateOwnerVersion, revision, epoch, supportPatch);
                if (rootResult.isApplied()) {
                    // 幂等重放/旧水位拒绝时无需重算：首次应用时已重算过
                    recalculateHeaderAggregates(tenantId, aggregateId);
                }
                return rootResult;
            });
        } catch (DataAccessException e) {
            log.warn("聚合写入技术失败将重试, projectionCode={}, tenantId={}, aggregateId={}, 异常={}", plan.projectionCode(), tenantId, aggregateId, e.getMessage());
            return ProjectionWriteResult.technicalFailure("QUERY_WRITE_FAILED:" + e.getMessage());
        }
    }

    /**
     * 判断快照中是否包含行级 delta 标记（{@code __delete__} 或 {@code __delta__}）。
     *
     * <p>标记行不是完整子表快照，只是 CDC afterImage 构建的单行数据。
     * 三路合并按"旧有新无 → DELETE"语义会把快照未包含的兄弟行全部误删，
     * 因此任何标记行都必须路由到单行增量路径（upsert 或按唯一键删除）。
     * 不带标记的子表数据才视为全量快照，由三路合并自动决定 INSERT/UPDATE/DELETE。</p>
     */
    private boolean hasLineDelta(SnapshotNode snapshot) {
        if (snapshot.getChildren() == null || snapshot.getChildren().isEmpty()) {
            return false;
        }
        for (List<SnapshotNode> childSnapshots : snapshot.getChildren().values()) {
            if (childSnapshots == null) continue;
            for (SnapshotNode cs : childSnapshots) {
                Map<String, Object> d = cs.getData();
                if (d != null && (d.containsKey(SnapshotNode.DELETE_MARKER) || d.containsKey(SnapshotNode.DELTA_MARKER))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 快照是否为「源库聚合头已删除」语义。
     */
    private boolean isRootDelete(SnapshotNode snapshot) {
        return snapshot.getData() != null && snapshot.getData().containsKey(SnapshotNode.ROOT_DELETE_MARKER);
    }

    /**
     * 根删除：删除读表头行，并按外键连带清理该聚合名下全部子行（含后代）。
     *
     * <p>幂等：头行已不存在时直接返回 IDEMPOTENT，不报错、不重投。</p>
     */
    private ProjectionWriteResult writeRootDelete(Long tenantId, String aggregateId) {
        TargetNode root = plan.root().target();
        boolean withTenant = tenantScoped(tenantId, root.tenantColumn());
        // 先读出头行：子表外键值可能不是聚合键本身（如引用头表 id），需从头行解析；
        // 同时以头行存在性保证删除幂等。
        StringBuilder selectSql = new StringBuilder("SELECT * FROM ").append(root.qualifiedName()).append(" WHERE ");
        if (withTenant) {
            selectSql.append(root.tenantColumn()).append(" = ? AND ");
        }
        selectSql.append(root.uniqueKeyColumns().get(0)).append(" = ?");
        List<Object> selectArgs = new ArrayList<>(2);
        if (withTenant) {
            selectArgs.add(tenantId);
        }
        selectArgs.add(aggregateId);
        List<Map<String, Object>> rows = queryJdbcTemplate.queryForList(selectSql.toString(), selectArgs.toArray());
        if (rows.isEmpty()) {
            log.info("根删除幂等命中（读表头行不存在）, projectionCode={}, tenantId={}, aggregateId={}", plan.projectionCode(), tenantId, aggregateId);
            return ProjectionWriteResult.idempotent();
        }
        Map<String, Object> headerRow = rows.get(0);
        // 先清后代，再删头行，全在同一事务内
        deleteDescendants(root, tenantId, aggregateId, headerRow);
        StringBuilder deleteSql = new StringBuilder("DELETE FROM ").append(root.qualifiedName()).append(" WHERE ");
        if (withTenant) {
            deleteSql.append(root.tenantColumn()).append(" = ? AND ");
        }
        deleteSql.append(root.uniqueKeyColumns().get(0)).append(" = ?");
        queryJdbcTemplate.update(deleteSql.toString(), selectArgs.toArray());
        log.info("根删除已应用（头行+子行）, projectionCode={}, tenantId={}, aggregateId={}", plan.projectionCode(), tenantId, aggregateId);
        return ProjectionWriteResult.applied();
    }

    /**
     * 删除某子目标在父外键下的全部行，并递归清理其后代。
     *
     * <p>用于根删除级联与「全量快照显式 0 行」的残留清理（D4）。
     * 按「租户 + 外键」定位是此处的正确语义：快照已明确该外键下不再有行。</p>
     */
    private void deleteChildSubtree(TargetNode childNode, Long tenantId, String fkValue) {
        boolean withTenant = tenantScoped(tenantId, childNode.tenantColumn());
        StringBuilder selectSql = new StringBuilder("SELECT * FROM ").append(childNode.qualifiedName()).append(" WHERE ");
        if (withTenant) {
            selectSql.append(childNode.tenantColumn()).append(" = ? AND ");
        }
        selectSql.append(childNode.foreignKeyColumn()).append(" = ?");
        List<Object> args = new ArrayList<>(2);
        if (withTenant) {
            args.add(tenantId);
        }
        args.add(fkValue);
        List<Map<String, Object>> rows = queryJdbcTemplate.queryForList(selectSql.toString(), args.toArray());
        for (Map<String, Object> row : rows) {
            deleteDescendants(childNode, tenantId, fkValue, row);
        }
        StringBuilder deleteSql = new StringBuilder("DELETE FROM ").append(childNode.qualifiedName()).append(" WHERE ");
        if (withTenant) {
            deleteSql.append(childNode.tenantColumn()).append(" = ? AND ");
        }
        deleteSql.append(childNode.foreignKeyColumn()).append(" = ?");
        int n = queryJdbcTemplate.update(deleteSql.toString(), args.toArray());
        log.info("子树按外键清理, table={}, tenantId={}, fkValue={}, 删除行数={}", childNode.qualifiedName(), tenantId, fkValue, n);
    }

    /**
     * 递归删除 {@code node} 的全部后代行（不含 node 自身）。
     */
    private void deleteDescendants(TargetNode node, Long tenantId, String fkValue, Map<String, Object> nodeData) {
        if (node.children() == null || node.children().isEmpty()) {
            return;
        }
        for (TargetNode child : node.children()) {
            Object childFk = getValue(nodeData, child.foreignKeyColumn());
            String childFkValue = childFk != null ? String.valueOf(childFk) : fkValue;
            deleteChildSubtree(child, tenantId, childFkValue);
        }
    }

    /**
     * 混合增量写入：子表用增量 upsert/delete（避免误删其他行），
     * 头表用全量 writeRootNode（保证扩展表列同步写入宽表），
     * 最后重算头表汇总字段（顺序不能颠倒：加载期聚合值滞后，写入后必须以行读表现值重算覆盖）。
     */
    private ProjectionWriteResult writeMixedIncremental(SnapshotNode snapshot, Long tenantId, String aggregateId, Long candidateOwnerVersion, long revision, int epoch) {
        // 1. 处理行级 delta（单行 upsert/delete）。
        // 遍历快照实际携带的子节点（而非 rootTarget.children()），
        // 使任意深度的子表/孙表 delta 都能命中
        for (Map.Entry<TargetNode, List<SnapshotNode>> entry : snapshot.getChildren().entrySet()) {
            TargetNode childNode = entry.getKey();
            List<SnapshotNode> deltas = entry.getValue();
            if (deltas == null || deltas.isEmpty()) continue;
            for (SnapshotNode delta : deltas) {
                Map<String, Object> deltaData = delta.getData();
                if (deltaData == null || deltaData.isEmpty()) continue;
                String fkValue = getValue(deltaData, childNode.foreignKeyColumn()) != null ? String.valueOf(getValue(deltaData, childNode.foreignKeyColumn())) : aggregateId;
                if (deltaData.containsKey(SnapshotNode.DELETE_MARKER)) {
                    upsertOrDeleteLine(childNode, tenantId, fkValue, deltaData, true, false);
                } else {
                    boolean patchOnly = deltaData.containsKey(SnapshotNode.SUPPORT_PATCH_MARKER);
                    upsertOrDeleteLine(childNode, tenantId, fkValue, deltaData, false, patchOnly);
                }
            }
        }
        // 2. 全量写入头表（含扩展表列），走 CAS 水位保护。
        //    supportPatch 由快照是否含 SUPPORT 补列标记决定：含则只 UPDATE 补列（不 INSERT 建行），
        //    与单事件 SUPPORT 根补列语义一致——避免「SUPPORT 根补列 + 子行 delta」同序列时
        //    误把根补列当全量 UPSERT 写入（可能把缺省列刷成 NULL 或误建半空行）。
        boolean rootSupportPatch = snapshot.getData().containsKey(SnapshotNode.SUPPORT_PATCH_MARKER);
        ProjectionWriteResult rootResult = writeRootNode(plan.root(), tenantId, aggregateId, snapshot.getData(), candidateOwnerVersion, revision, epoch, rootSupportPatch);
        // 3. 重算头表汇总字段：行数据已落读表，以读表现值重算覆盖加载期滞后值。
        // 幂等重放/旧水位拒绝时无需重算：首次应用时已重算过
        if (rootResult.isApplied()) {
            recalculateHeaderAggregates(tenantId, aggregateId);
        }
        return rootResult;
    }

    /**
     * 增量写入：处理子表 delta（upsert 或 delete 单行）+ 重算头表汇总字段。
     *
     * <p>由 IncrementalAggregateJdbcLoader 的纯子表 delta 触发（root data 为空）。
     * 只推进水位，不写头表业务列。</p>
     */
    private ProjectionWriteResult writeIncremental(SnapshotNode snapshot, Long tenantId, String aggregateId, Long candidateOwnerVersion, long revision, int epoch) {
        // 遍历快照实际携带的子节点（而非 rootTarget.children()），任意深度 delta 均可命中
        for (Map.Entry<TargetNode, List<SnapshotNode>> entry : snapshot.getChildren().entrySet()) {
            TargetNode childNode = entry.getKey();
            List<SnapshotNode> deltas = entry.getValue();
            if (deltas == null || deltas.isEmpty()) continue;
            for (SnapshotNode delta : deltas) {
                Map<String, Object> deltaData = delta.getData();
                if (deltaData == null || deltaData.isEmpty()) continue;
                String fkValue = getValue(deltaData, childNode.foreignKeyColumn()) != null ? String.valueOf(getValue(deltaData, childNode.foreignKeyColumn())) : aggregateId;
                if (deltaData.containsKey(SnapshotNode.DELETE_MARKER)) {
                    // DELETE：按唯一键删除该行
                    upsertOrDeleteLine(childNode, tenantId, fkValue, deltaData, true, false);
                } else {
                    // INSERT/UPDATE：按唯一键 upsert 该行（SUPPORT 补列 → 只 UPDATE 不 INSERT）
                    boolean patchOnly = deltaData.containsKey(SnapshotNode.SUPPORT_PATCH_MARKER);
                    upsertOrDeleteLine(childNode, tenantId, fkValue, deltaData, false, patchOnly);
                }
            }
        }
        // CAS 更新头表水位（头表数据可能不变，但水位要推进）。
        // 水位强校验未启用（watermark 为 null）时跳过水位推进，直接视为已应用；
        // 幂等重放/旧水位拒绝时不重算汇总：首次应用时已按读表现值重算过
        ProjectionWriteResult watermarkResult = watermarkEnabled() ? advanceWatermark(tenantId, aggregateId, candidateOwnerVersion, revision, epoch) : ProjectionWriteResult.applied();
        // 重算头表汇总字段（如果有 aggregate-fields 配置）：行数据已落读表，
        // 以读表现值重算覆盖加载期滞后值
        if (watermarkResult.isApplied()) {
            recalculateHeaderAggregates(tenantId, aggregateId);
        }
        return watermarkResult;
    }

    /**
     * 单行 upsert 或 delete。
     */
    private void upsertOrDeleteLine(TargetNode childNode, Long tenantId, String fkValue, Map<String, Object> data, boolean isDelete, boolean updateOnly) {
        if (isDelete) {
            // 按唯一键删除；tenantId<=0（无租户）时省略租户谓词，仅按外键 + 唯一键定位
            boolean withTenant = tenantScoped(tenantId, childNode.tenantColumn());
            StringBuilder sql = new StringBuilder("DELETE FROM ");
            sql.append(childNode.qualifiedName());
            sql.append(" WHERE ");
            if (withTenant) {
                sql.append(childNode.tenantColumn()).append(" = ? AND ");
            }
            sql.append(childNode.foreignKeyColumn()).append(" = ?");
            for (String uk : childNode.uniqueKeyColumns()) {
                sql.append(" AND ").append(uk).append(" = ?");
            }
            List<Object> args = new ArrayList<>();
            if (withTenant) {
                args.add(tenantId);
            }
            args.add(fkValue);
            for (String uk : childNode.uniqueKeyColumns()) {
                args.add(getValue(data, uk));
            }
            queryJdbcTemplate.update(sql.toString(), args.toArray());
            log.info("增量删除行, table={}, tenantId={}, fkValue={}", childNode.qualifiedName(), tenantId, fkValue);
        } else if (updateOnly) {
            // SUPPORT 补列：只 UPDATE 已存在的子行，不 INSERT 建行（子行由 BASE 事件建）。
            // 子行不存在 → 影响行数 0 → 忽略，不报错、不重投。
            JdbcNodePlan childPlan = plan.childPlan(childNode);
            TableSchema childTargetSchema = childPlan == null ? null : childPlan.targetSchema();
            Map<String, Object> lowerIndex = toLowerIndex(data);
            List<String> writeCols;
            if (childTargetSchema != null) {
                writeCols = collectTargetDrivenColumns(childTargetSchema, lowerIndex, childNode);
            } else {
                writeCols = collectSourceDrivenColumns(data, childNode.tenantColumn(), childNode.foreignKeyColumn(), childNode.uniqueKeyColumns());
            }
            List<String> updateCols = new ArrayList<>(writeCols.size());
            for (String col : writeCols) {
                boolean locator = col.equalsIgnoreCase(childNode.tenantColumn()) || col.equalsIgnoreCase(childNode.foreignKeyColumn()) || childNode.uniqueKeyColumns().stream().anyMatch(uk -> uk.equalsIgnoreCase(col));
                if (locator || isUpdateExcluded(childTargetSchema, col)) {
                    continue;
                }
                updateCols.add(col);
            }
            Map<String, Object> locator = extractSupportPatchLocator(data);
            if (locator != null) {
                // 定位列（joinKey）只用于 WHERE，不写 SET
                updateCols.removeIf(c -> locator.containsKey(c));
            }
            if (updateCols.isEmpty()) {
                return;
            }
            StringBuilder sql = new StringBuilder("UPDATE ").append(childNode.qualifiedName()).append(" SET ");
            sql.append(String.join(" = ?, ", updateCols)).append(" = ?");
            sql.append(" WHERE ");
            List<Object> args = new ArrayList<>(updateCols.size());
            for (String col : updateCols) {
                args.add(getFromIndex(lowerIndex, col));
            }
            if (locator != null && !locator.isEmpty()) {
                // 无租户 SUPPORT 补列：按 joinKey 定位，省略租户与外键谓词（joinKey 全局唯一）
                boolean first = true;
                for (Map.Entry<String, Object> e : locator.entrySet()) {
                    if (!first) sql.append(" AND ");
                    sql.append(e.getKey()).append(" = ?");
                    args.add(e.getValue());
                    first = false;
                }
            } else {
                // tenantId<=0（无租户）时省略租户谓词，仅按外键定位
                boolean withTenant = tenantScoped(tenantId, childNode.tenantColumn());
                if (withTenant) {
                    sql.append(childNode.tenantColumn()).append(" = ?");
                    args.add(tenantId);
                    sql.append(" AND ");
                }
                sql.append(childNode.foreignKeyColumn()).append(" = ?");
                args.add(fkValue);
            }
            for (String uk : childNode.uniqueKeyColumns()) {
                Object ukVal = getFromIndex(lowerIndex, uk);
                if (ukVal == null) {
                    // 补列数据未携带该 UK：追加 uk=NULL 会使 WHERE 恒假（SQL 三值逻辑），
                    // 扩展表列变更静默丢更新（D2）。仅当确实携带非空 UK 时才收窄定位；
                    // 否则按「租户 + 外键」或 joinKey 定位器定位。
                    continue;
                }
                sql.append(" AND ").append(uk).append(" = ?");
                args.add(ukVal);
            }
            int n = queryJdbcTemplate.update(sql.toString(), args.toArray());
            log.info("SUPPORT 补列子行已应用, table={}, tenantId={}, fkValue={}, 按定位列={}, 更新行数={}, 补列数={}", childNode.qualifiedName(), tenantId, fkValue, locator != null, n, updateCols.size());
        } else {
            // INSERT 新行或按目标表唯一键原子更新，避免 DELETE + INSERT 的并发唯一键竞态。
            JdbcNodePlan childPlan = plan.childPlan(childNode);
            TableSchema childTargetSchema = childPlan == null ? null : childPlan.targetSchema();
            Map<String, Object> lowerIndex = toLowerIndex(data);
            List<String> writeCols;
            if (childTargetSchema != null) {
                writeCols = collectTargetDrivenColumns(childTargetSchema, lowerIndex, childNode);
            } else {
                writeCols = collectSourceDrivenColumns(data, childNode.tenantColumn(), childNode.foreignKeyColumn(), childNode.uniqueKeyColumns());
            }
            String insertSql = buildNodeUpsertSql(childNode, writeCols, childTargetSchema);
            List<Object> args = new ArrayList<>();
            for (String col : writeCols) {
                if (col.equalsIgnoreCase(childNode.tenantColumn())) {
                    args.add(tenantId);
                } else if (col.equalsIgnoreCase(childNode.foreignKeyColumn())) {
                    args.add(fkValue);
                } else {
                    args.add(getFromIndex(lowerIndex, col));
                }
            }
            queryJdbcTemplate.update(insertSql, args.toArray());
            log.info("增量 upsert 行, table={}, tenantId={}, fkValue={}, cols={}", childNode.qualifiedName(), tenantId, fkValue, writeCols.size());
        }
    }

    private String buildNodeUpsertSql(TargetNode node, List<String> writeCols, TableSchema targetSchema) {
        StringBuilder sql = new StringBuilder(buildNodeInsertSql(node, writeCols));
        List<String> updates = new ArrayList<>();
        for (String col : writeCols) {
            boolean locator = col.equalsIgnoreCase(node.tenantColumn()) || col.equalsIgnoreCase(node.foreignKeyColumn()) || node.uniqueKeyColumns().stream().anyMatch(uk -> uk.equalsIgnoreCase(col));
            if (!locator && !isUpdateExcluded(targetSchema, col)) {
                updates.add(col + " = VALUES(" + col + ")");
            }
        }
        if (!updates.isEmpty()) {
            sql.append(" ON DUPLICATE KEY UPDATE ").append(String.join(", ", updates));
        }
        return sql.toString();
    }

    /**
     * 重算头表汇总字段：批量聚合 + 单次 UPDATE，避免 N 次查询 + N 次更新的性能瓶颈。
     *
     * <p>优化前：N 个聚合字段产生 N 次 SELECT + N 次 UPDATE。
     * 优化后：按来源表分组，每个来源表 1 次 SELECT（查询所有聚合值）+ 1 次 UPDATE（更新所有字段）。</p>
     */
    private void recalculateHeaderAggregates(Long tenantId, String aggregateId) {
        TargetNode rootTarget = plan.root().target();
        if (rootTarget.columnRules() == null) return;
        // 按来源表分组聚合字段
        Map<String, List<AggregateFieldDef>> aggregatesBySource = new LinkedHashMap<>();
        for (ColumnRule rule : rootTarget.columnRules()) {
            if (rule.transformChain() == null || rule.transformChain().isEmpty()) continue;
            for (FieldMapping.TransformStep step : rule.transformChain()) {
                if (!"aggregate".equals(step.config().type())) continue;
                String function = step.config().getString("function");
                String sourceQueryTable = step.config().getString("source-query-table");
                String fkColumn = step.config().getString("source-foreign-key-column");
                String tenantCol = step.config().getString("source-tenant-column", "tenant_id");
                if (function == null || sourceQueryTable == null || fkColumn == null) continue;
                // 聚合函数片段与标识符直接内插进 SQL 文本，必须先过白名单校验防注入
                try {
                    SqlIdentifiers.requireSafeAggregateFunction(function);
                    SqlIdentifiers.requireSafe(sourceQueryTable);
                    SqlIdentifiers.requireSafe(tenantCol);
                    SqlIdentifiers.requireSafe(fkColumn);
                } catch (IllegalArgumentException e) {
                    log.warn("汇总字段配置不安全已跳过, field={}, reason={}", rule.targetColumn(), e.getMessage());
                    continue;
                }
                String sourceKey = sourceQueryTable + ":" + tenantCol + ":" + fkColumn;
                aggregatesBySource.computeIfAbsent(sourceKey, k -> new ArrayList<>()).add(new AggregateFieldDef(rule.targetColumn(), function, sourceQueryTable, fkColumn, tenantCol));
            }
        }
        if (aggregatesBySource.isEmpty()) {
            return;
        }
        // 批量聚合：每个来源表一次 SELECT + 一次 UPDATE
        for (Map.Entry<String, List<AggregateFieldDef>> entry : aggregatesBySource.entrySet()) {
            List<AggregateFieldDef> fields = entry.getValue();
            if (fields.isEmpty()) continue;
            AggregateFieldDef first = fields.get(0);
            try {
                // 构建批量 SELECT：SELECT COALESCE(COUNT(*), 0) as f1, COALESCE(SUM(amount), 0) as f2, ...
                StringBuilder selectSql = new StringBuilder("SELECT ");
                List<String> selectClauses = new ArrayList<>();
                for (int i = 0; i < fields.size(); i++) {
                    AggregateFieldDef field = fields.get(i);
                    selectClauses.add("COALESCE(" + field.function + ", 0) as agg_" + i);
                }
                // tenantId<=0（无租户）时省略租户谓词，仅按来源外键列定位
                boolean withTenant = tenantScoped(tenantId, first.tenantColumn);
                selectSql.append(String.join(", ", selectClauses));
                selectSql.append(" FROM ").append(first.sourceQueryTable);
                selectSql.append(" WHERE ");
                if (withTenant) {
                    selectSql.append(first.tenantColumn).append(" = ? AND ");
                }
                selectSql.append(first.fkColumn).append(" = ?");
                // 批量查询聚合值
                List<Object> selectArgs = new ArrayList<>(2);
                if (withTenant) {
                    selectArgs.add(tenantId);
                }
                selectArgs.add(aggregateId);
                Map<String, Object> aggResults = queryJdbcTemplate.queryForMap(selectSql.toString(), selectArgs.toArray());
                // 构建批量 UPDATE：UPDATE header SET f1=?, f2=?, f3=? WHERE ...
                StringBuilder updateSql = new StringBuilder("UPDATE ");
                updateSql.append(plan.root().target().qualifiedName()).append(" SET ");
                List<String> setClauses = new ArrayList<>();
                List<Object> updateArgs = new ArrayList<>();
                for (int i = 0; i < fields.size(); i++) {
                    AggregateFieldDef field = fields.get(i);
                    setClauses.add(field.targetColumn + " = ?");
                    updateArgs.add(aggResults.get("agg_" + i));
                }
                updateSql.append(String.join(", ", setClauses));
                boolean rootWithTenant = tenantScoped(tenantId, plan.root().target().tenantColumn());
                updateSql.append(" WHERE ");
                if (rootWithTenant) {
                    updateSql.append(plan.root().target().tenantColumn()).append(" = ? AND ");
                }
                updateSql.append(plan.root().target().uniqueKeyColumns().get(0)).append(" = ?");
                if (rootWithTenant) {
                    updateArgs.add(tenantId);
                }
                updateArgs.add(aggregateId);
                // 批量更新
                queryJdbcTemplate.update(updateSql.toString(), updateArgs.toArray());
                log.info("批量汇总字段重算, projectionCode={}, sourceTable={}, fieldCount={}, values={}", plan.projectionCode(), first.sourceQueryTable, fields.size(), aggResults);
            } catch (Exception e) {
                log.warn("批量汇总字段重算失败, sourceTable={}, fieldCount={}, error={}", first.sourceQueryTable, fields.size(), e.getMessage());
                // 降级：逐个字段重算
                for (AggregateFieldDef field : fields) {
                    recalculateSingleAggregate(tenantId, aggregateId, field);
                }
            }
        }
    }

    /**
     * 单个聚合字段重算（降级路径）。
     */
    private void recalculateSingleAggregate(Long tenantId, String aggregateId, AggregateFieldDef field) {
        try {
            // tenantId<=0（无租户）时省略租户谓词，仅按来源外键列定位
            boolean withTenant = tenantScoped(tenantId, field.tenantColumn);
            StringBuilder aggSql = new StringBuilder("SELECT COALESCE(").append(field.function).append(", 0) FROM ").append(field.sourceQueryTable).append(" WHERE ");
            if (withTenant) {
                aggSql.append(field.tenantColumn).append(" = ? AND ");
            }
            aggSql.append(field.fkColumn).append(" = ?");
            List<Object> aggArgs = new ArrayList<>(2);
            if (withTenant) {
                aggArgs.add(tenantId);
            }
            aggArgs.add(aggregateId);
            Object aggValue = queryJdbcTemplate.queryForObject(aggSql.toString(), Object.class, aggArgs.toArray());
            boolean rootWithTenant = tenantScoped(tenantId, plan.root().target().tenantColumn());
            StringBuilder updateSql = new StringBuilder("UPDATE ").append(plan.root().target().qualifiedName()).append(" SET ").append(field.targetColumn).append(" = ?").append(" WHERE ");
            if (rootWithTenant) {
                updateSql.append(plan.root().target().tenantColumn()).append(" = ? AND ");
            }
            updateSql.append(plan.root().target().uniqueKeyColumns().get(0)).append(" = ?");
            List<Object> updateArgs = new ArrayList<>(3);
            updateArgs.add(aggValue);
            if (rootWithTenant) {
                updateArgs.add(tenantId);
            }
            updateArgs.add(aggregateId);
            queryJdbcTemplate.update(updateSql.toString(), updateArgs.toArray());
            log.info("单字段汇总重算, projectionCode={}, field={}, value={}", plan.projectionCode(), field.targetColumn, aggValue);
        } catch (Exception e) {
            log.warn("单字段汇总重算失败, field={}, error={}", field.targetColumn, e.getMessage());
        }
    }

    /**
     * 聚合字段定义。
     */
    private record AggregateFieldDef(String targetColumn, String function, String sourceQueryTable, String fkColumn, String tenantColumn) {
    }

    /**
     * 推进头表水位（即使头表数据未变，也要推进 revision）。
     *
     * <p>仅在启用水位强校验时调用（watermark 非 null）。</p>
     */
    private ProjectionWriteResult advanceWatermark(Long tenantId, String aggregateId, Long candidateOwnerVersion, long revision, int epoch) {
        // tenantId<=0（无租户）时省略租户谓词，仅按唯一键定位
        boolean withTenant = tenantScoped(tenantId, plan.root().target().tenantColumn());
        List<Object> lockArgs = new ArrayList<>(2);
        if (withTenant) {
            lockArgs.add(tenantId);
        }
        lockArgs.add(aggregateId);
        List<Map<String, Object>> rows = queryJdbcTemplate.queryForList(watermarkLockSql(withTenant), lockArgs.toArray());
        if (rows.isEmpty()) {
            // 头表不存在，需要先写入头表
            return ProjectionWriteResult.technicalFailure("HEADER_NOT_FOUND_FOR_INCREMENTAL");
        }
        Map<String, Object> row = rows.get(0);
        List<Object> candidate = watermarkValues(candidateOwnerVersion, revision, epoch);
        List<Object> applied = appliedWatermarkValues(row);
        int cmp = compareWatermark(candidate, applied);
        if (cmp == 0) {
            return ProjectionWriteResult.idempotent();
        }
        if (cmp < 0) {
            return ProjectionWriteResult.staleRejected();
        }
        // 只推进「候选值非 null」的水位维度（如 SUPPORT 变更不携带 BASE 根 owner_version 时，
        // 该维度既不参与 CAS 也不写入），不更新业务字段
        List<String> activeCols = activeWatermarkColumns(candidateOwnerVersion, revision, epoch);
        String setClause = activeCols.stream().map(c -> c + " = ?").collect(java.util.stream.Collectors.joining(", "));
        String sql = "UPDATE " + plan.root().target().qualifiedName() + " SET " + setClause + " WHERE ";
        if (withTenant) {
            sql += plan.root().target().tenantColumn() + " = ? AND ";
        }
        sql += plan.root().target().uniqueKeyColumns().get(0) + " = ?";
        List<Object> updateArgs = new ArrayList<>(activeWatermarkValues(candidateOwnerVersion, revision, epoch));
        if (withTenant) {
            updateArgs.add(tenantId);
        }
        updateArgs.add(aggregateId);
        queryJdbcTemplate.update(sql, updateArgs.toArray());
        log.info("增量模式水位推进, projectionCode={}, tenantId={}, aggregateId={}, " + "配置列={}, {} -> {}", plan.projectionCode(), tenantId, aggregateId, plan.watermark().configuredColumns(), applied, candidate);
        return ProjectionWriteResult.applied();
    }

    /**
     * 根节点写入：统一使用 UPSERT 语义。
     *
     * <p>同时适配全量模式和增量模式：</p>
     * <ul>
     *   <li>全量模式：snapshot 包含头表所有列 + 扩展表列，整体写入</li>
     *   <li>增量头表变更：snapshot 只包含头表 afterImage 中的列，UPSERT 只更新这些列</li>
     *   <li>增量扩展表变更：snapshot 包含头表定位列 + 变更扩展表的列，UPSERT 只补充扩展列</li>
     * </ul>
     *
     * <p>水位 CAS 通过 ON DUPLICATE KEY UPDATE 的 WHERE 条件保证
     * （需要 JDBC 连接串设置 useAffectedRows=true 才能准确判断 affected rows）。
     * 为了安全，仍用 SELECT FOR UPDATE + Java 水位比较作为主要路径，
     * UPSERT 仅在首次写入时使用（行不存在）。已有行走 UPDATE 部分列。</p>
     */
    private ProjectionWriteResult writeRootNode(JdbcNodePlan rootPlan, Long tenantId, String aggregateId, Map<String, Object> data, Long candidateOwnerVersion, long revision, int epoch, boolean updateOnly) {
        // 水位强校验未启用时不做锁读：watermarkLockSql 引用水位列，
        // 目标读表可能没有这三个列，SELECT 会直接失败。
        // rows 为空即走 UPSERT 分支——禁用模式下 UPSERT 的
        // ON DUPLICATE KEY UPDATE 天然覆盖「行已存在」场景，等价于部分列 UPDATE。
        // tenantId<=0（无租户）时省略租户谓词，仅按唯一键定位
        boolean withTenant = tenantScoped(tenantId, plan.root().target().tenantColumn());
        List<Object> lockArgs = new ArrayList<>(2);
        if (withTenant) {
            lockArgs.add(tenantId);
        }
        lockArgs.add(aggregateId);
        List<Map<String, Object>> rows = watermarkEnabled() ? queryJdbcTemplate.queryForList(watermarkLockSql(withTenant), lockArgs.toArray()) : List.of();
        // 激活水位列：剔除候选值为 null 的维度（如 SUPPORT 变更不携带 BASE 根 owner_version），
        // 这些维度既不参与 CAS 比较，也不写入 SET/VALUES，避免把读表根行的水位列置空。
        List<String> wmCols = watermarkEnabled() ? activeWatermarkColumns(candidateOwnerVersion, revision, epoch) : List.of();
        // 动态收集写入列：只写快照实际携带的业务列。
        // 全量模式 snapshot 包含所有列，行为不变；增量模式（头表 afterImage、
        // 扩展表事件）只包含变更表的列——缺失列不得进入 SET/VALUES，
        // 否则部分行镜像（binlog_row_image=MINIMAL）会把读表已有值刷成 NULL。
        // 租户列与唯一键列作为定位列始终保留；水位三元组由 buildArgs 追加
        List<String> writeCols = filterPresentColumns(collectAllWriteColumns(rootPlan, data), data);
        TableSchema targetSchema = rootPlan.targetSchema();
        if (rows.isEmpty()) {
            if (updateOnly) {
                // SUPPORT 补列语义：读表根行不存在 → 忽略，不 INSERT 建行（行由 BASE 事件建）。
                // 水位模式下行不存在已被锁读确认；非水位模式锁读为空不代表行不存在，
                // 以 UPDATE 影响行数实测存在性（0 行 → 忽略，不报错、不重投）。
                log.info("SUPPORT 补列且读表根行不存在，忽略, projectionCode={}, tenantId={}, aggregateId={}", plan.projectionCode(), tenantId, aggregateId);
                if (watermarkEnabled()) {
                    return ProjectionWriteResult.applied();
                }
                return applySupportPatchUpdate(tenantId, aggregateId, writeCols, data);
            }
            // 行不存在：UPSERT 插入新行（ON DUPLICATE KEY UPDATE 处理并发首插）。
            // INSERT 列含主键列（显式写源表主键值），ON DUPLICATE 分支排除主键
            String upsertSql = buildDynamicUpsertSql(writeCols, targetSchema, wmCols);
            return doInsert(targetSchema, upsertSql, writeCols, data, candidateOwnerVersion, revision, epoch, tenantId, aggregateId);
        }
        Map<String, Object> row = rows.get(0);
        List<Object> candidate = watermarkValues(candidateOwnerVersion, revision, epoch);
        List<Object> applied = appliedWatermarkValues(row);
        int cmp = compareWatermark(candidate, applied);
        // 候选水位是否含可比较维度（非 null）。SUPPORT 补列（updateOnly）不携带 BASE 根
        // owner_version，若投影水位仅含该维度（如只配 applied_owner_version 一列），候选水位将全为 null，
        // compareWatermark 恒返回 0，会被误判为幂等重放，导致补列 UPDATE 永不执行。
        // SUPPORT 补列是确定性业务列补丁、不参与水位推进，行已存在时应始终应用，
        // 故无可比较水位维度时跳过 CAS 幂等/拒收判定，直接走列级 UPDATE。
        boolean hasComparableWatermark = false;
        for (Object v : candidate) {
            if (v != null) {
                hasComparableWatermark = true;
                break;
            }
        }
        if (hasComparableWatermark) {
            if (cmp == 0) {
                return ProjectionWriteResult.idempotent();
            }
            if (cmp < 0) {
                return ProjectionWriteResult.staleRejected();
            }
        }
        // 行已存在：只 UPDATE 快照中实际携带的业务列 + 水位，不覆盖其他列。
        // writeCols 含 resolvedMappings 全量标准列（auto-map 下为源表全部同名列），
        // 若不裁剪，最小化 afterImage（如只带 main_status 的事件）会对未携带列
        // SET NULL，触发 NOT NULL 约束失败并覆盖读表已有值。
        // 主键列不进 SET：INSERT 已用源表主键值建行，UPDATE 改主键破坏源表一致性。
        // 租户列与唯一键列是 WHERE 定位列（buildDynamicUpdateSql 已硬编码进 WHERE），
        // 同样不得拼进 SET，否则生成 `UPDATE t SET tenant_id=?, order_no=?, biz=? WHERE
        // tenant_id=? AND order_no=?`——把定位列再写一遍，属无效但具误导性的 SQL。
        Map<String, Object> headerLowerIndex = toLowerIndex(data);
        List<String> updateCols = new ArrayList<>(writeCols.size());
        for (String col : writeCols) {
            if (isUpdateExcluded(targetSchema, col)) {
                continue;
            }
            boolean locator = col.equalsIgnoreCase(plan.root().target().tenantColumn()) || plan.root().target().uniqueKeyColumns().stream().anyMatch(k -> k.equalsIgnoreCase(col));
            if (locator) {
                continue;
            }
            if (headerLowerIndex.containsKey(col.toLowerCase(Locale.ROOT))) {
                updateCols.add(col);
            }
        }
        if (updateCols.isEmpty() && wmCols.isEmpty()) {
            // 快照除定位列（tenant/唯一键）外无可写业务列，也无水位可推进：无事可做，
            // 避免生成 `UPDATE t SET WHERE ...` 的非法 SQL。
            return ProjectionWriteResult.idempotent();
        }
        String updateSql = buildDynamicUpdateSql(updateCols, wmCols, withTenant);
        // buildArgs 只含 SET 部分（业务列 + 水位三元组，按目标列类型强转），
        // WHERE 子句的 tenant（有租户时）+ aggregateId 定位参数在此追加
        List<Object> updateArgs = new ArrayList<>(buildArgs(targetSchema, updateCols, data, candidateOwnerVersion, revision, epoch, tenantId, aggregateId));
        if (withTenant) {
            updateArgs.add(tenantId);
        }
        updateArgs.add(aggregateId);
        queryJdbcTemplate.update(updateSql, updateArgs.toArray());
        log.info("聚合头表写入已应用, projectionCode={}, tenantId={}, aggregateId={}, 写入列数={}", plan.projectionCode(), tenantId, aggregateId, updateCols.size());
        return ProjectionWriteResult.applied();
    }

    /**
     * SUPPORT 补列（非水位模式）：UPDATE 只写快照携带的补列，以影响行数实测读表行存在性。
     *
     * <p>非水位模式锁读为空不代表行不存在，必须用真实 UPDATE 的影响行数判断：
     * 0 行 = 读表根行不存在 → 忽略（不建行、不报错、不重投）。</p>
     */
    private ProjectionWriteResult applySupportPatchUpdate(Long tenantId, String aggregateId, List<String> writeCols, Map<String, Object> data) {
        Map<String, Object> locator = extractSupportPatchLocator(data);
        List<String> updateCols = new ArrayList<>(writeCols.size());
        for (String col : writeCols) {
            boolean locatorCol = col.equalsIgnoreCase(plan.root().target().tenantColumn()) || plan.root().target().uniqueKeyColumns().stream().anyMatch(k -> k.equalsIgnoreCase(col));
            if (locatorCol || isUpdateExcluded(plan.root().targetSchema(), col)) {
                continue;
            }
            if (locator != null && locator.containsKey(col)) {
                // 定位列只用于 WHERE，不写 SET
                continue;
            }
            updateCols.add(col);
        }
        if (updateCols.isEmpty()) {
            return ProjectionWriteResult.applied();
        }
        Map<String, Object> lowerIndex = toLowerIndex(data);
        List<Object> args = new ArrayList<>(updateCols.size());
        for (String col : updateCols) {
            args.add(getFromIndex(lowerIndex, col));
        }
        String sql;
        if (locator != null && !locator.isEmpty()) {
            // 无租户 SUPPORT 补列：仅按 joinKey 定位，省略租户谓词（joinKey 全局唯一）
            StringBuilder sb = new StringBuilder("UPDATE ").append(plan.root().target().qualifiedName()).append(" SET ").append(String.join(" = ?, ", updateCols)).append(" = ?").append(" WHERE ");
            boolean first = true;
            for (Map.Entry<String, Object> e : locator.entrySet()) {
                if (!first) sb.append(" AND ");
                sb.append(e.getKey()).append(" = ?");
                args.add(e.getValue());
                first = false;
            }
            sql = sb.toString();
        } else {
            // tenantId<=0（无租户）时省略租户谓词，仅按唯一键定位
            boolean withTenant = tenantScoped(tenantId, plan.root().target().tenantColumn());
            sql = buildDynamicUpdateSql(updateCols, List.of(), withTenant);
            if (withTenant) {
                args.add(tenantId);
            }
            args.add(aggregateId);
        }
        int n = queryJdbcTemplate.update(sql, args.toArray());
        log.info("SUPPORT 补列(非水位)已应用, projectionCode={}, tenantId={}, aggregateId={}, 按定位列={}, 更新行数={}, 补列数={}", plan.projectionCode(), tenantId, aggregateId, locator != null, n, updateCols.size());
        return ProjectionWriteResult.applied();
    }

    /**
     * 从快照数据中取出 SUPPORT 补列定位器（仅 {@code hasTenantColumn=false} 的 SUPPORT 绑定会设置）。
     *
     * @return 定位列→定位值映射；不存在或非 {@link SnapshotNode#SUPPORT_PATCH_LOCATOR} 时返回 {@code null}
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> extractSupportPatchLocator(Map<String, Object> data) {
        Object v = data.get(SnapshotNode.SUPPORT_PATCH_LOCATOR);
        if (v instanceof Map) {
            return (Map<String, Object>) v;
        }
        return null;
    }

    /**
     * 递归写入子节点：三路合并（SELECT 旧数据 → diff → 最小变更集写入）。
     *
     * <p>替代原 DELETE-ALL + INSERT-ALL 模式，避免写放大。
     * 100 行中 1 行变更 → 从 DELETE 100 + INSERT 100 降到 UPDATE 1。</p>
     */
    private ProjectionWriteResult writeChildNodes(JdbcNodePlan parentPlan, SnapshotNode parentSnapshot, Long tenantId, String aggregateId) {
        TargetNode parentNode = parentPlan.target();
        if (parentNode.children() == null || parentNode.children().isEmpty()) {
            return ProjectionWriteResult.applied();
        }
        for (TargetNode childNode : parentNode.children()) {
            List<SnapshotNode> childSnapshots = parentSnapshot.getChildrenOf(childNode);
            // 外键值从父数据取
            String fkValue = getValue(parentSnapshot.getData(), childNode.foreignKeyColumn()) != null ? String.valueOf(getValue(parentSnapshot.getData(), childNode.foreignKeyColumn())) : aggregateId;
            // 全量快照中该子目标「key 存在但 0 行」= 源库已明确清空该外键下的子行：
            // 必须按租户+外键删除读表残留（含后代），不能当作「未携带子表数据」跳过（D4）。
            // 头表增量快照的 children 不含该 key（getChildrenOf 返回空但 containsKey 为 false），
            // 保持不触碰子行的既有语义。
            boolean explicitEmpty = parentSnapshot.getChildren().containsKey(childNode) && childSnapshots.isEmpty();
            if (explicitEmpty) {
                deleteChildSubtree(childNode, tenantId, fkValue);
                String emptyFingerprintKey = buildFingerprintKey(tenantId, aggregateId, childNode.qualifiedName());
                snapshotFingerprintCache.get().put(emptyFingerprintKey,
                        SnapshotFingerprint.calculate(childSnapshots, childNode.uniqueKeyColumns()));
                log.info("全量快照显式 0 行，按外键清理残留子行, projectionCode={}, 子表={}, tenantId={}, fkValue={}",
                        plan.projectionCode(), childNode.qualifiedName(), tenantId, fkValue);
                continue;
            }
            // 收集写入列：以所有子行数据的列并集为基准，
            // 避免第一行缺少扩展表列时后续行的扩展列被丢弃
            JdbcNodePlan childPlan = plan.childPlan(childNode);
            TableSchema childTargetSchema = childPlan == null ? null : childPlan.targetSchema();
            List<String> writeCols = null;
            if (!childSnapshots.isEmpty()) {
                // 构建所有子行的列并集（小写 key 去重，保留首个出现的列名原始大小写）
                Map<String, Object> unionLower = new java.util.LinkedHashMap<>();
                Map<String, String> originalName = new java.util.LinkedHashMap<>();
                for (SnapshotNode cs : childSnapshots) {
                    if (cs.getData() == null || cs.getData().isEmpty()) continue;
                    for (Map.Entry<String, Object> e : cs.getData().entrySet()) {
                        if (e.getKey() == null || isInternalMarker(e.getKey())) continue;
                        String lower = e.getKey().toLowerCase(Locale.ROOT);
                        if (!unionLower.containsKey(lower)) {
                            unionLower.put(lower, e.getValue());
                            originalName.put(lower, e.getKey());
                        }
                    }
                }
                if (!unionLower.isEmpty()) {
                    if (childTargetSchema != null) {
                        writeCols = collectTargetDrivenColumns(childTargetSchema, unionLower, childNode);
                    } else {
                        // 降级：用并集中第一行的结构 + 并集列名兜底
                        writeCols = collectSourceDrivenColumnsFromUnion(originalName, childNode.tenantColumn(), childNode.foreignKeyColumn(), childNode.uniqueKeyColumns());
                    }
                }
            }
            if (writeCols == null || writeCols.isEmpty()) continue;
            // 三路合并优化：快照指纹比对，跳过无变化的子表
            List<String> uniqueKeys = childNode.uniqueKeyColumns();
            // 计算新快照的指纹
            String newFingerprint = SnapshotFingerprint.calculate(childSnapshots, uniqueKeys);
            // 从缓存获取上次指纹（基于 tenantId + aggregateId + childTable）
            String fingerprintKey = buildFingerprintKey(tenantId, aggregateId, childNode.qualifiedName());
            String oldFingerprint = snapshotFingerprintCache.get().get(fingerprintKey);
            // 指纹一致 → 快照未变化 → 跳过 SELECT 和 diff
            if (newFingerprint != null && !newFingerprint.isEmpty() && newFingerprint.equals(oldFingerprint)) {
                log.info("子表快照指纹匹配，跳过三路合并, projectionCode={}, 子表={}, 行数={}, fingerprint={}", plan.projectionCode(), childNode.qualifiedName(), childSnapshots.size(), newFingerprint.substring(0, Math.min(16, newFingerprint.length())));
                // 递归写入孙节点
                for (SnapshotNode childSnapshot : childSnapshots) {
                    ProjectionWriteResult gcResult = writeChildNodes(childPlan, childSnapshot, tenantId, fkValue);
                    if (!gcResult.isApplied()) {
                        return gcResult;
                    }
                }
                continue; // 跳过本层三路合并
            }
            // 新行先裁剪到该行实际写入列口径（定位列 + 并集∩行内拥有列），
            // 使 diff 比较与 oldRow（SELECT 写入列口径）完全对齐，
            // 避免源库独有列（读表没有的列）反复触发误判 UPDATE
            List<Map<String, Object>> newRows = new ArrayList<>();
            for (SnapshotNode cs : childSnapshots) {
                if (cs.getData() != null && !cs.getData().isEmpty()) {
                    Map<String, Object> lowerIdx = toLowerIndex(cs.getData());
                    List<String> rowCols = rowWriteColumns(writeCols, lowerIdx, childNode, uniqueKeys);
                    Map<String, Object> trimmed = new LinkedHashMap<>(rowCols.size());
                    for (String col : rowCols) {
                        trimmed.put(col, getFromIndex(lowerIdx, col));
                    }
                    newRows.add(trimmed);
                }
            }
            // SELECT 旧数据（只取写入列 + 唯一键列）
            List<Map<String, Object>> oldRows = selectExistingChildRows(childNode, tenantId, fkValue, writeCols, uniqueKeys);
            // 计算 diff
            LineTableMerger.MergeResult diff = LineTableMerger.diff(oldRows, newRows, uniqueKeys);
            // 按唯一键构建新数据索引（用于 UPDATE/DELETE 定位参数）
            Map<String, Map<String, Object>> newIndex = LineTableMerger.indexBy(newRows, uniqueKeys);
            // DELETE 旧行（按唯一键精确删除）
            if (!diff.toDelete().isEmpty()) {
                // tenantId<=0（无租户）时省略租户谓词，仅按外键 + 唯一键定位
                boolean withTenant = tenantScoped(tenantId, childNode.tenantColumn());
                String deleteByUkSql = buildDeleteByUniqueKeysSql(childNode, uniqueKeys, withTenant);
                for (Map<String, Object> oldRow : diff.toDelete()) {
                    List<Object> delArgs = new ArrayList<>();
                    if (withTenant) {
                        delArgs.add(tenantId);
                    }
                    delArgs.add(fkValue);
                    for (String uk : uniqueKeys) {
                        delArgs.add(getValue(oldRow, uk));
                    }
                    queryJdbcTemplate.update(deleteByUkSql, delArgs.toArray());
                }
            }
            // UPDATE 变更行
            // SET 子句按每行实际拥有的列动态生成（同列集合复用缓存 SQL）：
            // 快照中缺失的列不参与 SET，避免把目标读表已有值刷成 NULL
            // （典型场景：部分行的扩展表合并 miss 时，并集列不能强行写入这些行）
            if (!diff.toUpdate().isEmpty()) {
                // tenantId<=0（无租户）时省略租户谓词，仅按外键 + 唯一键定位
                boolean withTenant = tenantScoped(tenantId, childNode.tenantColumn());
                Map<String, String> updateSqlCache = new LinkedHashMap<>();
                for (LineTableMerger.UpdatePair pair : diff.toUpdate()) {
                    Map<String, Object> newRow = pair.newRow();
                    Map<String, Object> lowerIndex = toLowerIndex(newRow);
                    List<String> rowCols = rowWriteColumns(writeCols, lowerIndex, childNode, uniqueKeys);
                    String updateSql = updateSqlCache.computeIfAbsent(String.join(",", rowCols), k -> buildChildUpdateSql(childNode, rowCols, uniqueKeys, childTargetSchema, withTenant));
                    List<Object> updateArgs = new ArrayList<>();
                    // SET 子句的值：只收集业务列（排除 tenant/fk/uniqueKey 与主键列，
                    // 条件必须与 buildChildUpdateSql 的 SET 生成严格一致，否则参数错位）
                    for (String col : rowCols) {
                        boolean isLocator = col.equalsIgnoreCase(childNode.tenantColumn()) || col.equalsIgnoreCase(childNode.foreignKeyColumn()) || uniqueKeys.stream().anyMatch(uk -> uk.equalsIgnoreCase(col));
                        if (!isLocator && !isUpdateExcluded(childTargetSchema, col)) {
                            updateArgs.add(coerceValue(childTargetSchema, col, getFromIndex(lowerIndex, col)));
                        }
                    }
                    // WHERE 子句的值
                    if (withTenant) {
                        updateArgs.add(tenantId);
                    }
                    updateArgs.add(fkValue);
                    for (String uk : uniqueKeys) {
                        updateArgs.add(getValue(newRow, uk));
                    }
                    queryJdbcTemplate.update(updateSql, updateArgs.toArray());
                }
            }
            // INSERT 新行（同样按行裁剪列，只写该行实际拥有的列）
            if (!diff.toInsert().isEmpty()) {
                Map<String, String> insertSqlCache = new LinkedHashMap<>();
                for (Map<String, Object> newRow : diff.toInsert()) {
                    Map<String, Object> lowerIndex = toLowerIndex(newRow);
                    List<String> rowCols = rowWriteColumns(writeCols, lowerIndex, childNode, uniqueKeys);
                    String insertSql = insertSqlCache.computeIfAbsent(String.join(",", rowCols), k -> buildNodeUpsertSql(childNode, rowCols, childTargetSchema));
                    List<Object> args = new ArrayList<>();
                    for (String col : rowCols) {
                        if (col.equalsIgnoreCase(childNode.tenantColumn())) {
                            args.add(tenantId);
                        } else if (col.equalsIgnoreCase(childNode.foreignKeyColumn())) {
                            args.add(fkValue);
                        } else {
                            args.add(coerceValue(childTargetSchema, col, getFromIndex(lowerIndex, col)));
                        }
                    }
                    queryJdbcTemplate.update(insertSql, args.toArray());
                }
            }
            // 递归写入孙节点
            for (SnapshotNode childSnapshot : childSnapshots) {
                ProjectionWriteResult gcResult = writeChildNodes(childPlan, childSnapshot, tenantId, fkValue);
                if (!gcResult.isApplied()) {
                    return gcResult;
                }
            }
            // 三路合并成功后更新指纹缓存
            if (newFingerprint != null && !newFingerprint.isEmpty()) {
                snapshotFingerprintCache.get().put(fingerprintKey, newFingerprint);
            }
            log.info("聚合子表三路合并已应用, projectionCode={}, 子表={}, " + "新增={}, 更新={}, 删除={}", plan.projectionCode(), childNode.qualifiedName(), diff.toInsert().size(), diff.toUpdate().size(), diff.toDelete().size());
        }
        return ProjectionWriteResult.applied();
    }

    /**
     * 构建快照指纹缓存 key。
     */
    private String buildFingerprintKey(Long tenantId, String aggregateId, String childTable) {
        return tenantId + ":" + aggregateId + ":" + childTable;
    }

    /**
     * 查询子读表现有行：只取写入列 + 唯一键列。
     */
    private List<Map<String, Object>> selectExistingChildRows(TargetNode childNode, Long tenantId, String fkValue, List<String> writeCols, List<String> uniqueKeys) {
        Set<String> selectCols = new java.util.LinkedHashSet<>();
        selectCols.add(childNode.tenantColumn());
        selectCols.add(childNode.foreignKeyColumn());
        for (String col : writeCols) selectCols.add(col);
        for (String uk : uniqueKeys) selectCols.add(uk);
        // tenantId<=0（无租户）时 WHERE 省略租户谓词，仅按外键定位。
        // SELECT 列清单仍保留租户列：读表始终写入该列，回读后需与快照行做三路合并比对
        boolean withTenant = tenantScoped(tenantId, childNode.tenantColumn());
        StringBuilder sql = new StringBuilder("SELECT ").append(String.join(", ", selectCols)).append(" FROM ").append(childNode.qualifiedName()).append(" WHERE ");
        if (withTenant) {
            sql.append(childNode.tenantColumn()).append(" = ? AND ");
        }
        sql.append(childNode.foreignKeyColumn()).append(" = ?");
        List<Object> args = new ArrayList<>(2);
        if (withTenant) {
            args.add(tenantId);
        }
        args.add(fkValue);
        return queryJdbcTemplate.queryForList(sql.toString(), args.toArray());
    }

    /**
     * 按唯一键精确删除子表单行。
     *
     * @param withTenant 是否拼接租户谓词，见 {@link #tenantScoped}
     */
    private String buildDeleteByUniqueKeysSql(TargetNode childNode, List<String> uniqueKeys, boolean withTenant) {
        StringBuilder sb = new StringBuilder("DELETE FROM ");
        sb.append(childNode.qualifiedName());
        sb.append(" WHERE ");
        if (withTenant) {
            sb.append(childNode.tenantColumn()).append(" = ? AND ");
        }
        sb.append(childNode.foreignKeyColumn()).append(" = ?");
        for (String uk : uniqueKeys) {
            sb.append(" AND ").append(uk).append(" = ?");
        }
        return sb.toString();
    }

    /**
     * 子表 UPDATE SQL：SET 业务列（排除租户/外键/唯一键与主键列），
     * WHERE 租户（有租户时）+ 外键 + 唯一键。
     *
     * <p>主键列由 INSERT 写入源行主键值，UPDATE 不得改主键；
     * childTargetSchema 为空（降级无元数据）时无法识别主键，按原行为不排除。</p>
     *
     * @param withTenant 是否拼接租户谓词，见 {@link #tenantScoped}
     */
    private String buildChildUpdateSql(TargetNode childNode, List<String> writeCols, List<String> uniqueKeys, TableSchema childTargetSchema, boolean withTenant) {
        StringBuilder sb = new StringBuilder("UPDATE ");
        sb.append(childNode.qualifiedName()).append(" SET ");
        List<String> setClauses = new ArrayList<>();
        for (String col : writeCols) {
            // 排除定位列：租户、外键、唯一键（它们出现在 WHERE 中，不需要 SET）
            boolean isLocator = col.equalsIgnoreCase(childNode.tenantColumn()) || col.equalsIgnoreCase(childNode.foreignKeyColumn()) || uniqueKeys.stream().anyMatch(uk -> uk.equalsIgnoreCase(col));
            if (!isLocator && !isUpdateExcluded(childTargetSchema, col)) {
                setClauses.add(col + " = ?");
            }
        }
        sb.append(String.join(", ", setClauses));
        sb.append(" WHERE ");
        if (withTenant) {
            sb.append(childNode.tenantColumn()).append(" = ? AND ");
        }
        sb.append(childNode.foreignKeyColumn()).append(" = ?");
        for (String uk : uniqueKeys) {
            sb.append(" AND ").append(uk).append(" = ?");
        }
        return sb.toString();
    }

    // ─── SQL 构建 ───
    /**
     * 读表 SQL 是否拼接租户谓词：{@code tenantId > 0} 且目标节点声明了租户列名时才拼接。
     *
     * <p><b>背景</b>：读表定位此前无条件拼 {@code <tenantColumn> = ?}。无租户场景
     * （租户未解析出来落到默认 0L、或调用侧显式传入非正数）下，该谓词既无过滤价值，
     * 又强制要求读表必定存在租户列，与「无租户列源绑定」这类场景相互掣肘。</p>
     *
     * <p><b>作用域</b>：仅影响读表的定位谓词（SELECT / UPDATE / DELETE 的 WHERE 子句）。
     * INSERT 的 VALUES 不受影响——读表租户列始终按 {@code TargetNode.tenantColumn()}
     * 写入，取值为调用侧传入的租户标识。</p>
     *
     * <p><b>使用前提</b>：省略租户谓词后，行仅由业务键（唯一键 / 外键）定位，
     * 业务键必须全局唯一，否则会命中多行甚至跨租户串数据。</p>
     *
     * @param tenantId     租户标识，{@code null} 或非正数视为无租户
     * @param tenantColumn 目标节点声明的租户列名，为空表示不按租户过滤
     * @return 需要拼接租户谓词返回 {@code true}
     */
    private static boolean tenantScoped(Long tenantId, String tenantColumn) {
        return tenantId != null && tenantId > 0L && tenantColumn != null && !tenantColumn.isBlank();
    }

    /**
     * 收集头表所有写入列：头表映射列 + 快照中存在且目标表有的扩展表列。
     *
     * <p>列收集策略——严格以目标读表 DDL 为基准：</p>
     * <ol>
     *   <li>先收集 resolvedMappings 中的标准列（tenant、uniqueKey、显式映射列）</li>
     *   <li>遍历快照数据 keySet，把目标表中存在但尚未纳入的列补上（扩展表合并列），
     *       生成列与自增列排除</li>
     *   <li>目标读表中不存在的列（宽表 DDL 缺失或源侧新增列）：跳过并输出 WARN 告警。
     *       强制写入会触发 Unknown column 使整个聚合写事务回滚、投影完全不可用；
     *       补齐宽表 DDL 后重新执行全量同步即可回填该列</li>
     * </ol>
     */
    private List<String> collectAllWriteColumns(JdbcNodePlan rootPlan, Map<String, Object> snapshot) {
        // 先收集头表映射的标准列
        List<String> cols = new ArrayList<>(plan.root().writeColumns());
        // 再把快照中存在、但尚未纳入的列补上（来自扩展表合并）
        TableSchema target = rootPlan.targetSchema();
        Set<String> existing = new java.util.LinkedHashSet<>();
        for (String c : cols) {
            existing.add(c.toLowerCase(Locale.ROOT));
        }
        List<String> extraCols = new ArrayList<>();
        List<String> skippedCols = new ArrayList<>();
        Set<String> excluded = new java.util.LinkedHashSet<>(plan.root().target().excludedTargetColumns());
        for (String col : snapshot.keySet()) {
            String colLower = col.toLowerCase(Locale.ROOT);
            if (isInternalMarker(col)) {
                continue;
            }
            if (existing.contains(colLower)) {
                continue;
            }
            // 跳过水位列、配置排除列和框架内部字段
            if (isWatermarkColumn(col)) {
                continue;
            }
            boolean configExcluded = excluded.stream().anyMatch(ex -> ex.equalsIgnoreCase(col));
            if (configExcluded) {
                continue;
            }
            // 优先用目标 schema 中的规范列名
            ColumnDefinition tc = target != null ? target.findColumn(col) : null;
            if (tc != null && isInsertNonWritable(target, tc)) {
                continue;
            }
            if (tc != null) {
                String targetColName = tc.columnName();
                cols.add(targetColName);
                existing.add(targetColName.toLowerCase(Locale.ROOT));
                // 扩展表合并进快照、且目标读表存在的列
                extraCols.add(col);
            } else {
                // 目标读表不存在该列：跳过并告警，避免 Unknown column 拖垮整个写事务
                skippedCols.add(col);
            }
        }
        if (!skippedCols.isEmpty()) {
            log.warn("快照携带的目标读表缺失列已跳过写入, projectionCode={}, table={}, " + "缺失列={}, 建议: 补齐宽表 DDL 后重跑全量同步回填该列", plan.projectionCode(), plan.root().target().qualifiedName(), skippedCols);
        }
        if (!extraCols.isEmpty()) {
            log.info("头表写入列收集完成, projectionCode={}, 标准列数={}, 扩展列数={}, 总列数={}, snapshot列数={}", plan.projectionCode(), cols.size() - extraCols.size(), extraCols.size(), cols.size(), snapshot.size());
        }
        return cols;
    }

    /**
     * 头表水位锁读 SQL。
     *
     * @param withTenant 是否拼接租户谓词，见 {@link #tenantScoped}
     */
    private String watermarkLockSql(boolean withTenant) {
        TargetNode root = plan.root().target();
        // 只锁读已配置的水位列（部分配置时不引用未配置列，目标表无需建这些列）
        String cols = String.join(", ", plan.watermark().configuredColumns());
        StringBuilder sb = new StringBuilder("SELECT ").append(cols).append(" FROM ").append(root.qualifiedName()).append(" WHERE ");
        if (withTenant) {
            sb.append(root.tenantColumn()).append(" = ? AND ");
        }
        sb.append(root.uniqueKeyColumns().get(0)).append(" = ? FOR UPDATE");
        return sb.toString();
    }

    /**
     * 是否启用水位强校验（投影声明了水位策略）。
     * 未启用时写入路径跳过水位锁读、CAS 比较与水位列写入。
     */
    private boolean watermarkEnabled() {
        return plan.watermark() != null;
    }

    private boolean isWatermarkColumn(String col) {
        // 未启用水位时仍按默认列名跳过，防止快照中的 applied_* 同名列被当作业务列写入；
        // 启用时仅已配置列算水位列，未配置列（即使同名列存在）按普通业务列语义处理
        var wm = plan.watermark() != null ? plan.watermark() : DEFAULT_WATERMARK;
        return wm.configuredColumns().stream().anyMatch(c -> c.equalsIgnoreCase(col));
    }

    /**
     * 候选水位值，顺序与 {@link WatermarkPolicy#configuredColumns()} 一一对应。
     * epoch/revision 调用侧已有兜底默认值，ownerVersion 可能为 {@code null}
     * （事件未携带时该维度跳过比较，见 {@link #compareWatermark}）。
     */
    private List<Object> watermarkValues(Long candidateOwnerVersion, long revision, int epoch) {
        var wm = plan.watermark();
        List<Object> values = new ArrayList<>(wm.configuredColumns().size());
        for (String col : wm.configuredColumns()) {
            if (col.equals(wm.writerEpochColumn())) {
                values.add(epoch);
            } else if (col.equals(wm.revisionColumn())) {
                values.add(revision);
            } else {
                values.add(candidateOwnerVersion);
            }
        }
        return values;
    }

    /**
     * 从锁读行提取已配置水位列的当前值，顺序与 {@code watermarkValues} 一致。
     */
    private List<Object> appliedWatermarkValues(Map<String, Object> row) {
        List<Object> values = new ArrayList<>(plan.watermark().configuredColumns().size());
        for (String col : plan.watermark().configuredColumns()) {
            values.add(getValue(row, col));
        }
        return values;
    }

    /**
     * 激活水位列：候选值（owner_version/revision/writer_epoch）非 null 的维度才计入。
     *
     * <p>SUPPORT/子表变更不携带 BASE 根 owner_version（候选为 null），对应水位列必须从
     * SET/VALUES 与 CAS 比较中整体剔除，否则会把读表根行的水位列置空或引发列数错位。</p>
     */
    private List<String> activeWatermarkColumns(Long ownerVersion, long revision, int epoch) {
        List<String> cols = plan.watermark().configuredColumns();
        List<Object> vals = watermarkValues(ownerVersion, revision, epoch);
        List<String> active = new ArrayList<>(cols.size());
        for (int i = 0; i < cols.size(); i++) {
            if (vals.get(i) != null) {
                active.add(cols.get(i));
            }
        }
        return active;
    }

    /**
     * 激活水位值：与 {@link #activeWatermarkColumns} 严格一一对应，只含候选值非 null 的维度。
     */
    private List<Object> activeWatermarkValues(Long ownerVersion, long revision, int epoch) {
        List<Object> vals = watermarkValues(ownerVersion, revision, epoch);
        List<Object> active = new ArrayList<>(vals.size());
        for (Object v : vals) {
            if (v != null) {
                active.add(v);
            }
        }
        return active;
    }

    /**
     * 泛化 CAS 比较：按配置列逐维度比较（值类型为数值），候选值为 {@code null}
     * 的维度跳过（事件未携带该维度值时不参与判定）。
     *
     * @return 0 = 全等（幂等重放）；&gt; 0 = 候选更新（应用）；&lt; 0 = 候选更旧（拒绝）
     */
    private int compareWatermark(List<Object> candidate, List<Object> applied) {
        for (int i = 0; i < candidate.size(); i++) {
            Object c = candidate.get(i);
            if (c == null) {
                continue;
            }
            long cv = ((Number) c).longValue();
            Object a = applied.get(i);
            long av = a == null ? 0L : ((Number) a).longValue();
            if (cv != av) {
                return Long.compare(cv, av);
            }
        }
        return 0;
    }

    /**
     * 按目标列类型强转参数值（委托 {@link ValueCoercion#to}）。
     *
     * <p>典型场景：源侧 order_time 为毫秒时间戳，目标列为 DATETIME，
     * 直接绑定触发 Data truncation。列定义缺失时原样返回。</p>
     */
    private Object coerceValue(TableSchema targetSchema, String column, Object value) {
        if (value == null || targetSchema == null) {
            return value;
        }
        ColumnDefinition tc = targetSchema.findColumn(column);
        return tc == null ? value : ValueCoercion.to(tc, value);
    }

    /**
     * 过滤头表写入列：保留定位列（租户、唯一键）与快照中实际携带的业务列。
     *
     * <p>头表 UPDATE/UPSERT 的 SET/VALUES 列必须与快照列集对齐：
     * 快照缺失的列不参与写入，读表已有值得以保留（增量部分列语义）。
     * 全量快照携带全部列，过滤后行为不变。</p>
     *
     * @param writeCols 候选写入列（映射标准列 + 扩展合并列）
     * @param data      头表快照数据
     * @return 实际参与写入的列
     */
    private List<String> filterPresentColumns(List<String> writeCols, Map<String, Object> data) {
        Map<String, Object> lowerIndex = toLowerIndex(data);
        List<String> filtered = new ArrayList<>(writeCols.size());
        for (String col : writeCols) {
            boolean isLocator = col.equalsIgnoreCase(plan.root().target().tenantColumn()) || plan.root().target().uniqueKeyColumns().stream().anyMatch(k -> k.equalsIgnoreCase(col));
            if (isLocator || lowerIndex.containsKey(col.toLowerCase(Locale.ROOT))) {
                filtered.add(col);
            }
        }
        return filtered;
    }

    /**
     * INSERT 写入口径下不可作为写入目标的列：生成列，以及非主键的自增列。
     *
     * <p>写列基本原则：INSERT 时主键列（含自增主键显式写入）取源表主键值，
     * 保证读表与源表主键一致、幂等重放同主键；UPDATE 的 SET 子句则一律排除主键列
     * （见 {@link #isUpdateExcluded}）。生成列写入触发 MySQL ERROR 3105；
     * 非主键自增列写入会覆盖读表自增序列。注意 MySQL 的 AUTO_INCREMENT 列在 JDBC
     * 元数据中 {@code IS_GENERATEDCOLUMN=NO}、{@code IS_AUTOINCREMENT=YES}，
     * 两个标记必须同时判断。</p>
     */
    private boolean isInsertNonWritable(TableSchema target, ColumnDefinition col) {
        if ("YES".equalsIgnoreCase(col.isGenerated())) {
            return true;
        }
        return "YES".equalsIgnoreCase(col.isAutoincrement()) && (target == null || !target.isPrimaryKey(col.columnName()));
    }

    /**
     * UPDATE 的 SET 子句排除判断：目标表主键列不得出现在 SET 中。
     *
     * <p>schema 元数据缺失（target 为 null）时无法识别主键，退化为不排除。</p>
     */
    private boolean isUpdateExcluded(TableSchema target, String col) {
        return target != null && target.isPrimaryKey(col);
    }

    /**
     * 目标驱动收集列：以读表 DDL 为基准，从归一化索引中 O(1) 查找值。
     * 读表有的列才写入，读表没有的列自动跳过。
     */
    private List<String> collectTargetDrivenColumns(TableSchema targetSchema, Map<String, Object> lowerIndex, TargetNode node) {
        List<String> cols = new ArrayList<>();
        Set<String> seen = new java.util.LinkedHashSet<>();
        // 先加租户列和外键列（必写）
        addUnique(cols, seen, node.tenantColumn());
        addUnique(cols, seen, node.foreignKeyColumn());
        // 遍历读表列，从归一化索引 O(1) 查找
        for (ColumnDefinition col : targetSchema.columns()) {
            String colName = col.columnName();
            if (isInsertNonWritable(targetSchema, col)) continue;
            if (seen.contains(colName.toLowerCase(Locale.ROOT))) continue;
            // 只加索引中有对应 key 的列
            if (lowerIndex.containsKey(colName.toLowerCase(Locale.ROOT))) {
                addUnique(cols, seen, colName);
            }
        }
        return cols;
    }

    /**
     * 源数据驱动收集列（降级兜底，无内省 schema 时使用）。
     * 框架内部标记键（__delta__/__delete__）不参与写列。
     */
    private List<String> collectSourceDrivenColumns(Map<String, Object> data, String tenantColumn, String foreignKeyColumn, List<String> uniqueKeyColumns) {
        List<String> cols = new ArrayList<>();
        Set<String> existing = new java.util.LinkedHashSet<>();
        addUnique(cols, existing, tenantColumn);
        addUnique(cols, existing, foreignKeyColumn);
        if (uniqueKeyColumns != null) {
            for (String uk : uniqueKeyColumns) {
                addUnique(cols, existing, uk);
            }
        }
        for (String col : data.keySet()) {
            if (isInternalMarker(col)) {
                continue;
            }
            if (!existing.contains(col.toLowerCase(Locale.ROOT))) {
                addUnique(cols, existing, col);
            }
        }
        return cols;
    }

    /**
     * 基于所有子行列名并集收集写入列（降级兜底，无内省 schema 时使用）。
     *
     * @param originalNameMap lower-case 列名 → 原始列名
     */
    private List<String> collectSourceDrivenColumnsFromUnion(Map<String, String> originalNameMap, String tenantColumn, String foreignKeyColumn, List<String> uniqueKeyColumns) {
        List<String> cols = new ArrayList<>();
        Set<String> existing = new java.util.LinkedHashSet<>();
        addUnique(cols, existing, tenantColumn);
        addUnique(cols, existing, foreignKeyColumn);
        if (uniqueKeyColumns != null) {
            for (String uk : uniqueKeyColumns) {
                addUnique(cols, existing, uk);
            }
        }
        for (String originalName : originalNameMap.values()) {
            if (isInternalMarker(originalName)) {
                continue;
            }
            if (!existing.contains(originalName.toLowerCase(Locale.ROOT))) {
                addUnique(cols, existing, originalName);
            }
        }
        return cols;
    }

    /**
     * 判断列名是否为框架内部标记键（行级 delta/delete 标记），内部标记永不进入 SQL。
     */
    private static boolean isInternalMarker(String col) {
        return SnapshotNode.DELTA_MARKER.equals(col)
                || SnapshotNode.DELETE_MARKER.equals(col)
                || SnapshotNode.SUPPORT_PATCH_MARKER.equals(col)
                || SnapshotNode.ROOT_DELETE_MARKER.equals(col)
                || SnapshotNode.SUPPORT_PATCH_LOCATOR.equals(col);
    }

    /**
     * 按行裁剪写入列：定位列（租户/外键/唯一键）必含，
     * 业务列只保留该行快照中实际拥有的列（以归一化索引 containsKey 为准）。
     *
     * <p>三路合并的写入列来自所有子行的并集；若某行自身缺少某列
     * （典型：扩展表合并 miss 的行），按并集 SET 会把目标读表已有值刷成 NULL。
     * 本方法保证每行的 INSERT/UPDATE 只触碰它真实携带的列。</p>
     *
     * @param unionCols  并集写入列
     * @param lowerIndex 该行数据的小写 key 归一化索引
     * @param node       子表节点定义
     * @param uniqueKeys 唯一键列
     * @return 该行实际应写入的列（定位列在前）
     */
    private List<String> rowWriteColumns(List<String> unionCols, Map<String, Object> lowerIndex, TargetNode node, List<String> uniqueKeys) {
        List<String> cols = new ArrayList<>();
        Set<String> seen = new java.util.LinkedHashSet<>();
        addUnique(cols, seen, node.tenantColumn());
        addUnique(cols, seen, node.foreignKeyColumn());
        if (uniqueKeys != null) {
            for (String uk : uniqueKeys) {
                addUnique(cols, seen, uk);
            }
        }
        for (String col : unionCols) {
            if (lowerIndex.containsKey(col.toLowerCase(Locale.ROOT))) {
                addUnique(cols, seen, col);
            }
        }
        return cols;
    }

    private void addUnique(List<String> cols, Set<String> existing, String col) {
        if (col != null && !existing.contains(col.toLowerCase(Locale.ROOT))) {
            cols.add(col);
            existing.add(col.toLowerCase(Locale.ROOT));
        }
    }

    private String buildDynamicUpdateSql(List<String> writeCols) {
        return buildDynamicUpdateSql(writeCols, watermarkEnabled() ? plan.watermark().configuredColumns() : List.of(), true);
    }

    /**
     * 构建 UPDATE SQL，水位列由 {@code watermarkCols} 显式给定（已剔除候选值为 null 的维度）。
     *
     * @param withTenant 是否拼接租户谓词，见 {@link #tenantScoped}；省略时仅按唯一键定位
     */
    private String buildDynamicUpdateSql(List<String> writeCols, List<String> watermarkCols, boolean withTenant) {
        List<String> setCols = new ArrayList<>(writeCols);
        setCols.addAll(watermarkCols);
        StringBuilder sb = new StringBuilder();
        sb.append("UPDATE ").append(plan.root().target().qualifiedName()).append(" SET ");
        sb.append(String.join(" = ?, ", setCols)).append(" = ?");
        sb.append(" WHERE ");
        if (withTenant) {
            sb.append(plan.root().target().tenantColumn()).append(" = ? AND ");
        }
        sb.append(plan.root().target().uniqueKeyColumns().get(0)).append(" = ?");
        return sb.toString();
    }

    /**
     * 动态构建 INSERT SQL：writeCols（+ 启用水位时的水位三元组），列数与参数严格一致。
     */
    private String buildDynamicInsertSql(List<String> writeCols) {
        List<String> allCols = new ArrayList<>(writeCols);
        if (watermarkEnabled()) {
            allCols.addAll(plan.watermark().configuredColumns());
        }
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ").append(plan.root().target().qualifiedName()).append(" (");
        sb.append(String.join(", ", allCols)).append(") VALUES (");
        sb.append("?, ".repeat(allCols.size() - 1)).append("?)");
        return sb.toString();
    }

    /**
     * 动态构建 UPSERT SQL：INSERT ... ON DUPLICATE KEY UPDATE。
     *
     * <p>行不存在时插入新行（VALUES 含主键列，显式写入源表主键值，
     * 保证读表与源表主键一致、幂等重放同主键）；行已存在时只更新 writeCols 中的
     * 业务列 + 水位列，不覆盖 snapshot 中未包含的列，也不得改主键。
     * 这样增量模式下扩展表事件只会补充扩展列，不会覆盖头表已有的字段。</p>
     */
    private String buildDynamicUpsertSql(List<String> writeCols, TableSchema targetSchema) {
        return buildDynamicUpsertSql(writeCols, targetSchema, watermarkEnabled() ? plan.watermark().configuredColumns() : List.of());
    }

    /**
     * 构建 UPSERT SQL，水位列由 {@code watermarkCols} 显式给定（已剔除候选值为 null 的维度）。
     *
     * <p>SUPPORT/子表变更可能不携带 BASE 根 owner_version（候选为 null），
     * 对应水位列必须从 SET/VALUES 中剔除，否则会把读表根行的水位列置空或引发列数错位。</p>
     */
    private String buildDynamicUpsertSql(List<String> writeCols, TableSchema targetSchema, List<String> watermarkCols) {
        List<String> allCols = new ArrayList<>(writeCols);
        allCols.addAll(watermarkCols);
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ").append(plan.root().target().qualifiedName()).append(" (");
        sb.append(String.join(", ", allCols)).append(") VALUES (");
        sb.append("?, ".repeat(allCols.size() - 1)).append("?)");
        // ON DUPLICATE KEY UPDATE：只更新业务列（+ 水位列），排除租户、唯一键与主键列
        sb.append(" ON DUPLICATE KEY UPDATE ");
        List<String> updateParts = new ArrayList<>();
        for (String col : writeCols) {
            boolean isLocator = col.equalsIgnoreCase(plan.root().target().tenantColumn()) || plan.root().target().uniqueKeyColumns().stream().anyMatch(uk -> uk.equalsIgnoreCase(col));
            if (!isLocator && !isUpdateExcluded(targetSchema, col)) {
                updateParts.add(col + " = VALUES(" + col + ")");
            }
        }
        for (String col : watermarkCols) {
            updateParts.add(col + " = VALUES(" + col + ")");
        }
        sb.append(String.join(", ", updateParts));
        return sb.toString();
    }

    private String buildNodeInsertSql(TargetNode node, List<String> writeCols) {
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ").append(node.qualifiedName()).append(" (");
        sb.append(String.join(", ", writeCols)).append(") VALUES (");
        sb.append("?, ".repeat(writeCols.size() - 1)).append("?)");
        return sb.toString();
    }

    private ProjectionWriteResult doInsert(TableSchema targetSchema, String insertSql, List<String> writeCols, Map<String, Object> data, Long ownerVersion, long revision, int epoch, Long tenantId, String aggregateId) {
        try {
            List<Object> args = buildArgs(targetSchema, writeCols, data, ownerVersion, revision, epoch, tenantId, aggregateId);
            queryJdbcTemplate.update(insertSql, args.toArray());
            return ProjectionWriteResult.applied();
        } catch (DuplicateKeyException e) {
            return ProjectionWriteResult.technicalFailure("CONCURRENT_INSERT");
        }
    }

    private List<Object> buildArgs(List<String> writeCols, Map<String, Object> data, Long ownerVersion, long revision, int epoch, Long tenantId, String aggregateId) {
        return buildArgs(null, writeCols, data, ownerVersion, revision, epoch, tenantId, aggregateId);
    }

    private List<Object> buildArgs(TableSchema targetSchema, List<String> writeCols, Map<String, Object> data, Long ownerVersion, long revision, int epoch, Long tenantId, String aggregateId) {
        Map<String, Object> lowerIndex = toLowerIndex(data);
        return buildArgsIndexed(targetSchema, writeCols, lowerIndex, ownerVersion, revision, epoch, tenantId, aggregateId);
    }

    private List<Object> buildArgsIndexed(List<String> writeCols, Map<String, Object> lowerIndex, Long ownerVersion, long revision, int epoch, Long tenantId, String aggregateId) {
        return buildArgsIndexed(null, writeCols, lowerIndex, ownerVersion, revision, epoch, tenantId, aggregateId);
    }

    /**
     * 组装写入参数；提供目标 schema 时按列类型强转（时间戳→DATETIME 等）。
     */
    private List<Object> buildArgsIndexed(TableSchema targetSchema, List<String> writeCols, Map<String, Object> lowerIndex, Long ownerVersion, long revision, int epoch, Long tenantId, String aggregateId) {
        List<Object> args = new ArrayList<>();
        for (String col : writeCols) {
            if (col.equalsIgnoreCase(plan.root().target().tenantColumn())) {
                args.add(tenantId);
            } else if (plan.root().target().uniqueKeyColumns().stream().anyMatch(k -> k.equalsIgnoreCase(col))) {
                args.add(aggregateId);
            } else {
                args.add(coerceValue(targetSchema, col, getFromIndex(lowerIndex, col)));
            }
        }
        if (watermarkEnabled()) {
            // 只追加候选值非 null 的水位维度，与 buildDynamicUpsertSql/buildDynamicUpdateSql 的
            // 激活水位列（activeWatermarkColumns）严格对齐，保证列数与参数数一致。
            args.addAll(activeWatermarkValues(ownerVersion, revision, epoch));
        }
        return args;
    }

    /**
     * 取值：大小写不敏感查找。
     */
    private Object getValue(Map<String, Object> row, String columnName) {
        if (row == null || columnName == null) return null;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(columnName)) return entry.getValue();
        }
        return null;
    }

    /**
     * 构建大小写归一化索引：key 全部转小写，后续取值 O(1)。
     */
    private static Map<String, Object> toLowerIndex(Map<String, Object> data) {
        if (data == null) return Collections.emptyMap();
        Map<String, Object> index = new java.util.LinkedHashMap<>(data.size());
        for (Map.Entry<String, Object> entry : data.entrySet()) {
            if (entry.getKey() != null) {
                index.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
            }
        }
        return index;
    }

    /**
     * 从归一化索引中取值：O(1) 直接 get。
     */
    private static Object getFromIndex(Map<String, Object> lowerIndex, String columnName) {
        if (lowerIndex == null || columnName == null) return null;
        return lowerIndex.get(columnName.toLowerCase(Locale.ROOT));
    }
}
