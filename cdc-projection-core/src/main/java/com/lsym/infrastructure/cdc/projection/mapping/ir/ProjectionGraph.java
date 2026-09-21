package com.lsym.infrastructure.cdc.projection.mapping.ir;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * CDC 投影的通用目标表驱动图。
 *
 * <p>这是运行时真正消费的中间表示（IR）根对象：DSL {@code ProjectionDefinition.build()}
 * 校验通过后编译得到本图，此后配置不可再变。后续链路依次为
 * DdlIntrospectionService 读取 schema、JdbcProjectionPlanCompiler 编译执行计划，
 * 运行时只消费计划，不再回读 DSL。</p>
 *
 * <p>图的结构约束（由 IrValidator 保证）：</p>
 * <ul>
 *   <li>一个图只承载一个独立读模型：恰好一个根目标 {@link #rootTarget}；</li>
 *   <li>根目标与每个 childTarget 节点都恰好有一个 BASE 源绑定、可有多个 SUPPORT 源绑定；</li>
 *   <li>父目标与 childTarget 是 1:N，由 children 树结构表达。</li>
 * </ul>
 *
 * @param projectionCode 投影编码，全局唯一，同时是 Redis 任务维度和 Bean 名前缀
 * @param driver         变更驱动标识，当前固定为 CDC
 * @param watermark      读表水位三元组策略；{@code null} 表示禁用水位强校验
 *                       （写入路径不做水位锁读与 CAS，也不写水位列，无幂等/乱序保护）
 * @param schemaPolicy   启动期 schema 校验策略
 * @param rootTarget     唯一根目标节点
 * @param runtimePolicy  增量与重建开关
 */
public record ProjectionGraph(
        String projectionCode,
        String driver,
        WatermarkPolicy watermark,
        SchemaPolicy schemaPolicy,
        TargetNode rootTarget,
        RuntimePolicy runtimePolicy
) {

    /** 投影图构造时把 null 列表归一为空列表，避免上层到处判空。 */
    public ProjectionGraph {
    }

    /**
     * 一条「变更源表 → 命中位置」记录：命中哪个目标节点、以哪条源绑定参与。
     *
     * @param target  命中的目标节点
     * @param binding 该源表在目标节点上的绑定
     */
    public record SourceHit(TargetNode target, SourceBinding binding) {
    }

    /**
     * 构建「源表 → 命中位置」只读索引。
     *
     * <p>key 为小写化的源表引用，同一张源表以两种形式登记：
     * {@code schema.table} 全名与 {@code table} 裸表名，两种查询均可命中；
     * 同名冲突时全名优先。递归覆盖所有层级的子目标。</p>
     *
     * <p>每次调用重新构建，调用方应持有结果复用而不是反复调用。</p>
     *
     * @return 源表索引，不可修改
     */
    public Map<String, List<SourceHit>> sourceIndex() {
        Map<String, List<SourceHit>> index = new LinkedHashMap<>();
        collectTarget(rootTarget, index);
        return Collections.unmodifiableMap(index);
    }

    private static void collectTarget(TargetNode target, Map<String, List<SourceHit>> index) {
        for (SourceBinding binding : target.sourceBindings()) {
            String fullKey = binding.qualifiedName()
                    .toLowerCase(Locale.ROOT);
            String bareKey = binding.table().toLowerCase(Locale.ROOT);
            // 全名优先：裸名只在无冲突时登记，避免不同 schema 同名表误命中
            index.computeIfAbsent(fullKey, k -> new ArrayList<>()).add(new SourceHit(target, binding));
            List<SourceHit> bareHits = index.get(bareKey);
            if (bareHits == null) {
                index.put(bareKey, new ArrayList<>(List.of(new SourceHit(target, binding))));
            }
        }
        for (TargetNode child : target.children()) {
            collectTarget(child, index);
        }
    }
}
