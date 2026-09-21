package com.lsym.infrastructure.cdc.projection.mapping.ir;

import java.util.ArrayList;
import java.util.List;

/**
 * 启动期关联自检：根级 SUPPORT 的扇出安全性检查。
 *
 * <p>根级 SUPPORT 绑定声明 {@code parentKey}（{@link SourceBinding#parentJoinColumn()} 非空）时，
 * 通过 {@code SupportForeignKeyResolver} 反查父表（根 BASE 源表）完成 1:N 扇出，路由稳健。</p>
 *
 * <p>未声明 {@code parentKey} 时退化为「聚合键值透传」：直接以 SUPPORT 事件自身的聚合键作为父行定位值
 * ——这要求该 SUPPORT 源表的关联列取值<b>恒等于根聚合键</b>。当 SUPPORT 关联列与根聚合键不同名
 * （如履约扩展表按 {@code fulfillment_no} 关联，而聚合键是 {@code delivery_order_no}）且未声明
 * {@code parentKey} 时，透传模型无法正确路由，SUPPORT 事件变更会被丢弃或错归并到父行。</p>
 *
 * <p>本检查只产出<b>告警</b>（不阻断启动）：命中不安全配置时返回非空清单，由启动装配处记录 WARN 日志。
 * 与 {@link IrValidator} 的硬结构校验互补——后者只校验「至少一个 BASE」等不变量，不覆盖此项扇出语义。</p>
 */
public final class ProjectionJoinSelfCheck {

    private ProjectionJoinSelfCheck() {
    }

    /**
     * 检查投影图中根级 SUPPORT 的扇出安全性。
     *
     * @param graph 投影图（可为 null，返回空清单）
     * @return 告警清单；空清单表示全部安全
     */
    public static List<String> check(ProjectionGraph graph) {
        List<String> warnings = new ArrayList<>();
        if (graph == null || graph.rootTarget() == null) {
            return warnings;
        }
        TargetNode root = graph.rootTarget();
        SourceBinding rootBase = root.baseBinding();
        String rootAggregateKey = rootBase == null ? null : rootBase.joinColumn();
        for (SourceBinding binding : root.sourceBindings()) {
            if (binding.role() != SourceRole.SUPPORT) {
                continue;
            }
            if (binding.parentJoinColumn() != null) {
                // 声明了 parentKey：反查扇出，安全
                continue;
            }
            // 未声明 parentKey：透传模型，仅当关联列 == 根聚合键时安全
            if (rootAggregateKey != null && rootAggregateKey.equals(binding.joinColumn())) {
                continue;
            }
            String rootKeyDesc = rootAggregateKey == null ? "<未知>" : rootAggregateKey;
            warnings.add(String.format(
                    "投影[%s] 根级 SUPPORT 源表 %s 未声明 parentKey，且其关联列 '%s' 与根聚合键 '%s' 不一致："
                            + "SUPPORT 事件将退化为『聚合键值透传』，无法正确定位父行，1:N 扇出与乱序场景会丢失或错归并该行。"
                            + "请在 SourceBinding 上声明 .parentKey(<父表侧关联列>) 以启用父行反查。",
                    graph.projectionCode(), binding.qualifiedName(), binding.joinColumn(), rootKeyDesc));
        }
        return List.copyOf(warnings);
    }
}
