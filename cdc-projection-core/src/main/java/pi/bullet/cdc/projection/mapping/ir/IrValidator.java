package pi.bullet.cdc.projection.mapping.ir;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * IR 结构自检器。
 *
 * <p>只做结构校验，不做 IO，不做运行时推断。在两个时机被调用：
 * {@code ProjectionDefinition.build()} 编译 DSL 时，以及
 * {@code JdbcProjectionPlanCompiler} 生成执行计划前兜底复查。</p>
 *
 * <p>核心不变量：每个目标节点（根 target 与 childTarget 一视同仁）必须恰好一个
 * BASE 源绑定；SUPPORT 数量不限；同一节点内「源表 + 角色」不可重复；
 * 同一图内目标读表不可重复。</p>
 */
public final class IrValidator {

    private IrValidator() {
    }

    /**
     * 校验投影图结构，返回全部违规清单而不是 fail-fast，
     * 让接入方一次性看到所有配置错误。
     *
     * @param graph 投影图
     * @return 违规清单，空清单表示结构合法
     */
    public static List<String> validate(ProjectionGraph graph) {
        List<String> errors = new ArrayList<>();
        if (graph == null) {
            errors.add("projectionGraph 不能为空");
            return errors;
        }
        if (isBlank(graph.projectionCode())) {
            errors.add("projectionCode 不能为空");
        }
        if (graph.rootTarget() == null) {
            errors.add("rootTarget 不能为空");
        }
        Set<String> targetKeys = new HashSet<>();
        validateTarget(graph.rootTarget(), "rootTarget", true, errors, targetKeys);
        return List.copyOf(errors);
    }

    private static void validateTarget(TargetNode target,
                                       String path,
                                       boolean root,
                                       List<String> errors,
                                       Set<String> targetKeys) {
        if (target == null) {
            errors.add(path + " 不能为 null");
            return;
        }
        String key = target.schema() + "." + target.table();
        // 目标读表名必填，且全图内不可重复（重复意味着两棵子树写同一张读表）
        if (isBlank(target.table())) {
            errors.add(path + " table 不能为空");
        }
        if (!targetKeys.add(key)) {
            errors.add(path + " 存在重复目标表: " + key);
        }
        // 主键是 CAS 定位与 diff 写入的前提
        if (isBlank(target.primaryKey())) {
            errors.add(path + " primaryKey 不能为空");
        }
        // 唯一键是三路合并「按行精确删/改」的定位依据。缺失时 DELETE/UPDATE 会退化为
        // 按「租户+外键」全删/全改——一个外键下多行时会误伤兄弟行（D5）。
        // 根节点同样需要：水位推进与根删除都按 uniqueKeyColumns 首列定位。
        if (target.uniqueKeyColumns() == null || target.uniqueKeyColumns().isEmpty()) {
            errors.add(path + " uniqueKeyColumns 不能为空（子目标缺失时 DELETE/UPDATE 会退化为按外键全删/全改）");
        } else {
            for (String uk : target.uniqueKeyColumns()) {
                if (isBlank(uk)) {
                    errors.add(path + " uniqueKeyColumns 中存在空列名");
                    break;
                }
            }
        }
        if (target.sourceBindings().isEmpty()) {
            errors.add(path + " 至少需要一个 sourceBinding");
        }

        int baseCount = 0;
        Set<String> sourceRoleKeys = new HashSet<>();
        for (SourceBinding binding : target.sourceBindings()) {
            if (binding == null) {
                errors.add(path + " sourceBindings 中存在 null");
                continue;
            }
            if (isBlank(binding.table())) {
                errors.add(path + " 存在空 source table");
            }
            if (binding.role() == null) {
                errors.add(path + " source role 不能为空");
            }
            // joinColumn 是回读源库定位本源表行的唯一依据，缺失无法生成查询
            if (isBlank(binding.joinColumn())) {
                errors.add(path + " sourceBinding.joinColumn 不能为空: " + binding.table());
            }
            if (binding.role() == SourceRole.BASE) {
                baseCount++;
            }
            String srcRoleKey = binding.table().toLowerCase() + "#" + binding.role();
            if (!sourceRoleKeys.add(srcRoleKey)) {
                errors.add(path + " 存在重复源表+角色: " + binding.table() + " (" + binding.role() + ")");
            }
        }
        // 根 target 与 childTarget 统一规则：恰好一个 BASE；SUPPORT 数量不限
        if (baseCount != 1) {
            errors.add(path + " 必须恰好有一个 BASE 源绑定，当前 " + baseCount + " 个");
        }

        Set<String> columnNames = new HashSet<>();
        for (ColumnRule columnRule : target.columnRules()) {
            if (columnRule == null) {
                errors.add(path + " columnRules 中存在 null");
                continue;
            }
            if (isBlank(columnRule.targetColumn())) {
                errors.add(path + " 存在空 targetColumn");
                continue;
            }
            if (!columnNames.add(columnRule.targetColumn().toLowerCase())) {
                errors.add(path + " 存在重复目标列: " + columnRule.targetColumn());
            }
        }
        for (TargetNode child : target.children()) {
            String childPath = child == null ? path + ".child" : path + "." + child.table();
            validateTarget(child, childPath, false, errors, targetKeys);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
