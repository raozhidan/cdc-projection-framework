package com.lsym.infrastructure.cdc.projection.mapping.transform;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 单个目标字段的映射定义：源列 + 转换链。
 *
 * <p>统一模型，覆盖现有 auto-map、rename、derived、aggregate-fields 的所有场景。</p>
 *
 * <p>配置示例（YAML）：</p>
 * <pre>
 * fields:
 *   order_no: ~                                        # 同名直通
 *   store_no: { source: store_code }                   # 重命名
 *   status_text:                                       # 枚举映射
 *     source: main_status
 *     transform:
 *       type: enum
 *       mapping: {PENDING: "待处理", PAID: "已支付"}
 *       default: "未知"
 *   sku_quantity:                                       # 聚合计算
 *     transform:
 *       type: aggregate
 *       function: "COUNT(*)"
 *       source-query-table: oms_order_query.oms_order_line_forward_query
 *       source-foreign-key-column: order_no
 * </pre>
 *
 * @author lsym
 */
public class FieldMapping {

    private final String targetColumn;
    private final String sourceColumn;
    private final List<TransformStep> transformChain;
    private final boolean autoMapped;

    private FieldMapping(Builder builder) {
        this.targetColumn = builder.targetColumn;
        this.sourceColumn = builder.sourceColumn;
        this.transformChain = Collections.unmodifiableList(builder.transformChain);
        this.autoMapped = builder.autoMapped;
    }

    public static Builder builder(String targetColumn) {
        return new Builder(targetColumn);
    }

    /**
     * 同名自动映射（最简单的直通场景）。
     */
    public static FieldMapping autoMap(String columnName) {
        return builder(columnName).source(columnName).autoMapped(true).build();
    }

    /**
     * 重命名映射。
     */
    public static FieldMapping rename(String targetColumn, String sourceColumn) {
        return builder(targetColumn).source(sourceColumn).build();
    }

    public String getTargetColumn() { return targetColumn; }
    public String getSourceColumn() { return sourceColumn; }
    public List<TransformStep> getTransformChain() { return transformChain; }
    public boolean isAutoMapped() { return autoMapped; }

    /**
     * 是否有转换链（非纯直通）。
     */
    public boolean hasTransform() {
        return !transformChain.isEmpty();
    }

    /**
     * 执行转换链，返回最终值。
     *
     * @param sourceValue 源列值
     * @param ctx         转换上下文
     * @return 转换后的值
     */
    public Object apply(Object sourceValue, TransformContext ctx) {
        Object value = sourceValue;
        for (TransformStep step : transformChain) {
            FieldTransform transform = TransformRegistry.get(step.config().type());
            if (transform == null) {
                throw new IllegalStateException("未知的转换类型: " + step.config().type()
                        + " (targetColumn=" + targetColumn + ")");
            }
            value = transform.apply(value, step.config(), ctx);
        }
        return value;
    }

    @Override
    public String toString() {
        return "FieldMapping(" + targetColumn
                + (sourceColumn != null ? " <- " + sourceColumn : "")
                + (hasTransform() ? ", transforms=" + transformChain.size() : "")
                + ")";
    }

    // ─── Builder ───

    public static class Builder {
        private final String targetColumn;
        private String sourceColumn;
        private final List<TransformStep> transformChain = new ArrayList<>();
        private boolean autoMapped = false;

        Builder(String targetColumn) { this.targetColumn = targetColumn; }

        public Builder source(String sourceColumn) { this.sourceColumn = sourceColumn; return this; }
        public Builder autoMapped(boolean v) { this.autoMapped = v; return this; }

        /** 添加一个转换步骤。 */
        public Builder transform(String type, Map<String, Object> params) {
            transformChain.add(new TransformStep(new TransformConfig(type, params)));
            return this;
        }

        /** 添加一个转换步骤（便捷方法）。 */
        public Builder transform(String type, String key, Object value) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put(key, value);
            transformChain.add(new TransformStep(new TransformConfig(type, params)));
            return this;
        }

        public FieldMapping build() {
            return new FieldMapping(this);
        }
    }

    /**
     * 转换链中的单步。
     */
    public record TransformStep(TransformConfig config) {}
}
