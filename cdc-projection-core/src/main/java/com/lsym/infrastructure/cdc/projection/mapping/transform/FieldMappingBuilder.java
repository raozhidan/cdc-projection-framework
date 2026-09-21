package com.lsym.infrastructure.cdc.projection.mapping.transform;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 字段映射配置的代码构建器。
 *
 * <p>用法示例：</p>
 * <pre>{@code
 * List<FieldMapping> fields = FieldMappingBuilder.create()
 *     .autoMap("order_no", "biz_type", "main_status", "order_time")  // 同名直通
 *     .field("store_no").source("store_code").done()                  // 重命名
 *     .field("status_text").source("main_status")                     // 枚举映射
 *         .enumTransform(Map.of("PENDING","待处理","PAID","已支付"))
 *         .done()
 *     .field("cancel_info")                                           // SpEL 表达式
 *         .spel("#cancel_status + ': ' + (#cancel_reason ?: '无')")
 *         .done()
 *     .field("sku_quantity")                                          // 聚合计算
 *         .aggregate("COUNT(*)",
 *             "oms_order_query.oms_order_line_forward_query", "order_no")
 *         .done()
 *     .build();
 * }</pre>
 *
 * @author lsym
 */
public class FieldMappingBuilder {

    private final List<FieldMapping> mappings = new ArrayList<>();

    private FieldMappingBuilder() {}

    public static FieldMappingBuilder create() {
        return new FieldMappingBuilder();
    }

    /**
     * 批量添加同名自动映射字段。
     */
    public FieldMappingBuilder autoMap(String... columns) {
        for (String col : columns) {
            mappings.add(FieldMapping.autoMap(col));
        }
        return this;
    }

    /**
     * 开始配置单个字段。
     */
    public FieldBuilder field(String targetColumn) {
        return new FieldBuilder(this, targetColumn);
    }

    /**
     * 直接添加一个 FieldMapping。
     */
    public FieldMappingBuilder add(FieldMapping mapping) {
        mappings.add(mapping);
        return this;
    }

    public List<FieldMapping> build() {
        return List.copyOf(mappings);
    }

    void addMapping(FieldMapping mapping) {
        mappings.add(mapping);
    }

    // ─── 单字段构建器 ───

    public static class FieldBuilder {
        private final FieldMappingBuilder parent;
        private final String targetColumn;
        private String sourceColumn;
        private final List<FieldMapping.TransformStep> steps = new ArrayList<>();

        FieldBuilder(FieldMappingBuilder parent, String targetColumn) {
            this.parent = parent;
            this.targetColumn = targetColumn;
        }

        public FieldBuilder source(String sourceColumn) {
            this.sourceColumn = sourceColumn;
            return this;
        }

        /** 添加枚举映射转换。 */
        public FieldBuilder enumTransform(Map<String, String> mapping) {
            return enumTransform(mapping, null);
        }

        /** 添加枚举映射转换（含默认值）。 */
        public FieldBuilder enumTransform(Map<String, String> mapping, String defaultValue) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("mapping", mapping);
            if (defaultValue != null) params.put("default", defaultValue);
            steps.add(new FieldMapping.TransformStep(new TransformConfig("enum", params)));
            return this;
        }

        /** 添加空值兜底转换。 */
        public FieldBuilder coalesce(String... sources) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("sources", List.of(sources));
            steps.add(new FieldMapping.TransformStep(new TransformConfig("coalesce", params)));
            return this;
        }

        /** 添加 SpEL 表达式转换。 */
        public FieldBuilder spel(String expression) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("expression", expression);
            steps.add(new FieldMapping.TransformStep(new TransformConfig("spel", params)));
            return this;
        }

        /** 添加聚合计算转换。 */
        public FieldBuilder aggregate(String function, String sourceQueryTable, String foreignKeyColumn) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("function", function);
            params.put("source-query-table", sourceQueryTable);
            params.put("source-foreign-key-column", foreignKeyColumn);
            steps.add(new FieldMapping.TransformStep(new TransformConfig("aggregate", params)));
            return this;
        }

        /** 添加自定义转换。 */
        public FieldBuilder transform(String type, Map<String, Object> params) {
            steps.add(new FieldMapping.TransformStep(new TransformConfig(type, params)));
            return this;
        }

        /** 完成当前字段配置，返回父构建器。 */
        public FieldMappingBuilder done() {
            FieldMapping.Builder builder = FieldMapping.builder(targetColumn);
            if (sourceColumn != null) builder.source(sourceColumn);
            for (FieldMapping.TransformStep step : steps) {
                builder.transform(step.config().type(), step.config().params());
            }
            parent.addMapping(builder.build());
            return parent;
        }
    }
}
