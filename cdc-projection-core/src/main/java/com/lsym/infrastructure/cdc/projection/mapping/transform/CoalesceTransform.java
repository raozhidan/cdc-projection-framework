package com.lsym.infrastructure.cdc.projection.mapping.transform;

/**
 * 空值兜底转换器：取第一个非空值。
 *
 * <p>配置示例：</p>
 * <pre>
 * transform:
 *   type: coalesce
 *   sources: [cancel_reason, "无"]
 * </pre>
 * <p>依次尝试 sources 中的列名或字面量，返回第一个非空非空白值。</p>
 *
 * @author lsym
 */
public class CoalesceTransform implements FieldTransform {

    @Override
    public String type() { return "coalesce"; }

    @Override
    public Object apply(Object input, TransformConfig config, TransformContext ctx) {
        // 如果 input 非空，直接返回
        if (input != null && !input.toString().isBlank()) {
            return input;
        }
        // 遍历 sources 列表
        for (String source : config.getStringList("sources")) {
            if (source.startsWith("\"") && source.endsWith("\"")) {
                // 字面量
                return source.substring(1, source.length() - 1);
            }
            // 列名引用
            Object value = ctx.getValue(source);
            if (value != null && !value.toString().isBlank()) {
                return value;
            }
        }
        return null;
    }
}
