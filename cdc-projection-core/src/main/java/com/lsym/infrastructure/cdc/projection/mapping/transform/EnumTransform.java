package com.lsym.infrastructure.cdc.projection.mapping.transform;

import java.util.Map;

/**
 * 枚举映射转换器：将源值映射为展示文本。
 *
 * <p>配置示例：</p>
 * <pre>
 * transform:
 *   type: enum
 *   mapping: {PENDING: "待处理", PAID: "已支付", SHIPPED: "已发货"}
 *   default: "未知"
 * </pre>
 *
 * @author lsym
 */
public class EnumTransform implements FieldTransform {

    @Override
    public String type() { return "enum"; }

    @Override
    public Object apply(Object input, TransformConfig config, TransformContext ctx) {
        if (input == null) return config.getString("default");
        String key = input.toString();
        Map<String, String> mapping = config.getStringMap("mapping");
        String result = mapping.get(key);
        if (result == null) {
            // 尝试大小写不敏感匹配
            for (Map.Entry<String, String> entry : mapping.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(key)) {
                    return entry.getValue();
                }
            }
        }
        return result != null ? result : config.getString("default");
    }
}
