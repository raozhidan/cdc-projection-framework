package com.lsym.infrastructure.cdc.projection.mapping;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 枚举映射定义，承载 {@code enum:<col>{k1=v1,k2=v2}?<default>} 表达式的解析结果。
 *
 * @param entries      键值映射，保持配置声明顺序
 * @param defaultValue 未命中时的默认值，可空表示返回 null
 * @author lsym
 */
public record EnumMapping(LinkedHashMap<String, String> entries, String defaultValue) {

    /**
     * 规范化构造，防止外部持有的 Map 被后续修改。
     *
     * @param entries      键值映射，可空按空映射处理
     * @param defaultValue 默认值，可空
     */
    public EnumMapping(LinkedHashMap<String, String> entries, String defaultValue) {
        this.entries = entries == null ? new LinkedHashMap<>() : new LinkedHashMap<>(entries);
        this.defaultValue = defaultValue;
    }

    /**
     * 按键查找映射值，未命中返回默认值。
     *
     * @param key 查找键，可空
     * @return 映射值或默认值
     */
    public String resolve(String key) {
        if (key == null) {
            return defaultValue;
        }
        return entries.getOrDefault(key, defaultValue);
    }

    /**
     * 返回不可修改的键值映射视图。
     *
     * @return 只读映射
     */
    public Map<String, String> entriesView() {
        return Collections.unmodifiableMap(entries);
    }
}
