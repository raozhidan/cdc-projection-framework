package com.lsym.infrastructure.cdc.projection.mapping.transform;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 单步转换的配置参数。从 YAML 或代码配置解析而来。
 *
 * @author lsym
 */
public record TransformConfig(String type, Map<String, Object> params) {

    public String getString(String key) {
        Object v = params.get(key);
        return v != null ? v.toString() : null;
    }

    public String getString(String key, String defaultValue) {
        String v = getString(key);
        return v != null ? v : defaultValue;
    }

    @SuppressWarnings("unchecked")
    public Map<String, String> getStringMap(String key) {
        Object v = params.get(key);
        if (v instanceof Map<?, ?> map) {
            Map<String, String> result = new java.util.LinkedHashMap<>();
            map.forEach((k, val) -> result.put(String.valueOf(k), String.valueOf(val)));
            return result;
        }
        return Collections.emptyMap();
    }

    @SuppressWarnings("unchecked")
    public List<String> getStringList(String key) {
        Object v = params.get(key);
        if (v instanceof List<?> list) {
            return list.stream().map(String::valueOf).toList();
        }
        return Collections.emptyList();
    }

    public int getInt(String key, int defaultValue) {
        Object v = params.get(key);
        if (v instanceof Number n) return n.intValue();
        try { return Integer.parseInt(String.valueOf(v)); }
        catch (Exception e) { return defaultValue; }
    }
}
