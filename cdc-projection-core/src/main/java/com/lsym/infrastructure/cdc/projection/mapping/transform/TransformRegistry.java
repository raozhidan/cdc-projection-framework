package com.lsym.infrastructure.cdc.projection.mapping.transform;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 字段转换器注册表。管理所有可用的转换类型。
 *
 * <p>内置转换器由框架自动注册；业务可扩展注册自定义转换器。</p>
 *
 * @author lsym
 */
public final class TransformRegistry {

    private static final Map<String, FieldTransform> REGISTRY = new ConcurrentHashMap<>();

    private TransformRegistry() {}

    public static void register(FieldTransform transform) {
        REGISTRY.put(transform.type(), transform);
    }

    public static FieldTransform get(String type) {
        return REGISTRY.get(type);
    }

    public static boolean contains(String type) {
        return REGISTRY.containsKey(type);
    }

    static {
        // 内置 P0 转换器（core 模块内置，无外部依赖）
        register(new EnumTransform());
        register(new CoalesceTransform());
        // SpelTransform 和 AggregateTransform 由 starter 模块在自动装配时动态注册
    }
}
