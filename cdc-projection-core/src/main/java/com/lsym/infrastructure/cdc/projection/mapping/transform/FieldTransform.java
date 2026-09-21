package com.lsym.infrastructure.cdc.projection.mapping.transform;

/**
 * 字段转换器接口。每个实现类对应一种转换能力。
 *
 * <p>转换器是无状态的、线程安全的，由 {@link TransformRegistry} 统一管理。
 * 实现类通过 {@link #type()} 返回的类型标识符在配置中引用。</p>
 *
 * @author lsym
 */
public interface FieldTransform {

    /**
     * 转换类型标识符（如 "enum"、"coalesce"、"aggregate"）。
     */
    String type();

    /**
     * 执行转换。
     *
     * @param input   上一步的输出值（第一步为源列值，可能为 null）
     * @param config  转换配置（YAML 中的 transform 节点解析后的 Map）
     * @param ctx     转换上下文
     * @return 转换后的值，null 表示该字段不写入
     */
    Object apply(Object input, TransformConfig config, TransformContext ctx);
}
