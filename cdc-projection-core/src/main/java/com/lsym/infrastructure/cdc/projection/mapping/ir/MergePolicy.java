package com.lsym.infrastructure.cdc.projection.mapping.ir;

/**
 * 多个源绑定写入同一目标列时的合并策略。
 *
 * <p>典型场景：BASE 与多个 SUPPORT 都提供同名列（如 {@code status}），
 * 或多个 SUPPORT 之间互相覆盖。默认 {@link #PRIMARY_WINS}。</p>
 */
public enum MergePolicy {
    /** BASE（主数据）优先：SUPPORT 列只在主源缺失时生效。 */
    PRIMARY_WINS,
    /** SUPPORT 覆盖优先：后合并的补列值覆盖先合并的。 */
    OVERLAY_WINS,
    /** 只补缺，不覆盖已有非空值。 */
    FILL_MISSING,
    /** 同名列冲突直接校验失败，启动期快速暴露配置错误。 */
    STRICT,
    /** 使用自定义 {@code MergeResolver} Bean 决定冲突结果；未注册时降级为跳过冲突列。 */
    CUSTOM
}
