package com.lsym.infrastructure.cdc.projection.mapping.expr;

import java.util.Collections;
import java.util.Map;
import java.util.Set;

/**
 * 派生表达式求值引擎，用于读后派生字段（如 status→status_text 枚举映射）。
 *
 * <p>实现：{@link SimpleDslExpressionEngine} 覆盖 enum/concat/substring/coalesce 四种 DSL，
 * {@link SpelExpressionEngine} 作为 SpEL 逃生口，{@link CompositeExpressionEngine} 按前缀路由。</p>
 *
 * @author lsym
 */
public interface ExpressionEngine {

    /**
     * 对表达式求值。
     *
     * @param expression 表达式文本
     * @param sourceRow  原始源行（列名→值）
     * @return 求值结果，可能为 null
     */
    Object apply(String expression, Map<String, Object> sourceRow);

    /**
     * 静态扫描表达式引用的源列名（供 R12 启动校验使用）。
     *
     * @param expression 表达式文本
     * @return 引用列名集合，空集合表示无法确定
     */
    default Set<String> referencedColumns(String expression) {
        return Collections.emptySet();
    }

    /**
     * 是否支持该表达式（用于 Composite 路由）。
     *
     * @param expression 表达式文本
     * @return true 表示本引擎能处理
     */
    boolean supports(String expression);
}
