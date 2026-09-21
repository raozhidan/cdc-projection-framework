package com.lsym.infrastructure.cdc.projection.mapping.expr;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 复合表达式引擎，按委托列表顺序路由到首个 {@link #supports} 的引擎。
 *
 * <p>默认委托顺序：{@link SimpleDslExpressionEngine}（四动词优先）→ {@link SpelExpressionEngine}（兜底）。
 * 由 starter 作为默认 {@code ExpressionEngine} Bean 提供。</p>
 *
 * @author lsym
 */
public class CompositeExpressionEngine implements ExpressionEngine {

    private final List<ExpressionEngine> delegates;

    public CompositeExpressionEngine(List<ExpressionEngine> delegates) {
        if (delegates == null || delegates.isEmpty()) {
            throw new IllegalArgumentException("表达式引擎列表不能为空");
        }
        this.delegates = List.copyOf(delegates);
    }

    @Override
    public Object apply(String expression, Map<String, Object> sourceRow) {
        return resolve(expression).apply(expression, sourceRow);
    }

    @Override
    public Set<String> referencedColumns(String expression) {
        return resolve(expression).referencedColumns(expression);
    }

    @Override
    public boolean supports(String expression) {
        return expression != null && !expression.trim().isEmpty();
    }

    private ExpressionEngine resolve(String expression) {
        for (ExpressionEngine delegate : delegates) {
            if (delegate.supports(expression)) {
                return delegate;
            }
        }
        throw new IllegalArgumentException("无法路由的派生表达式: " + expression);
    }
}
