package pi.bullet.cdc.projection.mapping.expr;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.SimpleEvaluationContext;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * SpEL 表达式引擎，作为简单 DSL 的逃生口。
 *
 * <p>处理 {@code spel:<expression>} 前缀和无动词前缀的裸表达式。
 * 源列作为 {@code #lowercase_name} 变量注入，同一表达式对 MySQL 小写和 H2 大写元数据都工作。
 * 表达式求值异常降级为 null + WARN，不传播（单坏行不应变成永久重试任务）。</p>
 *
 * <p><b>安全边界</b>：映射配置属于应用侧受信输入，但仍使用
 * {@link SimpleEvaluationContext}（只读数据源模式）求值，禁用 {@code T()} 类型引用、
 * 构造器与 Bean 引用，把表达式能力收敛在行内取值与运算范围内。</p>
 *
 * @author bullet
 */
public class SpelExpressionEngine implements ExpressionEngine {
    private static final Logger log = LoggerFactory.getLogger(SpelExpressionEngine.class);
    private static final String PREFIX_SPEL = "spel:";
    private static final Pattern VARIABLE_PATTERN = Pattern.compile("#([a-z_][a-zA-Z0-9_]*)");
    private final ExpressionParser parser = new SpelExpressionParser();

    @Override
    public Object apply(String expression, Map<String, Object> sourceRow) {
        if (expression == null || expression.isBlank()) {
            return null;
        }
        String body = expression.startsWith(PREFIX_SPEL) ? expression.substring(PREFIX_SPEL.length()) : expression;
        // forReadOnlyDataSources() 在 Spring 6.1 废弃、7.0 移除；
        // 本引擎只用 #variable 变量引用，forReadOnlyDataBinding 行为完全等价
        SimpleEvaluationContext ctx = SimpleEvaluationContext.forReadOnlyDataBinding().build();
        sourceRow.forEach((k, v) -> ctx.setVariable(k.toLowerCase(Locale.ROOT), v));
        try {
            return parser.parseExpression(body).getValue(ctx);
        } catch (RuntimeException e) {
            log.warn("投影派生表达式求值失败按空值处理, 表达式类型=SpEL, 异常类型={}", e.getClass().getSimpleName());
            return null;
        }
    }

    @Override
    public Set<String> referencedColumns(String expression) {
        if (expression == null) {
            return Set.of();
        }
        Set<String> cols = new LinkedHashSet<>();
        Matcher m = VARIABLE_PATTERN.matcher(expression);
        while (m.find()) {
            cols.add(m.group(1));
        }
        return cols;
    }

    @Override
    public boolean supports(String expression) {
        return expression != null && !expression.isBlank() && !SimpleDslExpressionEngine.hasKnownVerb(expression);
    }
}
