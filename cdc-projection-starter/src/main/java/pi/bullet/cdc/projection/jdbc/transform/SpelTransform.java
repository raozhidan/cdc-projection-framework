package pi.bullet.cdc.projection.jdbc.transform;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import pi.bullet.cdc.projection.mapping.expr.ExpressionEngine;
import pi.bullet.cdc.projection.mapping.transform.FieldTransform;
import pi.bullet.cdc.projection.mapping.transform.TransformConfig;
import pi.bullet.cdc.projection.mapping.transform.TransformContext;
import pi.bullet.cdc.projection.mapping.transform.TransformRegistry;

/**
 * SpEL 表达式转换器：委托给现有 ExpressionEngine。
 *
 * <p>配置示例：</p>
 * <pre>
 * transform:
 *   type: spel
 *   expression: "#total_amount == null ? '0.00' : #total_amount.setScale(2).toPlainString()"
 * </pre>
 *
 * @author bullet
 */
public class SpelTransform implements FieldTransform {
    private static final Logger log = LoggerFactory.getLogger(SpelTransform.class);
    private final ExpressionEngine expressionEngine;

    public SpelTransform(ExpressionEngine expressionEngine) {
        this.expressionEngine = expressionEngine;
    }

    @Override
    public String type() {
        return "spel";
    }

    @Override
    public Object apply(Object input, TransformConfig config, TransformContext ctx) {
        String expression = config.getString("expression");
        if (expression == null || expression.isBlank()) {
            return input;
        }
        try {
            return expressionEngine.apply(expression, ctx.currentRow());
        } catch (Exception e) {
            log.warn("SpEL 表达式求值异常降级为 null, expression={}, error={}", expression, e.getMessage());
            return null;
        }
    }

    /**
     * 注册 SpEL 转换器（需要 ExpressionEngine 实例，由 starter 自动装配调用）。
     */
    public static void register(ExpressionEngine engine) {
        TransformRegistry.register(new SpelTransform(engine));
    }
}
