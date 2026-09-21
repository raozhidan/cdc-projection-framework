package com.lsym.infrastructure.cdc.projection.mapping.expr;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 表达式引擎测试：4 种 DSL 形态 + SpEL 逃生口 + Composite 路由 + referencedColumns。
 *
 * @author lsym
 */
class ExpressionEngineTest {

    private final SimpleDslExpressionEngine dsl = new SimpleDslExpressionEngine();
    private final SpelExpressionEngine spel = new SpelExpressionEngine();
    private final CompositeExpressionEngine composite =
            new CompositeExpressionEngine(List.of(dsl, spel));

    private Map<String, Object> row(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    // ===== enum =====

    @Test
    @DisplayName("enum: 命中映射")
    void enumHit() {
        assertEquals("WAIT_SHIP", dsl.apply("enum:status{1=WAIT_SHIP,2=SHIPPED}?UNKNOWN", row("status", 1)));
        assertEquals("SHIPPED", dsl.apply("enum:status{1=WAIT_SHIP,2=SHIPPED}?UNKNOWN", row("status", 2)));
    }

    @Test
    @DisplayName("enum: miss→default")
    void enumMissDefault() {
        assertEquals("UNKNOWN", dsl.apply("enum:status{1=WAIT_SHIP,2=SHIPPED}?UNKNOWN", row("status", 9)));
    }

    @Test
    @DisplayName("enum: null→default")
    void enumNullDefault() {
        assertEquals("UNKNOWN", dsl.apply("enum:status{1=WAIT_SHIP,2=SHIPPED}?UNKNOWN", row("status", null)));
    }

    @Test
    @DisplayName("enum: 无 ?default→null")
    void enumNoDefaultReturnsNull() {
        assertNull(dsl.apply("enum:status{1=WAIT_SHIP,2=SHIPPED}", row("status", 9)));
    }

    // ===== concat =====

    @Test
    @DisplayName("concat: 拼接列+字面量")
    void concatColumnsAndLiteral() {
        assertEquals("STORE001-FL001", dsl.apply("concat:store_code,\"-\",fulfillment_no",
                row("store_code", "STORE001", "fulfillment_no", "FL001")));
    }

    @Test
    @DisplayName("concat: 跳过 null")
    void concatSkipsNull() {
        assertEquals("-FL001", dsl.apply("concat:store_code,\"-\",fulfillment_no",
                row("store_code", null, "fulfillment_no", "FL001")));
    }

    // ===== substring =====

    @Test
    @DisplayName("substring: 正常截取")
    void substringNormal() {
        assertEquals("FL2024", dsl.apply("substring:fulfillment_no,0,6", row("fulfillment_no", "FL20240813001")));
    }

    @Test
    @DisplayName("substring: end 超长自动 clamp")
    void substringEndClamped() {
        assertEquals("FL20240813001", dsl.apply("substring:fulfillment_no,0,99", row("fulfillment_no", "FL20240813001")));
    }

    @Test
    @DisplayName("substring: null→null")
    void substringNullReturnsNull() {
        assertNull(dsl.apply("substring:fulfillment_no,0,6", row("fulfillment_no", null)));
    }

    // ===== coalesce =====

    @Test
    @DisplayName("coalesce: 第一个非 null")
    void coalesceFirstNonNull() {
        assertEquals("STORE001", dsl.apply("coalesce:store_code,store_id,\"UNKNOWN\"",
                row("store_code", "STORE001", "store_id", null)));
    }

    @Test
    @DisplayName("coalesce: 字面量兜底")
    void coalesceLiteralFallback() {
        assertEquals("UNKNOWN", dsl.apply("coalesce:store_code,store_id,\"UNKNOWN\"",
                row("store_code", null, "store_id", null)));
    }

    @Test
    @DisplayName("coalesce: 跳过空串")
    void coalesceSkipsEmptyString() {
        assertEquals("STORE001", dsl.apply("coalesce:store_code,store_id,\"UNKNOWN\"",
                row("store_code", "", "store_id", "STORE001")));
    }

    // ===== SpEL =====

    @Test
    @DisplayName("SpEL: spel: 前缀")
    void spelExplicitPrefix() {
        assertEquals("0.00", spel.apply("spel:#total_amount == null ? '0.00' : #total_amount.toString()",
                row("total_amount", null)));
    }

    @Test
    @DisplayName("SpEL: 无动词前缀→SpEL 兜底")
    void spelNoVerbFallback() {
        assertTrue(spel.supports("#status == 1 and #total_amount != null"));
        assertEquals(true, spel.apply("#status == 1 and #total_amount != null",
                row("status", 1, "total_amount", 100.0)));
    }

    @Test
    @DisplayName("SpEL: 求值异常→null+不传播")
    void spelExceptionReturnsNull() {
        assertNull(spel.apply("#nonexistent.invalid.method()", row("status", 1)));
    }

    // ===== Composite 路由 =====

    @Test
    @DisplayName("Composite: 四动词→SimpleDsl")
    void compositeRoutesDsl() {
        assertEquals("WAIT_SHIP", composite.apply("enum:status{1=WAIT_SHIP}?UNKNOWN", row("status", 1)));
        assertEquals("AB", composite.apply("concat:\"A\",\"B\"", row()));
    }

    @Test
    @DisplayName("Composite: spel:/无动词→SpEL")
    void compositeRoutesSpel() {
        assertEquals(true, composite.apply("#status == 1", row("status", 1)));
    }

    // ===== referencedColumns =====

    @Test
    @DisplayName("referencedColumns: enum 返回源列")
    void referencedColumnsEnum() {
        assertTrue(dsl.referencedColumns("enum:status{1=A}").contains("status"));
    }

    @Test
    @DisplayName("referencedColumns: SpEL 返回 #var 引用")
    void referencedColumnsSpel() {
        assertTrue(spel.referencedColumns("#status == 1 and #total_amount > 0").contains("status"));
        assertTrue(spel.referencedColumns("#status == 1 and #total_amount > 0").contains("total_amount"));
    }

    // ===== supports =====

    @Test
    @DisplayName("supports: SimpleDsl 认四动词, SpEL 认其他")
    void supportsRouting() {
        assertTrue(dsl.supports("enum:x{1=A}"));
        assertTrue(dsl.supports("concat:a,b"));
        assertTrue(dsl.supports("substring:x,0,1"));
        assertTrue(dsl.supports("coalesce:a,b"));
        assertTrue(!dsl.supports("#status == 1"));
        assertTrue(spel.supports("#status == 1"));
        assertTrue(!spel.supports("enum:x{1=A}"));
    }
}
