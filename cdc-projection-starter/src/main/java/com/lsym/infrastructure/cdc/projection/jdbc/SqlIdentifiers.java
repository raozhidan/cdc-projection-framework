package com.lsym.infrastructure.cdc.projection.jdbc;

import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * SQL 标识符安全校验工具。
 *
 * <p>防止配置中的表名/列名通过字符串拼接进入 SQL 文本时引发注入。
 * 所有到 SQL 文本的标识符必须通过 {@link #requireSafe(String)} 校验；
 * 聚合配置中的函数片段必须通过 {@link #requireSafeAggregateFunction(String)} 校验。
 * 值永远通过 {@code ?} 参数绑定，不经过本校验。</p>
 *
 * @author lsym
 */
public final class SqlIdentifiers {

    private static final Pattern SAFE = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*(\\.[a-zA-Z_][a-zA-Z0-9_]*)?$");

    /**
     * 聚合函数片段允许的字符白名单：标识符字符、括号、逗号、空格与算术运算符。
     * 引号、分号、注释符、字符串字面量等注入载体一律拒绝。
     */
    private static final Pattern SAFE_FUNCTION_BODY =
            Pattern.compile("^[A-Za-z0-9_(),\\s+\\-*/.]+$");

    /**
     * 聚合函数片段允许的引导函数名白名单
     */
    private static final Set<String> ALLOWED_FUNCTION_HEADS = Set.of(
            "COUNT", "SUM", "MIN", "MAX", "AVG", "COALESCE", "IFNULL",
            "ROUND", "ABS", "GREATEST", "LEAST");

    /**
     * 引导函数名（片段首个标识符）
     */
    private static final Pattern FUNCTION_HEAD = Pattern.compile("^([A-Za-z_][A-Za-z0-9_]*)\\s*\\(");

    private SqlIdentifiers() {
    }

    /**
     * 校验标识符只含字母、数字、下划线，至多一个点（schema.table）。
     *
     * @param name 标识符
     * @throws IllegalArgumentException 当标识符不安全时
     */
    public static void requireSafe(String name) {
        if (!isSafe(name)) {
            throw new IllegalArgumentException("不安全的 SQL 标识符: " + name);
        }
    }

    /**
     * 判断标识符是否安全（只含字母、数字、下划线，至多一个点）。
     *
     * @param name 标识符
     * @return true 表示安全
     */
    public static boolean isSafe(String name) {
        return name != null && SAFE.matcher(name).matches();
    }

    /**
     * 校验聚合函数片段（如 {@code COUNT(*)}、{@code SUM(qty * price)}、{@code COALESCE(SUM(qty), 0)}）。
     *
     * <p>规则：引导函数名必须在白名单内（COUNT/SUM/MIN/MAX/AVG/COALESCE 等）；
     * 片段只允许标识符、数字、括号、逗号、空格与算术运算符；括号必须配对。
     * 引号、分号、注释符、比较与逻辑运算符等会被直接拒绝，
     * 杜绝 YAML 聚合配置成为 SQL 注入面。</p>
     *
     * @param function 聚合函数片段
     * @throws IllegalArgumentException 当片段不安全时
     */
    public static void requireSafeAggregateFunction(String function) {
        if (function == null) {
            throw new IllegalArgumentException("聚合函数片段不能为空");
        }
        String trimmed = function.trim();
        java.util.regex.Matcher head = FUNCTION_HEAD.matcher(trimmed);
        if (!trimmed.contains("(") || !head.find()) {
            throw new IllegalArgumentException("不安全的聚合函数片段（缺少函数调用）: " + function);
        }
        String headName = head.group(1).toUpperCase(Locale.ROOT);
        if (!ALLOWED_FUNCTION_HEADS.contains(headName)) {
            throw new IllegalArgumentException("不安全的聚合函数片段（函数不在白名单）: " + function);
        }
        if (!SAFE_FUNCTION_BODY.matcher(trimmed).matches()) {
            throw new IllegalArgumentException("不安全的聚合函数片段（含非法字符）: " + function);
        }
        int depth = 0;
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth < 0) {
                    break;
                }
            }
        }
        if (depth != 0) {
            throw new IllegalArgumentException("不安全的聚合函数片段（括号不配对）: " + function);
        }
    }
}
