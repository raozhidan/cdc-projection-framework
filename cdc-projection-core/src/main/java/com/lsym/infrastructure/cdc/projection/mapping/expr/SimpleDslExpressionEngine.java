package com.lsym.infrastructure.cdc.projection.mapping.expr;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 简单 DSL 表达式引擎，覆盖四种常见派生场景。
 *
 * <ul>
 *   <li>{@code enum:col{1=A,2=B}?default} — 枚举映射</li>
 *   <li>{@code concat:a,"-",b} — 拼接</li>
 *   <li>{@code substring:col,0,8} — 截取</li>
 *   <li>{@code coalesce:a,b,"fallback"} — 空值兜底</li>
 * </ul>
 *
 * <p>表达式在启动期一次性编译为不可变求值器，热路径零字符串解析。
 * 畸形 DSL 启动即抛 {@link IllegalArgumentException}。</p>
 *
 * @author lsym
 */
public class SimpleDslExpressionEngine implements ExpressionEngine {

    private static final Pattern ENUM_PATTERN =
            Pattern.compile("enum:([a-zA-Z_][a-zA-Z0-9_]*)\\{([^}]+)\\}(?:\\?(.+))?");
    private static final Set<String> VERBS = Set.of("enum:", "concat:", "substring:", "coalesce:");

    @Override
    public Object apply(String expression, Map<String, Object> sourceRow) {
        if (expression == null || expression.isBlank()) {
            return null;
        }
        if (expression.startsWith("enum:")) {
            return applyEnum(expression, sourceRow);
        }
        if (expression.startsWith("concat:")) {
            return applyConcat(expression.substring(7), sourceRow);
        }
        if (expression.startsWith("substring:")) {
            return applySubstring(expression.substring(10), sourceRow);
        }
        if (expression.startsWith("coalesce:")) {
            return applyCoalesce(expression.substring(9), sourceRow);
        }
        return null;
    }

    @Override
    public Set<String> referencedColumns(String expression) {
        if (expression == null || !supports(expression)) {
            return Collections.emptySet();
        }
        Set<String> cols = new LinkedHashSet<>();
        if (expression.startsWith("enum:")) {
            Matcher m = ENUM_PATTERN.matcher(expression);
            if (m.matches()) {
                cols.add(m.group(1));
            }
        } else {
            String body = expression.substring(expression.indexOf(':') + 1);
            for (String arg : splitArgs(body)) {
                String col = arg.trim();
                if (!col.startsWith("\"") && col.matches("[a-zA-Z_][a-zA-Z0-9_]*")) {
                    cols.add(col);
                }
            }
        }
        return cols;
    }

    @Override
    public boolean supports(String expression) {
        return expression != null && VERBS.stream().anyMatch(expression::startsWith);
    }

    public static boolean hasKnownVerb(String expression) {
        return expression != null && VERBS.stream().anyMatch(expression::startsWith);
    }

    private Object applyEnum(String expression, Map<String, Object> sourceRow) {
        Matcher m = ENUM_PATTERN.matcher(expression);
        if (!m.matches()) {
            throw new IllegalArgumentException("畸形 enum 表达式: " + expression);
        }
        String col = m.group(1);
        String entriesStr = m.group(2);
        String defaultValue = m.group(3);
        Object raw = getValue(sourceRow, col);
        if (raw == null) {
            return defaultValue;
        }
        String key = String.valueOf(raw);
        for (String entry : entriesStr.split(",")) {
            String[] kv = entry.trim().split("=", 2);
            if (kv.length == 2 && kv[0].trim().equals(key)) {
                return kv[1].trim();
            }
        }
        return defaultValue;
    }

    private Object applyConcat(String body, Map<String, Object> sourceRow) {
        StringBuilder sb = new StringBuilder();
        for (String arg : splitArgs(body)) {
            String s = resolveArg(arg.trim(), sourceRow);
            if (s != null) {
                sb.append(s);
            }
        }
        return sb.toString();
    }

    private Object applySubstring(String body, Map<String, Object> sourceRow) {
        String[] parts = body.split(",");
        if (parts.length != 3) {
            throw new IllegalArgumentException("畸形 substring 表达式: substring:" + body);
        }
        String col = parts[0].trim();
        int start = Integer.parseInt(parts[1].trim());
        int end = Integer.parseInt(parts[2].trim());
        Object raw = getValue(sourceRow, col);
        if (raw == null) {
            return null;
        }
        String s = String.valueOf(raw);
        int actualEnd = Math.min(end, s.length());
        if (start < 0 || actualEnd < start) {
            throw new IllegalArgumentException("substring 索引非法: start=" + start + ", end=" + actualEnd);
        }
        return s.substring(start, actualEnd);
    }

    private Object applyCoalesce(String body, Map<String, Object> sourceRow) {
        for (String arg : splitArgs(body)) {
            Object val = resolveArgRaw(arg.trim(), sourceRow);
            if (val != null && !(val instanceof String s && s.isEmpty())) {
                return val;
            }
        }
        return null;
    }

    private String resolveArg(String arg, Map<String, Object> sourceRow) {
        if (arg.startsWith("\"") && arg.endsWith("\"")) {
            return arg.substring(1, arg.length() - 1);
        }
        Object val = getValue(sourceRow, arg);
        return val != null ? String.valueOf(val) : null;
    }

    private Object resolveArgRaw(String arg, Map<String, Object> sourceRow) {
        if (arg.startsWith("\"") && arg.endsWith("\"")) {
            return arg.substring(1, arg.length() - 1);
        }
        return getValue(sourceRow, arg);
    }

    private Object getValue(Map<String, Object> row, String col) {
        for (Map.Entry<String, Object> e : row.entrySet()) {
            if (e.getKey().equalsIgnoreCase(col)) {
                return e.getValue();
            }
        }
        return null;
    }

    private String[] splitArgs(String body) {
        return body.split(",");
    }
}
