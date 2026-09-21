package com.lsym.infrastructure.cdc.projection.mapping.schema;

/**
 * 单条 schema 校验违规记录。
 *
 * <p>对应启动期 R1-R14 规则的一次命中。校验必须枚举全部违规而非只报第一条，
 * 使运维一次看到全部需要修复的 DDL 问题。</p>
 *
 * @param ruleId     规则编号，如 {@code R4}
 * @param severity   严重度
 * @param tableName  涉及表名，可空
 * @param columnName 涉及列名，可空
 * @param expected   期望形态描述，可空
 * @param actual     实际形态描述，可空
 * @param message    中文说明
 * @author lsym
 */
public record SchemaViolation(String ruleId, Severity severity, String tableName, String columnName,
                              String expected, String actual, String message) {

    /**
     * 违规严重度。
     *
     * @author lsym
     */
    public enum Severity {

        /**
         * 致命：{@code diff-mode=VALIDATE} 下启动即失败
         */
        FATAL,

        /**
         * 警告：记录日志但不阻塞启动
         */
        WARN,

        /**
         * 提示：仅观测用
         */
        INFO
    }

    /**
     * 构造致命违规。
     *
     * @param ruleId     规则编号
     * @param tableName  表名
     * @param columnName 列名
     * @param message    中文说明
     * @return 违规记录
     */
    public static SchemaViolation fatal(String ruleId, String tableName, String columnName, String message) {
        return new SchemaViolation(ruleId, Severity.FATAL, tableName, columnName, null, null, message);
    }

    /**
     * 构造警告违规。
     *
     * @param ruleId     规则编号
     * @param tableName  表名
     * @param columnName 列名
     * @param message    中文说明
     * @return 违规记录
     */
    public static SchemaViolation warn(String ruleId, String tableName, String columnName, String message) {
        return new SchemaViolation(ruleId, Severity.WARN, tableName, columnName, null, null, message);
    }

    /**
     * 是否为致命违规。
     *
     * @return true 表示致命
     */
    public boolean fatalViolation() {
        return severity == Severity.FATAL;
    }

    /**
     * 格式化为单行中文描述，用于启动失败异常与日志。
     *
     * @return 形如 {@code R4 FATAL table.column: 说明 (期望=..., 实际=...)} 的单行文本
     */
    public String format() {
        StringBuilder builder = new StringBuilder();
        builder.append(ruleId).append(' ').append(severity).append(' ');
        if (tableName != null && !tableName.isEmpty()) {
            builder.append(tableName);
            if (columnName != null && !columnName.isEmpty()) {
                builder.append('.').append(columnName);
            }
            builder.append(": ");
        } else if (columnName != null && !columnName.isEmpty()) {
            builder.append(columnName).append(": ");
        }
        builder.append(message == null ? "" : message);
        if (expected != null || actual != null) {
            builder.append(" (期望=").append(expected).append(", 实际=").append(actual).append(')');
        }
        return builder.toString();
    }
}
