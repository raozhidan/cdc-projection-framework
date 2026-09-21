package com.lsym.infrastructure.cdc.projection.mapping.schema;

import java.sql.DatabaseMetaData;

/**
 * 单列元数据定义，字段与 {@link DatabaseMetaData#getColumns} 结果集一一对应。
 *
 * <p>{@code decimalDigits} 使用 {@link Integer} 而非 {@code int}：
 * {@code DECIMAL_DIGITS} 对非数值类型返回 SQL NULL，若用 {@code rs.getInt} 会得到 0，
 * 使 {@code decimal(10,0)}（标度 0）与 {@code varchar(10)}（无标度）被混淆。</p>
 *
 * @param tableName       表名（驱动报告的原始大小写）
 * @param columnName      列名（驱动报告的原始大小写）
 * @param typeName        数据库类型名，如 {@code DECIMAL}
 * @param dataType        JDBC 类型码，取值见 {@link java.sql.Types}
 * @param columnSize      列长度或数值精度
 * @param decimalDigits   数值标度，非数值类型为 null
 * @param nullable        可空性，取值见 {@link DatabaseMetaData#columnNullable}
 * @param columnDef       默认值表达式，可空
 * @param isGenerated     是否生成列，取值 {@code YES} / {@code NO}
 * @param ordinalPosition 列序号，从 1 开始
 * @author lsym
 */
public record ColumnDefinition(String tableName, String columnName, String typeName, int dataType,
                               int columnSize, Integer decimalDigits, int nullable, String columnDef,
                               String isGenerated,
    String isAutoincrement, int ordinalPosition) {

    /**
     * 是否为生成列（生成列不得出现在写列清单，写入会触发 MySQL ERROR 3105）。
     *
     * @return true 表示生成列
     */
    public boolean generatedColumn() {
        return "YES".equalsIgnoreCase(isGenerated);
    }

    /**
     * 是否允许为 NULL。
     *
     * @return true 表示可空
     */
    public boolean nullableColumn() {
        return nullable == DatabaseMetaData.columnNullable;
    }
}
