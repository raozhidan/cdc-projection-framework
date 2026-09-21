package com.lsym.infrastructure.cdc.projection.mapping.schema;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.DatabaseMetaData;
import java.sql.Types;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 列类型兼容性规则单测，覆盖 R3-R6 规则。
 *
 * <p>纯逻辑测试，不依赖数据库与 Spring 容器。</p>
 *
 * @author lsym
 */
class TypeCompatibilityRulesTest {

    /**
     * 构造数值列定义。
     *
     * @param name  列名
     * @param type  JDBC 类型码
     * @param size  精度
     * @param scale 标度，可空表示无标度
     * @return 列定义
     */
    private static ColumnDefinition numeric(String name, int type, int size, Integer scale) {
        return new ColumnDefinition("t", name, "N", type, size, scale,
                DatabaseMetaData.columnNullable, null, "NO", "NO", 1);
    }

    /**
     * 构造字符列定义。
     *
     * @param name 列名
     * @param size 长度，0 表示无界
     * @return 列定义
     */
    private static ColumnDefinition varchar(String name, int size) {
        return new ColumnDefinition("t", name, "VARCHAR", Types.VARCHAR, size, null,
                DatabaseMetaData.columnNullable, null, "NO", "NO", 1);
    }

    /**
     * 构造时间列定义。
     *
     * @param name 列名
     * @param type JDBC 类型码
     * @return 列定义
     */
    private static ColumnDefinition temporal(String name, int type) {
        return new ColumnDefinition("t", name, "T", type, 19, null,
                DatabaseMetaData.columnNullable, null, "NO", "NO", 1);
    }

    /**
     * 允许放宽的类型对。
     *
     * @return 参数流
     */
    static Stream<Arguments> allowedWidenings() {
        return Stream.of(
                Arguments.of("INTEGER->BIGINT",
                        numeric("a", Types.INTEGER, 10, 0), numeric("b", Types.BIGINT, 19, 0)),
                Arguments.of("VARCHAR(32)->VARCHAR(64)", varchar("a", 32), varchar("b", 64)),
                Arguments.of("DECIMAL(10,2)->DECIMAL(12,4)",
                        numeric("a", Types.DECIMAL, 10, 2), numeric("b", Types.DECIMAL, 12, 4)),
                Arguments.of("TINYINT->INTEGER",
                        numeric("a", Types.TINYINT, 3, 0), numeric("b", Types.INTEGER, 10, 0)),
                Arguments.of("SMALLINT->BIGINT",
                        numeric("a", Types.SMALLINT, 5, 0), numeric("b", Types.BIGINT, 19, 0)),
                Arguments.of("DECIMAL(10,4)->VARCHAR(255)",
                        numeric("a", Types.DECIMAL, 10, 4), varchar("b", 255)),
                Arguments.of("BIGINT->VARCHAR(255)",
                        numeric("a", Types.BIGINT, 19, 0), varchar("b", 255)),
                Arguments.of("DECIMAL(10,4)->DECIMAL(10,4) 同型",
                        numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.DECIMAL, 10, 4)),
                Arguments.of("DATE->TIMESTAMP", temporal("a", Types.DATE), temporal("b", Types.TIMESTAMP)),
                Arguments.of("VARCHAR(64)->VARCHAR(0) 无界目标", varchar("a", 64), varchar("b", 0)));
    }

    /**
     * 禁止缩窄的类型对。
     *
     * @return 参数流
     */
    static Stream<Arguments> rejectedNarrowings() {
        return Stream.of(
                Arguments.of("BIGINT->INTEGER",
                        numeric("a", Types.BIGINT, 19, 0), numeric("b", Types.INTEGER, 10, 0)),
                Arguments.of("DECIMAL(10,4)->INTEGER",
                        numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.INTEGER, 10, 0)),
                Arguments.of("DOUBLE->DECIMAL(10,2)",
                        numeric("a", Types.DOUBLE, 17, null), numeric("b", Types.DECIMAL, 10, 2)),
                Arguments.of("TIMESTAMP->DATE", temporal("a", Types.TIMESTAMP), temporal("b", Types.DATE)),
                Arguments.of("VARCHAR(64)->VARCHAR(32)", varchar("a", 64), varchar("b", 32)),
                Arguments.of("DECIMAL(10,4)->DECIMAL(10,2)",
                        numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.DECIMAL, 10, 2)),
                Arguments.of("DECIMAL(12,2)->DECIMAL(10,2)",
                        numeric("a", Types.DECIMAL, 12, 2), numeric("b", Types.DECIMAL, 10, 2)),
                Arguments.of("VARCHAR(32)->INTEGER",
                        varchar("a", 32), numeric("b", Types.INTEGER, 10, 0)),
                Arguments.of("INTEGER->SMALLINT",
                        numeric("a", Types.INTEGER, 10, 0), numeric("b", Types.SMALLINT, 5, 0)),
                Arguments.of("DOUBLE->REAL",
                        numeric("a", Types.DOUBLE, 17, null), numeric("b", Types.REAL, 7, null)));
    }

    @ParameterizedTest(name = "允许放宽: {0}")
    @MethodSource("allowedWidenings")
    @DisplayName("白名单内的放宽转换判定为兼容且非缩窄")
    void allowedWideningIsCompatible(String label, ColumnDefinition source, ColumnDefinition target) {
        assertTrue(TypeCompatibilityRules.isCompatible(source, target), label);
        assertFalse(TypeCompatibilityRules.isNarrowing(source, target), label);
    }

    @ParameterizedTest(name = "禁止缩窄: {0}")
    @MethodSource("rejectedNarrowings")
    @DisplayName("白名单外的缩窄转换判定为不兼容")
    void narrowingIsRejected(String label, ColumnDefinition source, ColumnDefinition target) {
        assertFalse(TypeCompatibilityRules.isCompatible(source, target), label);
        assertTrue(TypeCompatibilityRules.isNarrowing(source, target), label);
    }

    @Test
    @DisplayName("R4 标度截断：目标标度更小命中，标度不减或标度 0 同型不命中")
    void scaleTruncationRule() {
        assertTrue(TypeCompatibilityRules.isScaleTruncation(
                numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.DECIMAL, 10, 2)));
        assertFalse(TypeCompatibilityRules.isScaleTruncation(
                numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.DECIMAL, 12, 4)));
        assertFalse(TypeCompatibilityRules.isScaleTruncation(
                numeric("a", Types.DECIMAL, 10, 0), numeric("b", Types.DECIMAL, 10, 0)));
        assertTrue(TypeCompatibilityRules.isScaleTruncation(
                numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.INTEGER, 10, 0)));
    }

    @Test
    @DisplayName("DECIMAL_DIGITS 空与 0 不可混淆：varchar(10) 无标度，decimal(10,0) 标度 0")
    void decimalDigitsNullIsNotZero() {
        ColumnDefinition varcharTen = varchar("a", 10);
        ColumnDefinition decimalTenZero = numeric("b", Types.DECIMAL, 10, 0);
        assertNull(varcharTen.decimalDigits(), "varchar 的 decimalDigits 必须为空");
        assertEquals(Integer.valueOf(0), decimalTenZero.decimalDigits(), "decimal(10,0) 的标度必须是 0");
        assertFalse(TypeCompatibilityRules.isScaleTruncation(varcharTen, decimalTenZero),
                "无标度源不参与标度截断判定");
        assertFalse(TypeCompatibilityRules.isScaleTruncation(decimalTenZero, varcharTen),
                "字符目标不参与标度截断判定");
    }

    @Test
    @DisplayName("R5 精度截断：目标整数位更少命中，整数位不减不命中")
    void precisionTruncationRule() {
        assertTrue(TypeCompatibilityRules.isPrecisionTruncation(
                numeric("a", Types.DECIMAL, 12, 2), numeric("b", Types.DECIMAL, 10, 2)));
        assertFalse(TypeCompatibilityRules.isPrecisionTruncation(
                numeric("a", Types.DECIMAL, 10, 2), numeric("b", Types.DECIMAL, 12, 2)));
        assertFalse(TypeCompatibilityRules.isPrecisionTruncation(
                numeric("a", Types.DECIMAL, 10, 2), numeric("b", Types.DECIMAL, 10, 2)));
        assertFalse(TypeCompatibilityRules.isPrecisionTruncation(
                varchar("a", 64), varchar("b", 32)), "字符类型不参与数值精度判定");
    }

    @Test
    @DisplayName("R6 字符长度截断：目标更短命中，目标更长或无界不命中")
    void varcharTruncationRule() {
        assertTrue(TypeCompatibilityRules.isVarcharTruncation(varchar("a", 64), varchar("b", 32)));
        assertFalse(TypeCompatibilityRules.isVarcharTruncation(varchar("a", 32), varchar("b", 64)));
        assertFalse(TypeCompatibilityRules.isVarcharTruncation(varchar("a", 64), varchar("b", 0)),
                "长度 0 视为无界，永不更小");
        assertFalse(TypeCompatibilityRules.isVarcharTruncation(varchar("a", 64), varchar("b", -1)),
                "负长度视为无界，永不更小");
        assertFalse(TypeCompatibilityRules.isVarcharTruncation(
                numeric("a", Types.DECIMAL, 10, 4), numeric("b", Types.DECIMAL, 10, 2)),
                "数值类型不参与字符长度判定");
    }

    @Test
    @DisplayName("列定义入参为空时抛出中文异常")
    void nullColumnRejected() {
        ColumnDefinition column = varchar("a", 32);
        assertThrows(IllegalArgumentException.class,
                () -> TypeCompatibilityRules.isCompatible(null, column));
        assertThrows(IllegalArgumentException.class,
                () -> TypeCompatibilityRules.isCompatible(column, null));
    }
}
