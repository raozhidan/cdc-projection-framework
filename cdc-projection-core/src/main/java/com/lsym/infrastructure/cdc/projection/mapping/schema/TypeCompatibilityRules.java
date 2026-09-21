package com.lsym.infrastructure.cdc.projection.mapping.schema;

import java.sql.Types;
import java.util.Map;
import java.util.Set;

/**
 * 源列到目标列的类型兼容性规则，对应启动期 R3-R6 规则。
 *
 * <p>采用<b>白名单</b>策略：转换除非被显式证明安全，否则一律视为缩窄并拒绝（fail closed）。
 * 纯 {@link Types} 常量逻辑，不依赖数据库连接与 Spring 容器。</p>
 *
 * <p>该策略解决的真实风险：{@code decimal(10,4)} 写入 {@code decimal(10,2)} 或 {@code int}
 * 在 MySQL 非严格模式下会静默截断金额，逐行腐败数据且无异常可见。</p>
 *
 * @author lsym
 */
public final class TypeCompatibilityRules {

    /**
     * 整型放宽阶梯：键为源类型，值为允许放宽到的目标类型集合
     */
    private static final Map<Integer, Set<Integer>> INTEGER_WIDENING = Map.of(
            Types.TINYINT, Set.of(Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT),
            Types.SMALLINT, Set.of(Types.SMALLINT, Types.INTEGER, Types.BIGINT),
            Types.INTEGER, Set.of(Types.INTEGER, Types.BIGINT),
            Types.BIGINT, Set.of(Types.BIGINT),
            Types.BIT, Set.of(Types.BIT, Types.BOOLEAN, Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT),
            Types.BOOLEAN, Set.of(Types.BOOLEAN, Types.BIT, Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT));

    /**
     * 定点数值类型
     */
    private static final Set<Integer> EXACT_NUMERIC = Set.of(
            Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.DECIMAL, Types.NUMERIC);

    /**
     * 浮点数值类型
     */
    private static final Set<Integer> APPROXIMATE_NUMERIC = Set.of(Types.REAL, Types.FLOAT, Types.DOUBLE);

    /**
     * 字符类型
     */
    private static final Set<Integer> CHARACTER = Set.of(
            Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR, Types.NVARCHAR,
            Types.LONGNVARCHAR, Types.CLOB, Types.NCLOB);

    /**
     * 时间类型
     */
    private static final Set<Integer> TEMPORAL = Set.of(
            Types.DATE, Types.TIME, Types.TIMESTAMP, Types.TIME_WITH_TIMEZONE, Types.TIMESTAMP_WITH_TIMEZONE);

    /**
     * 时间类型放宽阶梯
     */
    private static final Map<Integer, Set<Integer>> TEMPORAL_WIDENING = Map.of(
            Types.DATE, Set.of(Types.DATE, Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE),
            Types.TIME, Set.of(Types.TIME, Types.TIME_WITH_TIMEZONE),
            Types.TIME_WITH_TIMEZONE, Set.of(Types.TIME_WITH_TIMEZONE),
            Types.TIMESTAMP, Set.of(Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE),
            Types.TIMESTAMP_WITH_TIMEZONE, Set.of(Types.TIMESTAMP_WITH_TIMEZONE));

    private TypeCompatibilityRules() {
    }

    /**
     * 判断源列到目标列的转换是否安全（R3 白名单）。
     *
     * <p>允许的放宽：整型阶梯 {@code TINYINT->SMALLINT->INTEGER->BIGINT}、
     * {@code DECIMAL->DECIMAL} 且精度与标度均不减小、{@code VARCHAR(n)->VARCHAR(m>=n)}、
     * 任意类型到足够大的 {@code VARCHAR}、时间类型 {@code DATE->TIMESTAMP}。
     * 未列入者一律不兼容。</p>
     *
     * @param source 源列定义，不允许为空
     * @param target 目标列定义，不允许为空
     * @return true 表示转换安全
     * @throws IllegalArgumentException 任一入参为空
     */
    public static boolean isCompatible(ColumnDefinition source, ColumnDefinition target) {
        requireColumns(source, target);
        int sourceType = source.dataType();
        int targetType = target.dataType();

        if (isCharacter(targetType)) {
            return isCharacter(sourceType) ? !isVarcharTruncation(source, target) : true;
        }
        if (isCharacter(sourceType)) {
            return false;
        }
        if (isExactNumeric(sourceType) && isExactNumeric(targetType)) {
            return isExactNumericCompatible(source, target);
        }
        if (isApproximateNumeric(sourceType)) {
            return isApproximateNumeric(targetType) && approximateRank(targetType) >= approximateRank(sourceType);
        }
        if (isApproximateNumeric(targetType)) {
            return isExactNumeric(sourceType);
        }
        if (isTemporal(sourceType) && isTemporal(targetType)) {
            return TEMPORAL_WIDENING.getOrDefault(sourceType, Set.of()).contains(targetType);
        }
        return sourceType == targetType;
    }

    /**
     * 判断源列到目标列的转换是否缩窄（R3 的反面）。
     *
     * @param source 源列定义，不允许为空
     * @param target 目标列定义，不允许为空
     * @return true 表示转换缩窄，必须拒绝
     * @throws IllegalArgumentException 任一入参为空
     */
    public static boolean isNarrowing(ColumnDefinition source, ColumnDefinition target) {
        return !isCompatible(source, target);
    }

    /**
     * 判断是否发生数值标度截断（R4）。
     *
     * <p>双侧均为数值且均有标度，目标标度小于源标度时命中。
     * {@code decimalDigits} 为空表示该类型无标度概念（如 {@code VARCHAR}），不参与判定，
     * 不能与标度 0 的 {@code decimal(10,0)} 混淆。</p>
     *
     * @param source 源列定义，不允许为空
     * @param target 目标列定义，不允许为空
     * @return true 表示标度被截断
     * @throws IllegalArgumentException 任一入参为空
     */
    public static boolean isScaleTruncation(ColumnDefinition source, ColumnDefinition target) {
        requireColumns(source, target);
        if (!isNumeric(source.dataType()) || !isNumeric(target.dataType())) {
            return false;
        }
        Integer sourceScale = source.decimalDigits();
        Integer targetScale = target.decimalDigits();
        if (sourceScale == null || targetScale == null) {
            return false;
        }
        return targetScale < sourceScale;
    }

    /**
     * 判断是否发生数值精度（整数位）截断（R5）。
     *
     * <p>双侧均为数值且目标整数位少于源整数位时命中，整数位为 {@code columnSize - decimalDigits}。</p>
     *
     * @param source 源列定义，不允许为空
     * @param target 目标列定义，不允许为空
     * @return true 表示整数位被截断
     * @throws IllegalArgumentException 任一入参为空
     */
    public static boolean isPrecisionTruncation(ColumnDefinition source, ColumnDefinition target) {
        requireColumns(source, target);
        if (!isNumeric(source.dataType()) || !isNumeric(target.dataType())) {
            return false;
        }
        return integerDigits(target) < integerDigits(source);
    }

    /**
     * 判断是否发生字符长度截断（R6）。
     *
     * <p>双侧均为字符类型且目标长度小于源长度时命中。
     * 长度为 0 或负数视为「无界」（如 {@code CLOB}），永不小于任何长度。</p>
     *
     * @param source 源列定义，不允许为空
     * @param target 目标列定义，不允许为空
     * @return true 表示长度被截断
     * @throws IllegalArgumentException 任一入参为空
     */
    public static boolean isVarcharTruncation(ColumnDefinition source, ColumnDefinition target) {
        requireColumns(source, target);
        if (!isCharacter(source.dataType()) || !isCharacter(target.dataType())) {
            return false;
        }
        int targetSize = target.columnSize();
        if (targetSize <= 0) {
            return false;
        }
        int sourceSize = source.columnSize();
        if (sourceSize <= 0) {
            return true;
        }
        return targetSize < sourceSize;
    }

    /**
     * 判断 JDBC 类型是否为数值类型（含定点与浮点）。
     *
     * @param jdbcType JDBC 类型码
     * @return true 表示数值类型
     */
    private static boolean isNumeric(int jdbcType) {
        return EXACT_NUMERIC.contains(jdbcType) || APPROXIMATE_NUMERIC.contains(jdbcType);
    }

    /**
     * 判断 JDBC 类型是否为字符类型。
     *
     * @param jdbcType JDBC 类型码
     * @return true 表示字符类型
     */
    private static boolean isCharacter(int jdbcType) {
        return CHARACTER.contains(jdbcType);
    }

    /**
     * 判断 JDBC 类型是否为定点数值类型。
     *
     * @param jdbcType JDBC 类型码
     * @return true 表示定点数值
     */
    private static boolean isExactNumeric(int jdbcType) {
        return EXACT_NUMERIC.contains(jdbcType);
    }

    /**
     * 判断 JDBC 类型是否为浮点数值类型。
     *
     * @param jdbcType JDBC 类型码
     * @return true 表示浮点数值
     */
    private static boolean isApproximateNumeric(int jdbcType) {
        return APPROXIMATE_NUMERIC.contains(jdbcType);
    }

    /**
     * 判断 JDBC 类型是否为时间类型。
     *
     * @param jdbcType JDBC 类型码
     * @return true 表示时间类型
     */
    private static boolean isTemporal(int jdbcType) {
        return TEMPORAL.contains(jdbcType);
    }

    /**
     * 计算数值列的整数位数。
     *
     * @param column 列定义
     * @return 整数位数，即 {@code columnSize - decimalDigits}
     */
    private static int integerDigits(ColumnDefinition column) {
        int scale = column.decimalDigits() == null ? 0 : column.decimalDigits();
        return column.columnSize() - scale;
    }

    /**
     * 定点数值之间的兼容性判定：整型走阶梯白名单，涉及 DECIMAL 时校验精度与标度均不减小。
     *
     * @param source 源列定义
     * @param target 目标列定义
     * @return true 表示兼容
     */
    private static boolean isExactNumericCompatible(ColumnDefinition source, ColumnDefinition target) {
        int sourceType = source.dataType();
        int targetType = target.dataType();
        boolean sourceIsDecimal = sourceType == Types.DECIMAL || sourceType == Types.NUMERIC;
        boolean targetIsDecimal = targetType == Types.DECIMAL || targetType == Types.NUMERIC;
        if (!sourceIsDecimal && !targetIsDecimal) {
            return INTEGER_WIDENING.getOrDefault(sourceType, Set.of()).contains(targetType);
        }
        if (sourceIsDecimal && !targetIsDecimal) {
            return false;
        }
        return !isScaleTruncation(source, target) && !isPrecisionTruncation(source, target);
    }

    /**
     * 浮点类型的精度秩，用于判断浮点之间是否放宽。
     *
     * @param jdbcType JDBC 类型码
     * @return 精度秩，值越大精度越高
     */
    private static int approximateRank(int jdbcType) {
        if (jdbcType == Types.REAL) {
            return 1;
        }
        if (jdbcType == Types.FLOAT) {
            return 2;
        }
        return 3;
    }

    /**
     * 校验列定义入参非空。
     *
     * @param source 源列定义
     * @param target 目标列定义
     * @throws IllegalArgumentException 任一入参为空
     */
    private static void requireColumns(ColumnDefinition source, ColumnDefinition target) {
        if (source == null) {
            throw new IllegalArgumentException("源列定义不能为空");
        }
        if (target == null) {
            throw new IllegalArgumentException("目标列定义不能为空");
        }
    }
}
