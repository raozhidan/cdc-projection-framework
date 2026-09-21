package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Date;

/**
 * 目标列类型驱动的值强转。
 *
 * <p>替代手写 SnapshotLoader 的 toLong/toInteger 方法，
 * 按 {@link ColumnDefinition#dataType()} 将 JDBC 原始值转为目标类型。</p>
 *
 * <p>时间类型适配：源侧常见毫秒时间戳（Long/String 数字串）、ISO 文本、
 * {@link LocalDateTime} 等，统一转为 JDBC 时间对象；无法识别的格式原样透传，
 * 由数据库报错暴露真实数据问题。</p>
 *
 * @author lsym
 */
public final class ValueCoercion {

    private ValueCoercion() {
    }

    /**
     * 按目标列类型强转值。
     *
     * @param targetColumn 目标列定义
     * @param rawValue     JDBC 原始值
     * @return 强转后的值
     */
    public static Object to(ColumnDefinition targetColumn, Object rawValue) {
        if (rawValue == null) {
            return null;
        }
        int type = targetColumn.dataType();
        switch (type) {
            case Types.BIGINT:
                return toLong(rawValue);
            case Types.INTEGER:
            case Types.SMALLINT:
            case Types.TINYINT:
                return toInteger(rawValue);
            case Types.DECIMAL:
            case Types.NUMERIC:
                return toBigDecimal(rawValue);
            case Types.DOUBLE:
            case Types.FLOAT:
            case Types.REAL:
                return toDouble(rawValue);
            case Types.VARCHAR:
            case Types.CHAR:
            case Types.LONGVARCHAR:
            case Types.NVARCHAR:
            case Types.NCHAR:
                return rawValue.toString();
            case Types.BOOLEAN:
            case Types.BIT:
                return toBoolean(rawValue);
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return toTimestamp(rawValue);
            case Types.DATE:
                return toDate(rawValue);
            case Types.TIME:
            case Types.TIME_WITH_TIMEZONE:
                return toTime(rawValue);
            default:
                return rawValue;
        }
    }

    /**
     * 转 TIMESTAMP：支持 epoch 毫秒（Number/数字串）、ISO 文本、
     * LocalDateTime、java.util.Date；无法识别原样返回。
     */
    static Object toTimestamp(Object v) {
        if (v instanceof Timestamp ts) {
            return ts;
        }
        if (v instanceof Date d) {
            return new Timestamp(d.getTime());
        }
        if (v instanceof LocalDateTime ldt) {
            return Timestamp.valueOf(ldt);
        }
        Long epoch = asEpochMillis(v);
        if (epoch != null) {
            return new Timestamp(epoch);
        }
        if (v instanceof String s && s.indexOf('-') > 0) {
            try {
                return Timestamp.valueOf(s.trim());
            } catch (IllegalArgumentException ignored) {
                // 非 ISO 格式，原样透传由数据库报错
            }
        }
        return v;
    }

    /**
     * 转 DATE：epoch 毫秒截断到日；ISO 日期文本；LocalDate/LocalDateTime/Date。
     */
    static Object toDate(Object v) {
        if (v instanceof java.sql.Date d) {
            return d;
        }
        if (v instanceof LocalDate ld) {
            return java.sql.Date.valueOf(ld);
        }
        if (v instanceof Date d) {
            return new java.sql.Date(d.getTime());
        }
        if (v instanceof LocalDateTime ldt) {
            return java.sql.Date.valueOf(ldt.toLocalDate());
        }
        Long epoch = asEpochMillis(v);
        if (epoch != null) {
            // DATE 列归一化到当天零点（去除时间部分）
            LocalDate ld = new Timestamp(epoch).toLocalDateTime().toLocalDate();
            return java.sql.Date.valueOf(ld);
        }
        if (v instanceof String s && s.indexOf('-') > 0) {
            try {
                return java.sql.Date.valueOf(s.trim().length() > 10
                        ? s.trim().substring(0, 10) : s.trim());
            } catch (IllegalArgumentException ignored) {
                // 原样透传
            }
        }
        return v;
    }

    /**
     * 转 TIME：LocalTime/LocalDateTime/Date 的时间部分；"HH:mm[:ss]" 文本。
     */
    static Object toTime(Object v) {
        if (v instanceof java.sql.Time t) {
            return t;
        }
        if (v instanceof LocalTime lt) {
            return java.sql.Time.valueOf(lt);
        }
        if (v instanceof LocalDateTime ldt) {
            return java.sql.Time.valueOf(ldt.toLocalTime());
        }
        if (v instanceof Date d) {
            return new java.sql.Time(d.getTime());
        }
        if (v instanceof String s) {
            try {
                return java.sql.Time.valueOf(s.trim());
            } catch (IllegalArgumentException ignored) {
                // 原样透传
            }
        }
        return v;
    }

    /**
     * 把 Number 或纯数字文本解释为 epoch 毫秒；
     * 秒级时间戳（10 位左右数值）自动放大为毫秒。
     */
    private static Long asEpochMillis(Object v) {
        long value;
        if (v instanceof Number n) {
            value = n.longValue();
        } else if (v instanceof String s && isNumeric(s)) {
            value = Long.parseLong(s.trim());
        } else {
            return null;
        }
        if (value <= 0) {
            return null;
        }
        // 秒级时间戳（<10^12 ≈ 3366 年前）放大为毫秒
        if (value < 1_000_000_000_000L) {
            value *= 1000L;
        }
        return value;
    }

    private static boolean isNumeric(String s) {
        String t = s.trim();
        if (t.isEmpty()) {
            return false;
        }
        for (int i = 0; i < t.length(); i++) {
            if (!Character.isDigit(t.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static long toLong(Object v) {
        if (v instanceof Number n) return n.longValue();
        return Long.parseLong(v.toString());
    }

    private static int toInteger(Object v) {
        if (v instanceof Number n) return n.intValue();
        return Integer.parseInt(v.toString());
    }

    private static BigDecimal toBigDecimal(Object v) {
        if (v instanceof BigDecimal bd) return bd;
        if (v instanceof Number n) return BigDecimal.valueOf(n.doubleValue());
        return new BigDecimal(v.toString());
    }

    private static double toDouble(Object v) {
        if (v instanceof Number n) return n.doubleValue();
        return Double.parseDouble(v.toString());
    }

    private static boolean toBoolean(Object v) {
        if (v instanceof Boolean b) return b;
        if (v instanceof Number n) return n.intValue() != 0;
        return Boolean.parseBoolean(v.toString());
    }
}
