package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * {@link ValueCoercion} 时间类型强转测试。
 *
 * <p>回归场景：源侧 order_time 传毫秒时间戳，目标列 DATETIME，
 * 未转换直接绑定触发 Data truncation。</p>
 *
 * @author lsym
 */
class ValueCoercionTest {

    private static final long EPOCH_MILLIS = 1787477937773L;

    private ColumnDefinition column(int type) {
        return new ColumnDefinition("t", "order_time", "DATETIME", type,
                26, 0, 1, null, "NO", "NO", 1);
    }

    @Test
    @DisplayName("epoch 毫秒 Long → DATETIME Timestamp")
    void epochLongToTimestamp() {
        Object v = ValueCoercion.to(column(Types.TIMESTAMP), EPOCH_MILLIS);
        assertEquals(new Timestamp(EPOCH_MILLIS), v);
    }

    @Test
    @DisplayName("epoch 毫秒数字串 → DATETIME Timestamp")
    void epochStringToTimestamp() {
        Object v = ValueCoercion.to(column(Types.TIMESTAMP), String.valueOf(EPOCH_MILLIS));
        assertEquals(new Timestamp(EPOCH_MILLIS), v);
    }

    @Test
    @DisplayName("秒级时间戳自动放大为毫秒")
    void epochSecondsUpscaled() {
        Object v = ValueCoercion.to(column(Types.TIMESTAMP), EPOCH_MILLIS / 1000);
        assertEquals(new Timestamp(EPOCH_MILLIS - EPOCH_MILLIS % 1000), v);
    }

    @Test
    @DisplayName("LocalDateTime / java.util.Date → Timestamp")
    void temporalObjectsToTimestamp() {
        LocalDateTime ldt = LocalDateTime.of(2026, 8, 23, 12, 0, 0);
        assertEquals(Timestamp.valueOf(ldt),
                ValueCoercion.to(column(Types.TIMESTAMP), ldt));
        java.util.Date date = new java.util.Date();
        assertEquals(new Timestamp(date.getTime()),
                ValueCoercion.to(column(Types.TIMESTAMP), date));
    }

    @Test
    @DisplayName("ISO 文本 → Timestamp；无法识别的文本原样透传")
    void stringTimestampHandling() {
        assertEquals(Timestamp.valueOf("2026-08-23 12:00:00"),
                ValueCoercion.to(column(Types.TIMESTAMP), "2026-08-23 12:00:00"));
        // 无法识别的格式保守透传，由数据库暴露真实数据问题
        assertSame("not-a-date", ValueCoercion.to(column(Types.TIMESTAMP), "not-a-date"));
    }

    @Test
    @DisplayName("DATE 列：epoch 毫秒截断到日；非时间列不受影响")
    void dateColumnAndNonTemporalPassthrough() {
        Object d = ValueCoercion.to(column(Types.DATE), EPOCH_MILLIS);
        java.sql.Timestamp expected = new java.sql.Timestamp(EPOCH_MILLIS);
        assertEquals(java.sql.Date.valueOf(expected.toLocalDateTime().toLocalDate()), d);

        // BIGINT 列的数字值不做时间解释
        ColumnDefinition bigint = new ColumnDefinition("t", "cnt", "BIGINT", Types.BIGINT,
                19, 0, 1, null, "NO", "NO", 2);
        assertEquals(EPOCH_MILLIS, ValueCoercion.to(bigint, EPOCH_MILLIS));
    }

    @Test
    @DisplayName("null 原样返回")
    void nullPassthrough() {
        assertEquals(null, ValueCoercion.to(column(Types.TIMESTAMP), null));
    }
}
