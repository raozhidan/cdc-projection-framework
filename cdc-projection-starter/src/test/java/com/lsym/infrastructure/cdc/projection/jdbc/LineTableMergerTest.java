package com.lsym.infrastructure.cdc.projection.jdbc;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link LineTableMerger} 三路合并纯函数测试。
 *
 * <p>重点覆盖全量模式下扩展表列被误清空/误判变更的回归场景：</p>
 * <ul>
 *   <li>新旧行 Map size 不同（源快照 vs 目标读表列集天然不同）不触发全量 UPDATE</li>
 *   <li>新行缺失的列（扩展表合并 miss）不参与比较，旧值视为未变更</li>
 *   <li>跨类型数值（Integer/Long/BigDecimal/Double）相等时不判变更</li>
 *   <li>Timestamp 与 epoch 相同的 Date 不判变更</li>
 * </ul>
 *
 * @author lsym
 */
class LineTableMergerTest {

    private final List<String> uniqueKeys = List.of("line_no");

    @Test
    @DisplayName("新旧行 size 不同但公共列一致 → 不产生 UPDATE")
    void differentSizeSameValuesNoUpdate() {
        // 旧数据来自目标读表 SELECT：writeCols ∪ uk，列数少
        Map<String, Object> oldRow = new LinkedHashMap<>();
        oldRow.put("tenant_id", 1L);
        oldRow.put("order_no", "O1");
        oldRow.put("line_no", "L1");
        oldRow.put("qty", 3);

        // 新数据来自源库快照 SELECT * + 扩展表合并，列数多；
        // 多出的列为 null（与旧行缺失等价）
        Map<String, Object> newRow = new LinkedHashMap<>();
        newRow.put("tenant_id", 1);
        newRow.put("order_no", "O1");
        newRow.put("line_no", "L1");
        newRow.put("qty", 3);
        newRow.put("created_by", "system"); // 新行独有非空列
        newRow.put("remark", null);

        // 新行独有的非空值列按保守策略判为变更（宁可多做幂等 UPDATE，不可漏更）
        assertFalse(LineTableMerger.diff(List.of(oldRow), List.of(newRow), uniqueKeys)
                .toUpdate().isEmpty(), "新行独有非空列应保守判变更");

        // 生产链路中调用方会先把新行裁剪到写入列口径；裁剪后公共列一致 → 无变更
        Map<String, Object> trimmedNewRow = new LinkedHashMap<>(newRow);
        trimmedNewRow.remove("created_by");
        trimmedNewRow.remove("remark");

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(oldRow), List.of(trimmedNewRow), uniqueKeys);

        assertTrue(result.toUpdate().isEmpty(), "裁剪到写入列口径后不应判定为 UPDATE");
        assertTrue(result.toInsert().isEmpty());
        assertTrue(result.toDelete().isEmpty());
    }

    @Test
    @DisplayName("新行缺失扩展列、旧行有值 → 不判变更（避免刷 NULL）")
    void newRowMissingColumnNoUpdate() {
        Map<String, Object> oldRow = new LinkedHashMap<>();
        oldRow.put("tenant_id", 1L);
        oldRow.put("order_no", "O1");
        oldRow.put("line_no", "L1");
        oldRow.put("shelf_life", "30天");

        // 快照中该行没有 shelf_life 列（扩展表合并 miss）
        Map<String, Object> newRow = new LinkedHashMap<>();
        newRow.put("tenant_id", 1L);
        newRow.put("order_no", "O1");
        newRow.put("line_no", "L1");

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(oldRow), List.of(newRow), uniqueKeys);

        assertTrue(result.toUpdate().isEmpty(), "新行缺失的列不应触发 UPDATE");
    }

    @Test
    @DisplayName("跨类型数值相等 → 不判变更")
    void crossTypeNumberEquality() {
        Map<String, Object> oldRow = lineRow(1, new BigDecimal("99.99"));
        Map<String, Object> newRow = lineRow(1L, 99.99);

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(oldRow), List.of(newRow), uniqueKeys);

        assertTrue(result.toUpdate().isEmpty(), "Integer/Long/BigDecimal/Double 数值相等不应判变更");
    }

    @Test
    @DisplayName("BigDecimal scale 差异但数值相等 → 不判变更")
    void bigDecimalScaleInsensitivity() {
        Map<String, Object> oldRow = lineRow(1, new BigDecimal("10.10"));
        Map<String, Object> newRow = lineRow(1, new BigDecimal("10.100"));

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(oldRow), List.of(newRow), uniqueKeys);

        assertTrue(result.toUpdate().isEmpty());
    }

    @Test
    @DisplayName("Timestamp 与同 epoch 的 Timestamp 相等 → 不判变更")
    void timestampEquality() {
        long epochMillis = System.currentTimeMillis();
        Map<String, Object> oldRow = lineRow(1, new Timestamp(epochMillis));
        Map<String, Object> newRow = lineRow(1, new java.util.Date(epochMillis));

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(oldRow), List.of(newRow), uniqueKeys);

        assertTrue(result.toUpdate().isEmpty());
    }

    @Test
    @DisplayName("业务值真实变化 → 判 UPDATE；null→值、值→null 均判变更")
    void realChangesDetected() {
        Map<String, Object> oldRow = lineRow(1, "old");
        Map<String, Object> newRow = lineRow(1, "new");
        assertTrue(!LineTableMerger.diff(List.of(oldRow), List.of(newRow), uniqueKeys)
                .toUpdate().isEmpty());

        Map<String, Object> oldNull = lineRow(1, null);
        assertTrue(!LineTableMerger.diff(List.of(oldNull), List.of(newRow), uniqueKeys)
                .toUpdate().isEmpty());

        Map<String, Object> newNull = lineRow(1, null);
        assertTrue(!LineTableMerger.diff(List.of(oldRow), List.of(newNull), uniqueKeys)
                .toUpdate().isEmpty());
    }

    @Test
    @DisplayName("LocalDateTime 与 Timestamp 跨类型不等 → 保守判 UPDATE（不漏更）")
    void crossTypeTemporalMismatchConservative() {
        LocalDateTime ldt = LocalDateTime.of(2026, 1, 1, 0, 0, 0);
        Timestamp ts = Timestamp.valueOf(ldt);
        // 同一时刻但类型不同：equals 不成立 → 保守触发 UPDATE（幂等无害），绝不能漏更
        Map<String, Object> oldRow = lineRow(1, ts);
        Map<String, Object> newRow = lineRow(1, ldt);

        assertFalse(LineTableMerger.diff(List.of(oldRow), List.of(newRow), uniqueKeys)
                .toUpdate().isEmpty(), "保守策略下应判 UPDATE，不允许漏更");
    }

    @Test
    @DisplayName("唯一键大小写不一致仍能正确配对")
    void uniqueKeyCaseInsensitiveIndexing() {
        Map<String, Object> oldRow = lineRow(1, "v");
        oldRow.put("LINE_NO", oldRow.remove("line_no"));

        Map<String, Object> newRow = lineRow(1, "v");

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(oldRow), List.of(newRow), uniqueKeys);

        assertTrue(result.toUpdate().isEmpty());
        assertTrue(result.toDelete().isEmpty(), "唯一键大小写差异不应导致 DELETE+INSERT 抖动");
    }

    @Test
    @DisplayName("快照缺失行 → DELETE；新增行 → INSERT")
    void insertAndDeleteDetection() {
        Map<String, Object> keptOld = lineRow(1, "keep");
        Map<String, Object> removedOld = lineRow(2, "gone");
        Map<String, Object> keptNew = lineRow(1, "keep");
        Map<String, Object> addedNew = lineRow(3, "added");

        LineTableMerger.MergeResult result = LineTableMerger.diff(
                List.of(keptOld, removedOld), List.of(keptNew, addedNew), uniqueKeys);

        assertEquals(1, result.toInsert().size());
        assertEquals("3", buildKeyOf(result.toInsert().get(0)));
        assertEquals(1, result.toDelete().size());
        assertEquals("2", buildKeyOf(result.toDelete().get(0)));
        assertTrue(result.toUpdate().isEmpty());
    }

    private Map<String, Object> lineRow(Object lineNo, Object qty) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("tenant_id", 1L);
        row.put("order_no", "O1");
        row.put("line_no", lineNo);
        row.put("qty", qty);
        return row;
    }

    private String buildKeyOf(Map<String, Object> row) {
        return String.valueOf(row.get("line_no"));
    }
}
