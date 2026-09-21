package com.lsym.infrastructure.cdc.projection.jdbc;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 行表三路合并工具：比较旧数据集与新数据集，计算最小变更集。
 *
 * <p>替代 DELETE-ALL + INSERT-ALL 模式，避免写放大。
 * 100 行中 1 行变更 → 从 DELETE 100 + INSERT 100 降到 UPDATE 1。</p>
 *
 * <p>纯函数，无 DB 依赖，可独立单测。</p>
 *
 * @author lsym
 */
public final class LineTableMerger {

    private LineTableMerger() {
    }

    /**
     * 三路合并结果。
     *
     * @param toInsert 需新增的行（新有旧无）
     * @param toUpdate 需更新的行（新旧都有，值变化）
     * @param toDelete 需删除的行（旧有新无）
     */
    public record MergeResult(
            List<Map<String, Object>> toInsert,
            List<UpdatePair> toUpdate,
            List<Map<String, Object>> toDelete
    ) {
    }

    /**
     * 更新配对：旧行与新行。
     *
     * @param oldRow 旧数据
     * @param newRow 新数据
     */
    public record UpdatePair(Map<String, Object> oldRow, Map<String, Object> newRow) {
    }

    /**
     * 计算行表最小变更集。
     *
     * @param oldLines   读表中已有的行（每行是列名→值的 Map）
     * @param newLines   快照中的新行
     * @param uniqueKeys 唯一键列名列表
     * @return 最小变更集
     */
    public static MergeResult diff(List<Map<String, Object>> oldLines,
                                    List<Map<String, Object>> newLines,
                                    List<String> uniqueKeys) {
        Map<String, Map<String, Object>> oldIndex = indexBy(oldLines, uniqueKeys);
        Map<String, Map<String, Object>> newIndex = indexBy(newLines, uniqueKeys);

        List<Map<String, Object>> toInsert = new ArrayList<>();
        List<UpdatePair> toUpdate = new ArrayList<>();
        List<Map<String, Object>> toDelete = new ArrayList<>();

        // 新有旧无 → INSERT
        for (Map.Entry<String, Map<String, Object>> e : newIndex.entrySet()) {
            if (!oldIndex.containsKey(e.getKey())) {
                toInsert.add(e.getValue());
            }
        }

        // 旧有新无 → DELETE
        for (Map.Entry<String, Map<String, Object>> e : oldIndex.entrySet()) {
            if (!newIndex.containsKey(e.getKey())) {
                toDelete.add(e.getValue());
            }
        }

        // 新旧都有 → 比较值是否变化（以新行列集为基准，类型归一化比较）
        for (Map.Entry<String, Map<String, Object>> e : newIndex.entrySet()) {
            Map<String, Object> oldRow = oldIndex.get(e.getKey());
            if (oldRow != null && !rowsEqual(e.getValue(), oldRow)) {
                toUpdate.add(new UpdatePair(oldRow, e.getValue()));
            }
        }

        return new MergeResult(toInsert, toUpdate, toDelete);
    }

    /**
     * 按唯一键构建索引。
     *
     * @param rows 行列表
     * @param keys 唯一键列名
     * @return key=唯一键值拼接, value=行数据
     */
    public static Map<String, Map<String, Object>> indexBy(List<Map<String, Object>> rows,
                                                            List<String> keys) {
        Map<String, Map<String, Object>> index = new LinkedHashMap<>();
        if (rows == null) return index;
        for (Map<String, Object> row : rows) {
            String key = buildKey(row, keys);
            index.put(key, row);
        }
        return index;
    }

    private static String buildKey(Map<String, Object> row, List<String> keys) {
        return keys.stream()
                .map(k -> {
                    // 大小写不敏感取值
                    Object val = getIgnoreCase(row, k);
                    return val == null ? "" : String.valueOf(val);
                })
                .collect(Collectors.joining(":"));
    }

    /**
     * 大小写不敏感取值。
     */
    private static Object getIgnoreCase(Map<String, Object> map, String key) {
        if (map == null || key == null) return null;
        Object val = map.get(key);
        if (val != null) return val;
        String lower = key.toLowerCase(java.util.Locale.ROOT);
        for (Map.Entry<String, Object> e : map.entrySet()) {
            if (e.getKey() != null && e.getKey().toLowerCase(java.util.Locale.ROOT).equals(lower)) {
                return e.getValue();
            }
        }
        return null;
    }

    /**
     * 比较新行与旧行是否相等（大小写不敏感 key）。
     *
     * <p>以<b>新行拥有的列</b>为基准逐列比较：新行缺失的列不参与比较，
     * 也不视为变更——旧值在 UPDATE 时保持原样。禁止按行 Map 的 size 判等：
     * 旧数据来自目标读表 SELECT、新数据来自源库快照，两侧列集合天然不同。</p>
     *
     * @param newRow 新数据（源快照行）
     * @param oldRow 旧数据（目标读表行）
     * @return true 表示以新行列集为基准无变化
     */
    private static boolean rowsEqual(Map<String, Object> newRow, Map<String, Object> oldRow) {
        if (newRow == null || oldRow == null) {
            return newRow == oldRow;
        }
        for (Map.Entry<String, Object> e : newRow.entrySet()) {
            if (!valueEquals(e.getValue(), getIgnoreCase(oldRow, e.getKey()))) {
                return false;
            }
        }
        return true;
    }

    /**
     * 类型归一化值比较。
     *
     * <p>跨库读取的类型差异不应视为变更：</p>
     * <ul>
     *   <li>Number：统一转 {@link java.math.BigDecimal} 数值比较
     *       （覆盖 Integer/Long/BigInteger/Float/Double/BigDecimal 互比）</li>
     *   <li>{@link java.util.Date}（含 Timestamp）：按 epoch 毫秒比较</li>
     *   <li>其余类型：{@link Objects#equals}（保守策略——误判"有变化"只会多做一次
     *       幂等 UPDATE，不会漏更或丢数据）</li>
     * </ul>
     */
    static boolean valueEquals(Object a, Object b) {
        if (a == null && b == null) {
            return true;
        }
        if (a == null || b == null) {
            return false;
        }
        if (a instanceof Number na && b instanceof Number nb) {
            return toBigDecimal(na).compareTo(toBigDecimal(nb)) == 0;
        }
        if (a instanceof java.util.Date da && b instanceof java.util.Date db) {
            return da.getTime() == db.getTime();
        }
        return a.equals(b);
    }

    /**
     * Number 统一转 BigDecimal，避免 double/float 二进制表示误差影响数值比较。
     */
    private static java.math.BigDecimal toBigDecimal(Number n) {
        if (n instanceof java.math.BigDecimal bd) {
            return bd;
        }
        if (n instanceof java.math.BigInteger bi) {
            return new java.math.BigDecimal(bi);
        }
        if (n instanceof Double d) {
            return java.math.BigDecimal.valueOf(d);
        }
        if (n instanceof Float f) {
            return java.math.BigDecimal.valueOf(f);
        }
        return new java.math.BigDecimal(n.toString());
    }
}
