package pi.bullet.cdc.projection.jdbc;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;

/**
 * 快照指纹计算工具：基于快照内容生成哈希指纹，用于跳过无变化的三路合并。
 *
 * <p>场景：订单有1000个明细行，99%未变化时，通过指纹比对跳过 SELECT + diff，
 * 避免大量无效的网络传输和内存比较。</p>
 *
 * @author bullet
 */
public final class SnapshotFingerprint {

    private SnapshotFingerprint() {
    }

    /**
     * 计算快照列表的 SHA-256 指纹。
     *
     * <p>指纹基于快照数据的排序后字符串表示（稳定性保证）。
     * 只要快照内容一致，指纹就相同，与快照构建顺序无关。</p>
     *
     * @param snapshots 快照节点列表
     * @param uniqueKeys 唯一键列名（用于排序保证稳定性）
     * @return 16进制指纹字符串，计算失败返回空字符串
     */
    public static String calculate(List<SnapshotNode> snapshots, List<String> uniqueKeys) {
        if (snapshots == null || snapshots.isEmpty()) {
            return "EMPTY";
        }

        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");

            // 按唯一键排序快照，保证指纹稳定性
            List<SnapshotNode> sorted = snapshots.stream()
                    .sorted((a, b) -> compareByUniqueKeys(a.getData(), b.getData(), uniqueKeys))
                    .toList();

            // 遍历排序后的快照，累加每行数据的字符串表示到摘要
            for (SnapshotNode snapshot : sorted) {
                Map<String, Object> data = snapshot.getData();
                if (data == null || data.isEmpty()) continue;

                // 跳过内部标记字段（__delete__、__delta__）
                for (Map.Entry<String, Object> entry : data.entrySet()) {
                    String key = entry.getKey();
                    if (key == null || isInternalMarker(key)) continue;

                    Object value = entry.getValue();
                    String valueStr = value == null ? "null" : String.valueOf(value);

                    digest.update(key.getBytes(StandardCharsets.UTF_8));
                    digest.update((byte) ':');
                    digest.update(valueStr.getBytes(StandardCharsets.UTF_8));
                    digest.update((byte) ';');
                }
                digest.update((byte) '\n');
            }

            byte[] hash = digest.digest();
            return bytesToHex(hash);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 不可用时降级（不阻塞业务）
            return "";
        }
    }

    /**
     * 按唯一键比较两个数据行（用于排序）。
     */
    private static int compareByUniqueKeys(Map<String, Object> a, Map<String, Object> b,
                                            List<String> uniqueKeys) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;

        for (String key : uniqueKeys) {
            Object valA = getIgnoreCase(a, key);
            Object valB = getIgnoreCase(b, key);

            String strA = valA == null ? "" : String.valueOf(valA);
            String strB = valB == null ? "" : String.valueOf(valB);

            int cmp = strA.compareTo(strB);
            if (cmp != 0) return cmp;
        }
        return 0;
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
     * 判断是否为内部标记字段。
     */
    private static boolean isInternalMarker(String key) {
        return SnapshotNode.DELETE_MARKER.equals(key)
                || SnapshotNode.DELTA_MARKER.equals(key)
                || SnapshotNode.SUPPORT_PATCH_MARKER.equals(key)
                || SnapshotNode.ROOT_DELETE_MARKER.equals(key)
                || SnapshotNode.SUPPORT_PATCH_LOCATOR.equals(key);
    }

    /**
     * 将字节数组转换为十六进制字符串。
     */
    private static String bytesToHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b & 0xff));
        }
        return sb.toString();
    }
}
