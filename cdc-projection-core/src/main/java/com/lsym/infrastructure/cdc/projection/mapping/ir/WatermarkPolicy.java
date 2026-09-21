package com.lsym.infrastructure.cdc.projection.mapping.ir;

import java.util.ArrayList;
import java.util.List;

/**
 * 目标表水位策略：配置了哪些水位列，就只用哪些列做强校验（写入幂等与旧写拒绝），
 * 未配置的列完全不参与校验、不锁读、不写入。
 *
 * <p>三个水位列均允许为 {@code null}（或空白），表示该列不参与强校验，
 * 但至少要配置一列。CAS 比较按固定优先序 {@code (writerEpoch, revision,
 * ownerVersion)} 对<b>已配置</b>的列逐维度做字典序比较：候选值全等视为幂等重放，
 * 存在更旧维度直接拒绝，否则应用。事件未携带值（{@code null}）的维度跳过比较。</p>
 *
 * <p>水位强校验是<b>投影级可选项</b>：DSL 默认不启用（{@link ProjectionGraph}
 * 的 {@code watermark} 为 {@code null}），仅显式声明 {@code watermark(...)}
 * 的投影走水位 CAS 路径；未声明的投影目标读表无需建水位列。</p>
 *
 * @param ownerVersionColumn 保存源表版本号的读表列，{@code null} 表示不校验该列
 * @param revisionColumn     保存任务修订号的读表列，{@code null} 表示不校验该列
 * @param writerEpochColumn  保存 Writer 代次的读表列（发版推进时压制旧实例），
 *                           {@code null} 表示不校验该列
 */
public record WatermarkPolicy(
        String ownerVersionColumn,
        String revisionColumn,
        String writerEpochColumn
) {

    public WatermarkPolicy {
        String owner = normalize(ownerVersionColumn);
        String revision = normalize(revisionColumn);
        String epoch = normalize(writerEpochColumn);
        if (owner == null && revision == null && epoch == null) {
            throw new IllegalArgumentException(
                    "watermark 至少需要配置一个水位列（ownerVersion/revision/writerEpoch）");
        }
        ownerVersionColumn = owner;
        revisionColumn = revision;
        writerEpochColumn = epoch;
    }

    /**
     * 按固定优先序（writerEpoch → revision → ownerVersion）返回已配置的水位列名，
     * 仅含非空项。Writer 的锁读、CAS 比较、SET/VALUES 列与参数均按本列表动态组装，
     * 顺序保证 SQL 列与参数一一对应。
     */
    public List<String> configuredColumns() {
        List<String> cols = new ArrayList<>(3);
        if (writerEpochColumn != null) {
            cols.add(writerEpochColumn);
        }
        if (revisionColumn != null) {
            cols.add(revisionColumn);
        }
        if (ownerVersionColumn != null) {
            cols.add(ownerVersionColumn);
        }
        return List.copyOf(cols);
    }

    private static String normalize(String column) {
        if (column == null || column.isBlank()) {
            return null;
        }
        return column.trim();
    }
}
