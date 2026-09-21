package com.lsym.infrastructure.cdc.projection.model;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.util.Optional;

/**
 * SnapshotLoader 一致快照回读结果。
 *
 * @param <P> 投影快照类型
 * @author lsym
 */
@Getter
@Builder
@ToString
public class SnapshotResult<P> {

    /**
     * 回读结果状态
     */
    private final SnapshotOutcome outcome;

    /**
     * 一致快照对象（READY 时非空）
     */
    private final P snapshot;

    /**
     * 读取到的 Owner Version（READY 时非空）
     */
    private final Long ownerVersion;

    /**
     * 获取一致快照。
     *
     * @return 快照对象，非 READY 时为空
     */
    public Optional<P> snapshot() {
        return Optional.ofNullable(snapshot);
    }
}
