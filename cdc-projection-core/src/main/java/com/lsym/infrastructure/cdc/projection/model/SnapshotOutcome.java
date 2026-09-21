package com.lsym.infrastructure.cdc.projection.model;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * SnapshotLoader 回读结果状态。
 *
 * @author lsym
 */
@Getter
@RequiredArgsConstructor
public enum SnapshotOutcome {

    /**
     * 快照就绪，可进入 QueryWriter
     */
    READY,
    /**
     * 上游聚合未就绪（DependencyUnresolved），Worker 退回 RETRY_WAIT 退避重试
     */
    DEPENDENCY_UNRESOLVED,
    /**
     * 聚合不存在或已删除，无需写入（按空快照处理）
     */
    NOT_FOUND
}
