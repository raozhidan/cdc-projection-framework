package com.lsym.infrastructure.cdc.projection.model;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * QueryWriter 写读表的判定结果枚举。
 *
 * @author lsym
 */
@Getter
@RequiredArgsConstructor
public enum ProjectionWriteOutcome {

    /**
     * 应用成功或已存在更新结果，可完成任务
     */
    APPLIED,
    /**
     * 水位等于已应用值，幂等成功或无操作
     */
    IDEMPOTENT,
    /**
     * 旧水位或旧 Epoch，不得覆盖，结束旧执行
     */
    STALE_REJECTED,
    /**
     * 技术失败，保留任务并进入重试
     */
    TECHNICAL_FAILURE
}
