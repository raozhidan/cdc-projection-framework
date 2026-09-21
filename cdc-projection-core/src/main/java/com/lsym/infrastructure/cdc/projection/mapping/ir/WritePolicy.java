package com.lsym.infrastructure.cdc.projection.mapping.ir;

/**
 * 列级写入策略。默认 {@link #WRITE}。
 */
public enum WritePolicy {
    /** 参与全量与增量写入。 */
    WRITE,
    /** 只参与快照计算、不落库（如中间计算列）。 */
    READ_ONLY,
    /** 仅增量路径写入，全量回溯时跳过。 */
    INCREMENTAL_ONLY
}
