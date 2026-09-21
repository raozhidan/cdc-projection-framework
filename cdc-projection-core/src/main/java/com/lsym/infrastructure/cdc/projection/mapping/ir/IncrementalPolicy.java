package com.lsym.infrastructure.cdc.projection.mapping.ir;

/**
 * CDC 增量事件到达目标节点后的处理策略。
 */
public enum IncrementalPolicy {
    /** 单行 upsert：按唯一键定位，存在则更新、不存在则插入；行级删除按角色语义处理。 */
    UPSERT_ROW
}
