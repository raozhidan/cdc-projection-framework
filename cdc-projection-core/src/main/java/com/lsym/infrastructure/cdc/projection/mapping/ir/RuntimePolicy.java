package com.lsym.infrastructure.cdc.projection.mapping.ir;

/**
 * 运行时能力开关。
 *
 * <p>先只保留最小开关位，后续若需要可扩展为更丰富的执行策略对象。</p>
 *
 * @param enableIncremental 是否启用 binlog 快照优先的增量路径；关闭后每次任务都全量回溯
 * @param enableRebuild     是否允许按聚合触发整树重建
 */
public record RuntimePolicy(boolean enableIncremental, boolean enableRebuild) {
}
