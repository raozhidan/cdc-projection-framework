package com.lsym.infrastructure.cdc.projection.enums;

/**
 * 投影任务状态（任务表 task_status 列语义）。
 *
 * <p>状态机：{@code PENDING --claim--> CLAIMED --complete--> DONE}；
 * {@code CLAIMED --retry/backoff--> RETRY_WAIT --backoff--> PENDING}；
 * 重试耗尽进入 {@code FAILED}，人工修复后重新进入 {@code PENDING}；
 * 永久失败标记 {@code DEAD}。</p>
 *
 * @author lsym
 */
public enum TaskStatus {

    /**
     * 待处理，可被 Worker 领取
     */
    PENDING,
    /**
     * 已被 Worker 领取，租约有效
     */
    CLAIMED,
    /**
     * 等待重试退避
     */
    RETRY_WAIT,
    /**
     * 已完成（空闲态，记录保留以维持 Revision 单调）
     */
    DONE,
    /**
     * 重试耗尽，需人工介入
     */
    FAILED,
    /**
     * 人工标记废弃或永久失败
     */
    DEAD
}
