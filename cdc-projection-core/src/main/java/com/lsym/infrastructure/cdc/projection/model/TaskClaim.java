package com.lsym.infrastructure.cdc.projection.model;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.util.Optional;

/**
 * 任务租约 CAS 领取结果。
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class TaskClaim {

    /**
     * 领取到的任务（领取失败时为空）
     */
    private final ProjectionTask task;

    /**
     * 本次领取的唯一令牌，防止同 owner 新旧领取混淆
     */
    private final String leaseToken;

    /**
     * 领取时记录的任务 Revision，完成时校验
     */
    private final Long claimedRevision;

    /**
     * 获取领取到的任务。
     *
     * @return 任务，领取失败时为空
     */
    public Optional<ProjectionTask> task() {
        return Optional.ofNullable(task);
    }
}
