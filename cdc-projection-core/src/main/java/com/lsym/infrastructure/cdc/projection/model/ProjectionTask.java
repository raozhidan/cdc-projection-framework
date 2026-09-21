package com.lsym.infrastructure.cdc.projection.model;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.time.LocalDateTime;
import java.io.Serializable;

/**
 * 投影任务模型，对应任务表 {@code oms_projection_task} 的一行。
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class ProjectionTask implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 主键
     */
    private final Long id;

    /**
     * 租户
     */
    private final Long tenantId;

    /**
     * 投影编码
     */
    private final String projectionCode;

    /**
     * 聚合根标识
     */
    private final String aggregateId;

    /**
     * 最新请求的 Owner Version
     */
    private final Long requestedVersion;

    /**
     * Dirty Scope 位图
     */
    private final Integer dirtyScope;

    /**
     * 每投影每聚合独立单调修订号
     */
    private final Long taskRevision;

    /**
     * 任务状态
     */
    private final TaskStatus taskStatus;

    /**
     * 已执行次数
     */
    private final Integer attemptCount;

    /**
     * 技术失败累计次数（跨实例共享，供死信阈值判定；依赖退避不计入）
     */
    private final Integer techAttempts;

    /**
     * 下次允许重试时间
     */
    private final LocalDateTime nextRetryAt;

    /**
     * 领取者实例标识（运维可见）
     */
    private final String claimOwner;

    /**
     * 租约到期时间
     */
    private final LocalDateTime claimUntil;

    /**
     * 每次领取的唯一令牌
     */
    private final String leaseToken;

    /**
     * 任务来源
     */
    private final SourceType sourceType;

    /**
     * 最后标准错误码（脱敏）
     */
    private final String lastErrorCode;

    /**
     * 最后脱敏错误摘要
     */
    private final String lastErrorSummary;

    /**
     * 乐观锁版本
     */
    private final Long version;
}
