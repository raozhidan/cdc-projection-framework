package pi.bullet.cdc.projection.model;

import pi.bullet.cdc.projection.enums.SourceType;
import pi.bullet.cdc.projection.enums.TaskStatus;
import java.time.LocalDateTime;
import java.io.Serializable;

/**
 * 投影任务模型，对应任务表 {@code oms_projection_task} 的一行。
 *
 * @author bullet
 */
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

    /**
     * Creates a new {@code ProjectionTask} instance.
     *
     * @param id 主键
     * @param tenantId 租户
     * @param projectionCode 投影编码
     * @param aggregateId 聚合根标识
     * @param requestedVersion 最新请求的 Owner Version
     * @param dirtyScope Dirty Scope 位图
     * @param taskRevision 每投影每聚合独立单调修订号
     * @param taskStatus 任务状态
     * @param attemptCount 已执行次数
     * @param techAttempts 技术失败累计次数（跨实例共享，供死信阈值判定；依赖退避不计入）
     * @param nextRetryAt 下次允许重试时间
     * @param claimOwner 领取者实例标识（运维可见）
     * @param claimUntil 租约到期时间
     * @param leaseToken 每次领取的唯一令牌
     * @param sourceType 任务来源
     * @param lastErrorCode 最后标准错误码（脱敏）
     * @param lastErrorSummary 最后脱敏错误摘要
     * @param version 乐观锁版本
     */
    ProjectionTask(final Long id, final Long tenantId, final String projectionCode, final String aggregateId, final Long requestedVersion, final Integer dirtyScope, final Long taskRevision, final TaskStatus taskStatus, final Integer attemptCount, final Integer techAttempts, final LocalDateTime nextRetryAt, final String claimOwner, final LocalDateTime claimUntil, final String leaseToken, final SourceType sourceType, final String lastErrorCode, final String lastErrorSummary, final Long version) {
        this.id = id;
        this.tenantId = tenantId;
        this.projectionCode = projectionCode;
        this.aggregateId = aggregateId;
        this.requestedVersion = requestedVersion;
        this.dirtyScope = dirtyScope;
        this.taskRevision = taskRevision;
        this.taskStatus = taskStatus;
        this.attemptCount = attemptCount;
        this.techAttempts = techAttempts;
        this.nextRetryAt = nextRetryAt;
        this.claimOwner = claimOwner;
        this.claimUntil = claimUntil;
        this.leaseToken = leaseToken;
        this.sourceType = sourceType;
        this.lastErrorCode = lastErrorCode;
        this.lastErrorSummary = lastErrorSummary;
        this.version = version;
    }

    public static class ProjectionTaskBuilder {
        private Long id;
        private Long tenantId;
        private String projectionCode;
        private String aggregateId;
        private Long requestedVersion;
        private Integer dirtyScope;
        private Long taskRevision;
        private TaskStatus taskStatus;
        private Integer attemptCount;
        private Integer techAttempts;
        private LocalDateTime nextRetryAt;
        private String claimOwner;
        private LocalDateTime claimUntil;
        private String leaseToken;
        private SourceType sourceType;
        private String lastErrorCode;
        private String lastErrorSummary;
        private Long version;

        ProjectionTaskBuilder() {
        }

        /**
         * 主键
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder id(final Long id) {
            this.id = id;
            return this;
        }

        /**
         * 租户
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder tenantId(final Long tenantId) {
            this.tenantId = tenantId;
            return this;
        }

        /**
         * 投影编码
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder projectionCode(final String projectionCode) {
            this.projectionCode = projectionCode;
            return this;
        }

        /**
         * 聚合根标识
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder aggregateId(final String aggregateId) {
            this.aggregateId = aggregateId;
            return this;
        }

        /**
         * 最新请求的 Owner Version
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder requestedVersion(final Long requestedVersion) {
            this.requestedVersion = requestedVersion;
            return this;
        }

        /**
         * Dirty Scope 位图
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder dirtyScope(final Integer dirtyScope) {
            this.dirtyScope = dirtyScope;
            return this;
        }

        /**
         * 每投影每聚合独立单调修订号
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder taskRevision(final Long taskRevision) {
            this.taskRevision = taskRevision;
            return this;
        }

        /**
         * 任务状态
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder taskStatus(final TaskStatus taskStatus) {
            this.taskStatus = taskStatus;
            return this;
        }

        /**
         * 已执行次数
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder attemptCount(final Integer attemptCount) {
            this.attemptCount = attemptCount;
            return this;
        }

        /**
         * 技术失败累计次数（跨实例共享，供死信阈值判定；依赖退避不计入）
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder techAttempts(final Integer techAttempts) {
            this.techAttempts = techAttempts;
            return this;
        }

        /**
         * 下次允许重试时间
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder nextRetryAt(final LocalDateTime nextRetryAt) {
            this.nextRetryAt = nextRetryAt;
            return this;
        }

        /**
         * 领取者实例标识（运维可见）
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder claimOwner(final String claimOwner) {
            this.claimOwner = claimOwner;
            return this;
        }

        /**
         * 租约到期时间
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder claimUntil(final LocalDateTime claimUntil) {
            this.claimUntil = claimUntil;
            return this;
        }

        /**
         * 每次领取的唯一令牌
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder leaseToken(final String leaseToken) {
            this.leaseToken = leaseToken;
            return this;
        }

        /**
         * 任务来源
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder sourceType(final SourceType sourceType) {
            this.sourceType = sourceType;
            return this;
        }

        /**
         * 最后标准错误码（脱敏）
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder lastErrorCode(final String lastErrorCode) {
            this.lastErrorCode = lastErrorCode;
            return this;
        }

        /**
         * 最后脱敏错误摘要
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder lastErrorSummary(final String lastErrorSummary) {
            this.lastErrorSummary = lastErrorSummary;
            return this;
        }

        /**
         * 乐观锁版本
         * @return {@code this}.
         */
        public ProjectionTask.ProjectionTaskBuilder version(final Long version) {
            this.version = version;
            return this;
        }

        public ProjectionTask build() {
            return new ProjectionTask(this.id, this.tenantId, this.projectionCode, this.aggregateId, this.requestedVersion, this.dirtyScope, this.taskRevision, this.taskStatus, this.attemptCount, this.techAttempts, this.nextRetryAt, this.claimOwner, this.claimUntil, this.leaseToken, this.sourceType, this.lastErrorCode, this.lastErrorSummary, this.version);
        }

        @Override
        public String toString() {
            return "ProjectionTask.ProjectionTaskBuilder(id=" + this.id + ", tenantId=" + this.tenantId + ", projectionCode=" + this.projectionCode + ", aggregateId=" + this.aggregateId + ", requestedVersion=" + this.requestedVersion + ", dirtyScope=" + this.dirtyScope + ", taskRevision=" + this.taskRevision + ", taskStatus=" + this.taskStatus + ", attemptCount=" + this.attemptCount + ", techAttempts=" + this.techAttempts + ", nextRetryAt=" + this.nextRetryAt + ", claimOwner=" + this.claimOwner + ", claimUntil=" + this.claimUntil + ", leaseToken=" + this.leaseToken + ", sourceType=" + this.sourceType + ", lastErrorCode=" + this.lastErrorCode + ", lastErrorSummary=" + this.lastErrorSummary + ", version=" + this.version + ")";
        }
    }

    public static ProjectionTask.ProjectionTaskBuilder builder() {
        return new ProjectionTask.ProjectionTaskBuilder();
    }

    /**
     * 主键
     */
    public Long getId() {
        return this.id;
    }

    /**
     * 租户
     */
    public Long getTenantId() {
        return this.tenantId;
    }

    /**
     * 投影编码
     */
    public String getProjectionCode() {
        return this.projectionCode;
    }

    /**
     * 聚合根标识
     */
    public String getAggregateId() {
        return this.aggregateId;
    }

    /**
     * 最新请求的 Owner Version
     */
    public Long getRequestedVersion() {
        return this.requestedVersion;
    }

    /**
     * Dirty Scope 位图
     */
    public Integer getDirtyScope() {
        return this.dirtyScope;
    }

    /**
     * 每投影每聚合独立单调修订号
     */
    public Long getTaskRevision() {
        return this.taskRevision;
    }

    /**
     * 任务状态
     */
    public TaskStatus getTaskStatus() {
        return this.taskStatus;
    }

    /**
     * 已执行次数
     */
    public Integer getAttemptCount() {
        return this.attemptCount;
    }

    /**
     * 技术失败累计次数（跨实例共享，供死信阈值判定；依赖退避不计入）
     */
    public Integer getTechAttempts() {
        return this.techAttempts;
    }

    /**
     * 下次允许重试时间
     */
    public LocalDateTime getNextRetryAt() {
        return this.nextRetryAt;
    }

    /**
     * 领取者实例标识（运维可见）
     */
    public String getClaimOwner() {
        return this.claimOwner;
    }

    /**
     * 租约到期时间
     */
    public LocalDateTime getClaimUntil() {
        return this.claimUntil;
    }

    /**
     * 每次领取的唯一令牌
     */
    public String getLeaseToken() {
        return this.leaseToken;
    }

    /**
     * 任务来源
     */
    public SourceType getSourceType() {
        return this.sourceType;
    }

    /**
     * 最后标准错误码（脱敏）
     */
    public String getLastErrorCode() {
        return this.lastErrorCode;
    }

    /**
     * 最后脱敏错误摘要
     */
    public String getLastErrorSummary() {
        return this.lastErrorSummary;
    }

    /**
     * 乐观锁版本
     */
    public Long getVersion() {
        return this.version;
    }

    @Override
    public String toString() {
        return "ProjectionTask(id=" + this.getId() + ", tenantId=" + this.getTenantId() + ", projectionCode=" + this.getProjectionCode() + ", aggregateId=" + this.getAggregateId() + ", requestedVersion=" + this.getRequestedVersion() + ", dirtyScope=" + this.getDirtyScope() + ", taskRevision=" + this.getTaskRevision() + ", taskStatus=" + this.getTaskStatus() + ", attemptCount=" + this.getAttemptCount() + ", techAttempts=" + this.getTechAttempts() + ", nextRetryAt=" + this.getNextRetryAt() + ", claimOwner=" + this.getClaimOwner() + ", claimUntil=" + this.getClaimUntil() + ", leaseToken=" + this.getLeaseToken() + ", sourceType=" + this.getSourceType() + ", lastErrorCode=" + this.getLastErrorCode() + ", lastErrorSummary=" + this.getLastErrorSummary() + ", version=" + this.getVersion() + ")";
    }
}
