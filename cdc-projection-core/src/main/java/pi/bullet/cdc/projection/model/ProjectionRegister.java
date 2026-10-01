package pi.bullet.cdc.projection.model;

import pi.bullet.cdc.projection.enums.SourceType;
import java.io.Serializable;

/**
 * 投影任务合并登记入参。
 *
 * <p>Registrar 按 {@code (tenantId, projectionCode, aggregateId)} 唯一键合并：
 * requestedVersion 取大、dirtyScope 按位或、taskRevision 原子递增。</p>
 *
 * @author bullet
 */
public class ProjectionRegister implements Serializable {
    private static final long serialVersionUID = 1L;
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
     * 最新请求的 Owner Version（合并时取大）
     */
    private final Long requestedVersion;
    /**
     * Dirty Scope 位图（合并时按位或）
     */
    private final Integer dirtyScope;
    /**
     * 任务来源（CDC/REPAIR/RECONCILE/MIGRATION）
     */
    private final SourceType sourceType;

    /**
     * Creates a new {@code ProjectionRegister} instance.
     *
     * @param tenantId 租户
     * @param projectionCode 投影编码
     * @param aggregateId 聚合根标识
     * @param requestedVersion 最新请求的 Owner Version（合并时取大）
     * @param dirtyScope Dirty Scope 位图（合并时按位或）
     * @param sourceType 任务来源（CDC/REPAIR/RECONCILE/MIGRATION）
     */
    ProjectionRegister(final Long tenantId, final String projectionCode, final String aggregateId, final Long requestedVersion, final Integer dirtyScope, final SourceType sourceType) {
        this.tenantId = tenantId;
        this.projectionCode = projectionCode;
        this.aggregateId = aggregateId;
        this.requestedVersion = requestedVersion;
        this.dirtyScope = dirtyScope;
        this.sourceType = sourceType;
    }

    public static class ProjectionRegisterBuilder {
        private Long tenantId;
        private String projectionCode;
        private String aggregateId;
        private Long requestedVersion;
        private Integer dirtyScope;
        private SourceType sourceType;

        ProjectionRegisterBuilder() {
        }

        /**
         * 租户
         * @return {@code this}.
         */
        public ProjectionRegister.ProjectionRegisterBuilder tenantId(final Long tenantId) {
            this.tenantId = tenantId;
            return this;
        }

        /**
         * 投影编码
         * @return {@code this}.
         */
        public ProjectionRegister.ProjectionRegisterBuilder projectionCode(final String projectionCode) {
            this.projectionCode = projectionCode;
            return this;
        }

        /**
         * 聚合根标识
         * @return {@code this}.
         */
        public ProjectionRegister.ProjectionRegisterBuilder aggregateId(final String aggregateId) {
            this.aggregateId = aggregateId;
            return this;
        }

        /**
         * 最新请求的 Owner Version（合并时取大）
         * @return {@code this}.
         */
        public ProjectionRegister.ProjectionRegisterBuilder requestedVersion(final Long requestedVersion) {
            this.requestedVersion = requestedVersion;
            return this;
        }

        /**
         * Dirty Scope 位图（合并时按位或）
         * @return {@code this}.
         */
        public ProjectionRegister.ProjectionRegisterBuilder dirtyScope(final Integer dirtyScope) {
            this.dirtyScope = dirtyScope;
            return this;
        }

        /**
         * 任务来源（CDC/REPAIR/RECONCILE/MIGRATION）
         * @return {@code this}.
         */
        public ProjectionRegister.ProjectionRegisterBuilder sourceType(final SourceType sourceType) {
            this.sourceType = sourceType;
            return this;
        }

        public ProjectionRegister build() {
            return new ProjectionRegister(this.tenantId, this.projectionCode, this.aggregateId, this.requestedVersion, this.dirtyScope, this.sourceType);
        }

        @Override
        public String toString() {
            return "ProjectionRegister.ProjectionRegisterBuilder(tenantId=" + this.tenantId + ", projectionCode=" + this.projectionCode + ", aggregateId=" + this.aggregateId + ", requestedVersion=" + this.requestedVersion + ", dirtyScope=" + this.dirtyScope + ", sourceType=" + this.sourceType + ")";
        }
    }

    public static ProjectionRegister.ProjectionRegisterBuilder builder() {
        return new ProjectionRegister.ProjectionRegisterBuilder();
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
     * 最新请求的 Owner Version（合并时取大）
     */
    public Long getRequestedVersion() {
        return this.requestedVersion;
    }

    /**
     * Dirty Scope 位图（合并时按位或）
     */
    public Integer getDirtyScope() {
        return this.dirtyScope;
    }

    /**
     * 任务来源（CDC/REPAIR/RECONCILE/MIGRATION）
     */
    public SourceType getSourceType() {
        return this.sourceType;
    }

    @Override
    public String toString() {
        return "ProjectionRegister(tenantId=" + this.getTenantId() + ", projectionCode=" + this.getProjectionCode() + ", aggregateId=" + this.getAggregateId() + ", requestedVersion=" + this.getRequestedVersion() + ", dirtyScope=" + this.getDirtyScope() + ", sourceType=" + this.getSourceType() + ")";
    }
}
