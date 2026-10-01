package pi.bullet.cdc.projection.model;

import java.util.Optional;

/**
 * 任务租约 CAS 领取结果。
 *
 * @author bullet
 */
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

    /**
     * Creates a new {@code TaskClaim} instance.
     *
     * @param task 领取到的任务（领取失败时为空）
     * @param leaseToken 本次领取的唯一令牌，防止同 owner 新旧领取混淆
     * @param claimedRevision 领取时记录的任务 Revision，完成时校验
     */
    TaskClaim(final ProjectionTask task, final String leaseToken, final Long claimedRevision) {
        this.task = task;
        this.leaseToken = leaseToken;
        this.claimedRevision = claimedRevision;
    }

    public static class TaskClaimBuilder {
        private ProjectionTask task;
        private String leaseToken;
        private Long claimedRevision;

        TaskClaimBuilder() {
        }

        /**
         * 领取到的任务（领取失败时为空）
         * @return {@code this}.
         */
        public TaskClaim.TaskClaimBuilder task(final ProjectionTask task) {
            this.task = task;
            return this;
        }

        /**
         * 本次领取的唯一令牌，防止同 owner 新旧领取混淆
         * @return {@code this}.
         */
        public TaskClaim.TaskClaimBuilder leaseToken(final String leaseToken) {
            this.leaseToken = leaseToken;
            return this;
        }

        /**
         * 领取时记录的任务 Revision，完成时校验
         * @return {@code this}.
         */
        public TaskClaim.TaskClaimBuilder claimedRevision(final Long claimedRevision) {
            this.claimedRevision = claimedRevision;
            return this;
        }

        public TaskClaim build() {
            return new TaskClaim(this.task, this.leaseToken, this.claimedRevision);
        }

        @Override
        public String toString() {
            return "TaskClaim.TaskClaimBuilder(task=" + this.task + ", leaseToken=" + this.leaseToken + ", claimedRevision=" + this.claimedRevision + ")";
        }
    }

    public static TaskClaim.TaskClaimBuilder builder() {
        return new TaskClaim.TaskClaimBuilder();
    }

    /**
     * 领取到的任务（领取失败时为空）
     */
    public ProjectionTask getTask() {
        return this.task;
    }

    /**
     * 本次领取的唯一令牌，防止同 owner 新旧领取混淆
     */
    public String getLeaseToken() {
        return this.leaseToken;
    }

    /**
     * 领取时记录的任务 Revision，完成时校验
     */
    public Long getClaimedRevision() {
        return this.claimedRevision;
    }

    @Override
    public String toString() {
        return "TaskClaim(task=" + this.getTask() + ", leaseToken=" + this.getLeaseToken() + ", claimedRevision=" + this.getClaimedRevision() + ")";
    }
}
