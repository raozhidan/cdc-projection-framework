package pi.bullet.cdc.projection.runtime;

/**
 * 投影 Worker 运行参数。
 *
 * <p>本类只承载运行时数值参数，不依赖 Spring 与任何具体存储实现。
 * 组件默认值面向单聚合秒级投影延迟场景，接入方可按投影特征覆盖。</p>
 *
 * @author bullet
 */
public class ProjectionWorkerOptions {
    /**
     * 任务租约时长（秒）。应大于单任务处理 P99 耗时，Worker 处理期间按其一半周期自动续租
     */
    private final int leaseSeconds;
    /**
     * 空闲轮询等待时长（毫秒）。无可领取任务时的最长等待，被唤醒信号提前打断
     */
    private final long pollIntervalMillis;
    /**
     * 单任务技术失败最大重试次数。超过后标记 FAILED，等待人工或 Reconcile 介入
     */
    private final int retryMaxAttempts;
    /**
     * 技术失败重试退避时长（秒）
     */
    private final int retryBackoffSeconds;
    /**
     * 依赖未就绪退避时长（秒）。该退避不计入重试预算
     */
    private final int dependencyBackoffSeconds;
    /**
     * 保底扫描周期（毫秒）。用于弥补本地唤醒信号丢失
     */
    private final long scanIntervalMillis;
    /**
     * 单次保底扫描最大条数
     */
    private final int scanLimit;
    /**
     * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）超过该值后标记 DEAD
     */
    private final int deadLetterThreshold;

    /**
     * 获取组件默认运行参数。
     *
     * @return 默认参数
     */
    public static ProjectionWorkerOptions defaults() {
        return ProjectionWorkerOptions.builder().build();
    }

    private static int $default$leaseSeconds() {
        return 60;
    }

    private static long $default$pollIntervalMillis() {
        return 200L;
    }

    private static int $default$retryMaxAttempts() {
        return 3;
    }

    private static int $default$retryBackoffSeconds() {
        return 5;
    }

    private static int $default$dependencyBackoffSeconds() {
        return 30;
    }

    private static long $default$scanIntervalMillis() {
        return 1000L;
    }

    private static int $default$scanLimit() {
        return 100;
    }

    private static int $default$deadLetterThreshold() {
        return 10;
    }

    /**
     * Creates a new {@code ProjectionWorkerOptions} instance.
     *
     * @param leaseSeconds 任务租约时长（秒）。应大于单任务处理 P99 耗时，Worker 处理期间按其一半周期自动续租
     * @param pollIntervalMillis 空闲轮询等待时长（毫秒）。无可领取任务时的最长等待，被唤醒信号提前打断
     * @param retryMaxAttempts 单任务技术失败最大重试次数。超过后标记 FAILED，等待人工或 Reconcile 介入
     * @param retryBackoffSeconds 技术失败重试退避时长（秒）
     * @param dependencyBackoffSeconds 依赖未就绪退避时长（秒）。该退避不计入重试预算
     * @param scanIntervalMillis 保底扫描周期（毫秒）。用于弥补本地唤醒信号丢失
     * @param scanLimit 单次保底扫描最大条数
     * @param deadLetterThreshold 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）超过该值后标记 DEAD
     */
    ProjectionWorkerOptions(final int leaseSeconds, final long pollIntervalMillis, final int retryMaxAttempts, final int retryBackoffSeconds, final int dependencyBackoffSeconds, final long scanIntervalMillis, final int scanLimit, final int deadLetterThreshold) {
        this.leaseSeconds = leaseSeconds;
        this.pollIntervalMillis = pollIntervalMillis;
        this.retryMaxAttempts = retryMaxAttempts;
        this.retryBackoffSeconds = retryBackoffSeconds;
        this.dependencyBackoffSeconds = dependencyBackoffSeconds;
        this.scanIntervalMillis = scanIntervalMillis;
        this.scanLimit = scanLimit;
        this.deadLetterThreshold = deadLetterThreshold;
    }

    public static class ProjectionWorkerOptionsBuilder {
        private boolean leaseSeconds$set;
        private int leaseSeconds$value;
        private boolean pollIntervalMillis$set;
        private long pollIntervalMillis$value;
        private boolean retryMaxAttempts$set;
        private int retryMaxAttempts$value;
        private boolean retryBackoffSeconds$set;
        private int retryBackoffSeconds$value;
        private boolean dependencyBackoffSeconds$set;
        private int dependencyBackoffSeconds$value;
        private boolean scanIntervalMillis$set;
        private long scanIntervalMillis$value;
        private boolean scanLimit$set;
        private int scanLimit$value;
        private boolean deadLetterThreshold$set;
        private int deadLetterThreshold$value;

        ProjectionWorkerOptionsBuilder() {
        }

        /**
         * 任务租约时长（秒）。应大于单任务处理 P99 耗时，Worker 处理期间按其一半周期自动续租
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder leaseSeconds(final int leaseSeconds) {
            this.leaseSeconds$value = leaseSeconds;
            leaseSeconds$set = true;
            return this;
        }

        /**
         * 空闲轮询等待时长（毫秒）。无可领取任务时的最长等待，被唤醒信号提前打断
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder pollIntervalMillis(final long pollIntervalMillis) {
            this.pollIntervalMillis$value = pollIntervalMillis;
            pollIntervalMillis$set = true;
            return this;
        }

        /**
         * 单任务技术失败最大重试次数。超过后标记 FAILED，等待人工或 Reconcile 介入
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder retryMaxAttempts(final int retryMaxAttempts) {
            this.retryMaxAttempts$value = retryMaxAttempts;
            retryMaxAttempts$set = true;
            return this;
        }

        /**
         * 技术失败重试退避时长（秒）
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder retryBackoffSeconds(final int retryBackoffSeconds) {
            this.retryBackoffSeconds$value = retryBackoffSeconds;
            retryBackoffSeconds$set = true;
            return this;
        }

        /**
         * 依赖未就绪退避时长（秒）。该退避不计入重试预算
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder dependencyBackoffSeconds(final int dependencyBackoffSeconds) {
            this.dependencyBackoffSeconds$value = dependencyBackoffSeconds;
            dependencyBackoffSeconds$set = true;
            return this;
        }

        /**
         * 保底扫描周期（毫秒）。用于弥补本地唤醒信号丢失
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder scanIntervalMillis(final long scanIntervalMillis) {
            this.scanIntervalMillis$value = scanIntervalMillis;
            scanIntervalMillis$set = true;
            return this;
        }

        /**
         * 单次保底扫描最大条数
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder scanLimit(final int scanLimit) {
            this.scanLimit$value = scanLimit;
            scanLimit$set = true;
            return this;
        }

        /**
         * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）超过该值后标记 DEAD
         * @return {@code this}.
         */
        public ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder deadLetterThreshold(final int deadLetterThreshold) {
            this.deadLetterThreshold$value = deadLetterThreshold;
            deadLetterThreshold$set = true;
            return this;
        }

        public ProjectionWorkerOptions build() {
            int leaseSeconds$value = this.leaseSeconds$value;
            if (!this.leaseSeconds$set) leaseSeconds$value = ProjectionWorkerOptions.$default$leaseSeconds();
            long pollIntervalMillis$value = this.pollIntervalMillis$value;
            if (!this.pollIntervalMillis$set) pollIntervalMillis$value = ProjectionWorkerOptions.$default$pollIntervalMillis();
            int retryMaxAttempts$value = this.retryMaxAttempts$value;
            if (!this.retryMaxAttempts$set) retryMaxAttempts$value = ProjectionWorkerOptions.$default$retryMaxAttempts();
            int retryBackoffSeconds$value = this.retryBackoffSeconds$value;
            if (!this.retryBackoffSeconds$set) retryBackoffSeconds$value = ProjectionWorkerOptions.$default$retryBackoffSeconds();
            int dependencyBackoffSeconds$value = this.dependencyBackoffSeconds$value;
            if (!this.dependencyBackoffSeconds$set) dependencyBackoffSeconds$value = ProjectionWorkerOptions.$default$dependencyBackoffSeconds();
            long scanIntervalMillis$value = this.scanIntervalMillis$value;
            if (!this.scanIntervalMillis$set) scanIntervalMillis$value = ProjectionWorkerOptions.$default$scanIntervalMillis();
            int scanLimit$value = this.scanLimit$value;
            if (!this.scanLimit$set) scanLimit$value = ProjectionWorkerOptions.$default$scanLimit();
            int deadLetterThreshold$value = this.deadLetterThreshold$value;
            if (!this.deadLetterThreshold$set) deadLetterThreshold$value = ProjectionWorkerOptions.$default$deadLetterThreshold();
            return new ProjectionWorkerOptions(leaseSeconds$value, pollIntervalMillis$value, retryMaxAttempts$value, retryBackoffSeconds$value, dependencyBackoffSeconds$value, scanIntervalMillis$value, scanLimit$value, deadLetterThreshold$value);
        }

        @Override
        public String toString() {
            return "ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder(leaseSeconds$value=" + this.leaseSeconds$value + ", pollIntervalMillis$value=" + this.pollIntervalMillis$value + ", retryMaxAttempts$value=" + this.retryMaxAttempts$value + ", retryBackoffSeconds$value=" + this.retryBackoffSeconds$value + ", dependencyBackoffSeconds$value=" + this.dependencyBackoffSeconds$value + ", scanIntervalMillis$value=" + this.scanIntervalMillis$value + ", scanLimit$value=" + this.scanLimit$value + ", deadLetterThreshold$value=" + this.deadLetterThreshold$value + ")";
        }
    }

    public static ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder builder() {
        return new ProjectionWorkerOptions.ProjectionWorkerOptionsBuilder();
    }

    /**
     * 任务租约时长（秒）。应大于单任务处理 P99 耗时，Worker 处理期间按其一半周期自动续租
     */
    public int getLeaseSeconds() {
        return this.leaseSeconds;
    }

    /**
     * 空闲轮询等待时长（毫秒）。无可领取任务时的最长等待，被唤醒信号提前打断
     */
    public long getPollIntervalMillis() {
        return this.pollIntervalMillis;
    }

    /**
     * 单任务技术失败最大重试次数。超过后标记 FAILED，等待人工或 Reconcile 介入
     */
    public int getRetryMaxAttempts() {
        return this.retryMaxAttempts;
    }

    /**
     * 技术失败重试退避时长（秒）
     */
    public int getRetryBackoffSeconds() {
        return this.retryBackoffSeconds;
    }

    /**
     * 依赖未就绪退避时长（秒）。该退避不计入重试预算
     */
    public int getDependencyBackoffSeconds() {
        return this.dependencyBackoffSeconds;
    }

    /**
     * 保底扫描周期（毫秒）。用于弥补本地唤醒信号丢失
     */
    public long getScanIntervalMillis() {
        return this.scanIntervalMillis;
    }

    /**
     * 单次保底扫描最大条数
     */
    public int getScanLimit() {
        return this.scanLimit;
    }

    /**
     * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）超过该值后标记 DEAD
     */
    public int getDeadLetterThreshold() {
        return this.deadLetterThreshold;
    }

    @Override
    public String toString() {
        return "ProjectionWorkerOptions(leaseSeconds=" + this.getLeaseSeconds() + ", pollIntervalMillis=" + this.getPollIntervalMillis() + ", retryMaxAttempts=" + this.getRetryMaxAttempts() + ", retryBackoffSeconds=" + this.getRetryBackoffSeconds() + ", dependencyBackoffSeconds=" + this.getDependencyBackoffSeconds() + ", scanIntervalMillis=" + this.getScanIntervalMillis() + ", scanLimit=" + this.getScanLimit() + ", deadLetterThreshold=" + this.getDeadLetterThreshold() + ")";
    }
}
