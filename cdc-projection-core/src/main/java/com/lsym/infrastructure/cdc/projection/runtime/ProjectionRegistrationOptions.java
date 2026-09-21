package com.lsym.infrastructure.cdc.projection.runtime;

/**
 * 投影任务登记行为配置。
 *
 * <p>承载登记路径上的可调参数，由消费方在装配 {@link ProjectionRegistrar} 时提供。
 * 未显式配置时全部取默认值，默认值保证「行为保守、不放大数据库压力」。</p>
 *
 * <p>不可变值对象，可安全跨线程共享。</p>
 *
 * @author lsym
 */
public final class ProjectionRegistrationOptions {

    /**
     * 单条任务登记的默认最大尝试次数
     */
    public static final int DEFAULT_MAX_REGISTRATION_ATTEMPTS = 3;

    /**
     * 单条任务登记的最大尝试次数（含首次），最小为 1
     */
    private final int maxRegistrationAttempts;

    /**
     * 私有构造，统一走 {@link Builder} 或 {@link #defaults()}。
     *
     * @param maxRegistrationAttempts 最大尝试次数
     */
    private ProjectionRegistrationOptions(int maxRegistrationAttempts) {
        this.maxRegistrationAttempts = maxRegistrationAttempts;
    }

    /**
     * 返回全部取默认值的配置。
     *
     * @return 默认配置
     */
    public static ProjectionRegistrationOptions defaults() {
        return new ProjectionRegistrationOptions(DEFAULT_MAX_REGISTRATION_ATTEMPTS);
    }

    /**
     * 创建构建器。
     *
     * @return 构建器实例
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 单条任务登记的最大尝试次数（含首次调用）。
     *
     * <p>用于容忍存储层瞬时异常（如死锁、连接抖动）；耗尽后本条登记按失败处理，
     * 不影响同批次其他投影的登记。</p>
     *
     * @return 最大尝试次数，恒 &gt;= 1
     */
    public int getMaxRegistrationAttempts() {
        return maxRegistrationAttempts;
    }

    @Override
    public String toString() {
        return "ProjectionRegistrationOptions(maxRegistrationAttempts=" + maxRegistrationAttempts + ")";
    }

    /**
     * {@link ProjectionRegistrationOptions} 构建器。
     *
     * @author lsym
     */
    public static final class Builder {

        /**
         * 最大尝试次数，默认 {@link #DEFAULT_MAX_REGISTRATION_ATTEMPTS}
         */
        private int maxRegistrationAttempts = DEFAULT_MAX_REGISTRATION_ATTEMPTS;

        /**
         * 私有构造，通过 {@link ProjectionRegistrationOptions#builder()} 获取。
         */
        private Builder() {
        }

        /**
         * 设置单条任务登记的最大尝试次数。
         *
         * @param maxRegistrationAttempts 最大尝试次数，小于 1 时按 1 处理
         * @return 当前构建器
         */
        public Builder maxRegistrationAttempts(int maxRegistrationAttempts) {
            this.maxRegistrationAttempts = Math.max(1, maxRegistrationAttempts);
            return this;
        }

        /**
         * 构建不可变配置对象。
         *
         * @return 配置实例
         */
        public ProjectionRegistrationOptions build() {
            return new ProjectionRegistrationOptions(Math.max(1, maxRegistrationAttempts));
        }
    }
}
