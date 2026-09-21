package com.lsym.infrastructure.cdc.projection.runtime;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

/**
 * 投影 Worker 运行参数。
 *
 * <p>本类只承载运行时数值参数，不依赖 Spring 与任何具体存储实现。
 * 组件默认值面向单聚合秒级投影延迟场景，接入方可按投影特征覆盖。</p>
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class ProjectionWorkerOptions {

    /**
     * 任务租约时长（秒）。应大于单任务处理 P99 耗时，Worker 处理期间按其一半周期自动续租
     */
    @Builder.Default
    private final int leaseSeconds = 60;

    /**
     * 空闲轮询等待时长（毫秒）。无可领取任务时的最长等待，被唤醒信号提前打断
     */
    @Builder.Default
    private final long pollIntervalMillis = 200L;

    /**
     * 单任务技术失败最大重试次数。超过后标记 FAILED，等待人工或 Reconcile 介入
     */
    @Builder.Default
    private final int retryMaxAttempts = 3;

    /**
     * 技术失败重试退避时长（秒）
     */
    @Builder.Default
    private final int retryBackoffSeconds = 5;

    /**
     * 依赖未就绪退避时长（秒）。该退避不计入重试预算
     */
    @Builder.Default
    private final int dependencyBackoffSeconds = 30;

    /**
     * 保底扫描周期（毫秒）。用于弥补本地唤醒信号丢失
     */
    @Builder.Default
    private final long scanIntervalMillis = 1000L;

    /**
     * 单次保底扫描最大条数
     */
    @Builder.Default
    private final int scanLimit = 100;

    /**
     * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）超过该值后标记 DEAD
     */
    @Builder.Default
    private final int deadLetterThreshold = 10;

    /**
     * 获取组件默认运行参数。
     *
     * @return 默认参数
     */
    public static ProjectionWorkerOptions defaults() {
        return ProjectionWorkerOptions.builder().build();
    }
}
