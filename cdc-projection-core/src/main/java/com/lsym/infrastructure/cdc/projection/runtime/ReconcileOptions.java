package com.lsym.infrastructure.cdc.projection.runtime;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

/**
 * 对账扫描运行参数。
 *
 * <p>只承载运行时数值参数，不依赖 Spring 与任何具体存储实现。
 * 对账是「兜底自愈」路径，默认节奏刻意放慢：首次延迟 1 分钟、周期 30 秒、单轮登记上限 500，
 * 避免启动高峰或大面积差异时把 Worker 打满。</p>
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class ReconcileOptions {

    /**
     * 首次扫描延迟（毫秒），默认 60000。避免与启动期自重算争抢资源
     */
    @Builder.Default
    private final long initialDelayMillis = 60_000L;

    /**
     * 扫描周期（毫秒），默认 30000
     */
    @Builder.Default
    private final long scanIntervalMillis = 30_000L;

    /**
     * 单批从 {@code ReconcileCandidateProvider} 拉取的候选数，默认 200
     */
    @Builder.Default
    private final int batchSize = 200;

    /**
     * 单轮最多登记的全量重算任务数，默认 500。
     *
     * <p>达到上限时本轮提前结束且<b>不推进游标</b>，剩余候选留待下一轮继续检查，
     * 保证不会因预算耗尽而跳过候选。</p>
     */
    @Builder.Default
    private final int maxRegistrationsPerRound = 500;

    /**
     * 获取组件默认运行参数。
     *
     * @return 默认参数
     */
    public static ReconcileOptions defaults() {
        return ReconcileOptions.builder().build();
    }
}
