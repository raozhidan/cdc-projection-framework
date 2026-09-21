package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.model.AggregateRef;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ReconcileBatch;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileCandidateProvider;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileChecker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 对账扫描器：按投影周期遍历候选聚合，发现 Owner 与 Query 差异后登记全量重算任务。
 *
 * <p><b>不变式</b>：扫描器只做「发现差异 + 登记任务」，绝不直接修改 Query 读表。
 * 差异修复必须走正常 Worker 路径（回源重算 + 水位 CAS），与 CDC 事件路径共用同一套
 * 幂等与乱序保护语义。这条边界保证对账不会绕过水位把旧数据写回读表。</p>
 *
 * <p><b>游标</b>：游标只保存在进程内，重启后从头开始遍历。这是刻意取舍——
 * 对账是兜底路径，重复对账只增加少量读取成本，与「持久化游标」的复杂度不成正比；
 * 且未消费的批次在预算耗尽时会重扫，不会因为重启而永久跳过某个候选。</p>
 *
 * <p><b>容错</b>：单个候选的检查或登记异常只跳过该候选并告警，不中断整轮扫描；
 * 拉取候选异常时本轮直接结束，游标保持不动，下轮重试。</p>
 *
 * @author lsym
 */
public class ReconcileScanner {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(ReconcileScanner.class);

    /**
     * 对账线程名前缀
     */
    private static final String THREAD_NAME_PREFIX = "cdc-projection-reconcile-";

    /**
     * 投影编码
     */
    private final String projectionCode;

    /**
     * 候选提供者 SPI
     */
    private final ReconcileCandidateProvider candidateProvider;

    /**
     * 差异检查 SPI
     */
    private final ReconcileChecker reconcileChecker;

    /**
     * 任务存储 SPI
     */
    private final ProjectionTaskStore taskStore;

    /**
     * 本进程扫描触发 SPI，可空（为空时仅依赖 Worker 周期保底扫描）
     */
    private final ProjectionTrigger trigger;

    /**
     * 运行参数
     */
    private final ReconcileOptions options;

    /**
     * 指标门面
     */
    private final CdcProjectionMetrics metrics;

    /**
     * 调度线程池，未启动时为 null
     */
    private volatile ScheduledExecutorService scheduler;

    /**
     * 当前游标，null 表示从头开始
     */
    private volatile String cursor;

    /**
     * 构造对账扫描器。
     *
     * @param projectionCode    投影编码，不允许空白
     * @param candidateProvider 候选提供者 SPI，不允许为空
     * @param reconcileChecker  差异检查 SPI，不允许为空
     * @param taskStore         任务存储 SPI，不允许为空
     * @param trigger           扫描触发 SPI，可为空
     * @param options           运行参数，可为空（取默认值）
     * @param metrics           指标门面，可为空（退化为 noop）
     * @throws IllegalArgumentException 必填依赖为空时抛出
     */
    public ReconcileScanner(String projectionCode,
                            ReconcileCandidateProvider candidateProvider,
                            ReconcileChecker reconcileChecker,
                            ProjectionTaskStore taskStore,
                            ProjectionTrigger trigger,
                            ReconcileOptions options,
                            CdcProjectionMetrics metrics) {
        if (projectionCode == null || projectionCode.isBlank()) {
            throw new IllegalArgumentException("对账扫描器的投影编码不能为空");
        }
        if (candidateProvider == null) {
            throw new IllegalArgumentException("对账扫描器的候选提供者不能为空");
        }
        if (reconcileChecker == null) {
            throw new IllegalArgumentException("对账扫描器的差异检查器不能为空");
        }
        if (taskStore == null) {
            throw new IllegalArgumentException("对账扫描器的任务存储不能为空");
        }
        this.projectionCode = projectionCode.trim();
        this.candidateProvider = candidateProvider;
        this.reconcileChecker = reconcileChecker;
        this.taskStore = taskStore;
        this.trigger = trigger;
        this.options = options == null ? ReconcileOptions.defaults() : options;
        this.metrics = metrics == null ? CdcProjectionMetrics.noop() : metrics;
    }

    /**
     * 获取投影编码。
     *
     * @return 投影编码
     */
    public String getProjectionCode() {
        return projectionCode;
    }

    /**
     * 启动周期对账扫描。重复调用为幂等空操作。
     */
    public synchronized void start() {
        if (scheduler != null && !scheduler.isShutdown()) {
            return;
        }
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, THREAD_NAME_PREFIX + projectionCode);
            thread.setDaemon(true);
            return thread;
        });
        scheduler = executor;
        executor.scheduleWithFixedDelay(this::scanQuietly,
                options.getInitialDelayMillis(), options.getScanIntervalMillis(), TimeUnit.MILLISECONDS);
        log.info( "对账扫描启动, projectionCode: {}, initialDelayMillis: {}, scanIntervalMillis: {}",
                projectionCode, options.getInitialDelayMillis(), options.getScanIntervalMillis());
    }

    /**
     * 停止周期对账扫描。幂等。
     */
    public synchronized void stop() {
        ScheduledExecutorService executor = scheduler;
        if (executor != null) {
            executor.shutdownNow();
            scheduler = null;
            log.info( "对账扫描停止, projectionCode: {}", projectionCode);
        }
    }

    /**
     * 执行一轮对账扫描。
     *
     * <p>本轮登记数达到 {@link ReconcileOptions#getMaxRegistrationsPerRound()} 时提前结束，
     * 且不推进游标，剩余候选下一轮继续检查。</p>
     *
     * @return 本轮登记的全量重算任务数
     */
    public int scanOnce() {
        ReconcileBatch batch;
        try {
            batch = candidateProvider.fetch(projectionCode, cursor, options.getBatchSize());
        } catch (RuntimeException e) {
            log.warn( "对账候选拉取失败本轮跳过, projectionCode: {}, 异常类型: {}",
                    projectionCode, e.getClass().getSimpleName());
            return 0;
        }
        if (batch == null || batch.candidates().isEmpty()) {
            cursor = normalizeCursor(batch == null ? null : batch.nextCursor());
            return 0;
        }

        int budget = Math.max(1, options.getMaxRegistrationsPerRound());
        int registered = 0;
        for (AggregateRef candidate : batch.candidates()) {
            if (registered >= budget) {
                log.warn( "对账单轮登记达到上限提前结束, projectionCode: {}, budget: {}, cursor: {}",
                        projectionCode, budget, cursor);
                triggerScanQuietly(registered);
                return registered;
            }
            if (checkAndRegister(candidate)) {
                registered++;
            }
        }

        cursor = normalizeCursor(batch.nextCursor());
        triggerScanQuietly(registered);
        return registered;
    }

    /**
     * 归一化游标：空白游标统一为 null（表示从头开始/本轮结束）。
     *
     * @param rawCursor 原始游标
     * @return 归一化后的游标
     */
    private static String normalizeCursor(String rawCursor) {
        return (rawCursor == null || rawCursor.isBlank()) ? null : rawCursor.trim();
    }

    /**
     * 周期任务入口：包一层异常隔离，保证单轮异常不会终止后续调度。
     */
    private void scanQuietly() {
        try {
            scanOnce();
        } catch (RuntimeException e) {
            log.warn( "对账扫描异常, projectionCode: {}, 异常类型: {}",
                    projectionCode, e.getClass().getSimpleName());
        }
    }

    /**
     * 检查单个候选差异，存在差异时登记 SCOPE_ALL / RECONCILE 任务。
     *
     * @param candidate 候选聚合
     * @return true 表示发现差异并成功登记
     */
    private boolean checkAndRegister(AggregateRef candidate) {
        String diff;
        try {
            diff = reconcileChecker.checkDiff(candidate.tenantId(), candidate.aggregateId());
        } catch (RuntimeException e) {
            log.warn( "对账检查异常已跳过, projectionCode: {}, tenantId: {}, aggregateId: {}, 异常类型: {}",
                    projectionCode, candidate.tenantId(), candidate.aggregateId(),
                    e.getClass().getSimpleName());
            return false;
        }
        if (diff == null || diff.isBlank()) {
            return false;
        }

        ProjectionRegister register = ProjectionRegister.builder()
                .tenantId(candidate.tenantId())
                .projectionCode(projectionCode)
                .aggregateId(candidate.aggregateId())
                .dirtyScope(DirtyScope.SCOPE_ALL)
                .sourceType(SourceType.RECONCILE)
                .build();
        try {
            taskStore.registerOrUpdate(register);
        } catch (RuntimeException e) {
            log.error("对账差异登记失败, projectionCode: {}, tenantId: {}, aggregateId: {}",
                              projectionCode,
                              candidate.tenantId(),
                              candidate.aggregateId(),
                              e);
            return false;
        }
        metrics.reconciled(projectionCode);
        log.warn( "对账发现差异已登记全量重算, projectionCode: {}, tenantId: {}, aggregateId: {}, diff: {}",
                projectionCode, candidate.tenantId(), candidate.aggregateId(), diff);
        return true;
    }

    /**
     * 触发 Worker 扫描（可丢失的提速信号，异常只告警）。
     *
     * @param registered 本轮登记数，为 0 时不触发
     */
    private void triggerScanQuietly(int registered) {
        if (registered <= 0 || trigger == null) {
            return;
        }
        try {
            trigger.triggerScan(projectionCode);
        } catch (RuntimeException e) {
            log.warn( "对账触发 Worker 扫描失败（不影响登记结果）, projectionCode: {}, 异常类型: {}",
                    projectionCode, e.getClass().getSimpleName());
        }
    }
}
