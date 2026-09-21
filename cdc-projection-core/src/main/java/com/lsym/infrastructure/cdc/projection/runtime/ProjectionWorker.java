package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.model.*;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 投影 Worker 执行引擎，负责单个投影的任务处理主循环。
 *
 * <p>职责边界：只对一个 {@code projectionCode} 负责，通过租约 CAS 领取任务，
 * 读取一致快照、以 CAS 协议写读表，并按结果完成/退避重试/标记失败/废弃任务。
 * 本类不关心任务从何而来（可由 {@link ScheduledProjectionTrigger} 保底扫描或路由引擎唤醒），
 * 也不绑定任何 Spring 容器，采用显式构造器注入。</p>
 *
 * <p><b>重试语义</b>：依赖未就绪（{@code DEPENDENCY_UNRESOLVED} / {@code NOT_FOUND}）
 * 走独立的依赖退避路径，不计入失败预算；技术失败（快照回读或读表写入抛异常、写入返回
 * {@code TECHNICAL_FAILURE}）通过 {@code markTechnicalRetry} 递增存储侧技术失败计数。
 * 技术失败次数超过 {@code retryMaxAttempts} 时标记 {@code FAILED}（进入失败队列，
 * 由新事件或人工重新激活），超过 {@code deadLetterThreshold} 时标记 {@code DEAD}（死信）。
 * 失败计数存放在任务存储（Redis）上，多实例与重启后不丢失。</p>
 *
 * <p><b>租约续租</b>：处理期间按 {@code leaseSeconds / 2} 周期后台续租，
 * 避免长快照回读超过租约被其他实例重复领取；续租失败仅告警，正确性由
 * QueryWriter CAS 兜底。</p>
 *
 * <p><b>并发安全</b>：{@code inflightTaskIds} 为并发容器，仅作为唤醒去重信号，
 * 空转一轮后清空，防止被其他实例领取的任务永久滞留；真正的幂等由任务表租约 CAS
 * 保证，本地状态丢失不影响正确性。</p>
 *
 * <p>本类不记录任何行数据、快照内容或凭据，日志只含任务元数据与标准错误码。</p>
 *
 * @author lsym
 */
public class ProjectionWorker {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(ProjectionWorker.class);

    /**
     * 上游聚合未就绪的标准错误码
     */
    private static final String ERROR_DEPENDENCY_UNRESOLVED = "DEPENDENCY_UNRESOLVED";

    /**
     * 聚合不存在的标准错误码
     */
    private static final String ERROR_NOT_FOUND = "NOT_FOUND";

    /**
     * 未知技术错误的标准错误码
     */
    private static final String ERROR_TECHNICAL = "TECHNICAL_FAILURE";

    /**
     * 投影编码
     */
    @Getter
    private final String projectionCode;

    /**
     * 领取者实例标识（任务表运维可见字段）
     */
    private final String claimOwner;

    /**
     * 本 Worker 的 Writer Epoch，写读表时作为防旧写覆盖的候选 Epoch
     */
    private final Integer writerEpoch;

    /**
     * 任务存储
     */
    private final ProjectionTaskStore taskStore;

    /**
     * 一致快照回读 SPI
     */
    private final SnapshotLoader<?> snapshotLoader;

    /**
     * 读表写入 SPI
     */
    private final QueryWriter<?> queryWriter;

    /**
     * 代次重建中查询，可空
     */
    private final RebuildInflightProvider rebuildInflightProvider;

    /**
     * 运行参数
     */
    @Getter
    private final ProjectionWorkerOptions options;

    /**
     * 指标门面，为空时退化为 noop
     */
    private final CdcProjectionMetrics metrics;

    /**
     * 唤醒信号量，空闲等待可被 {@link #wakeup()} 提前打断
     */
    private final Semaphore wakePermits = new Semaphore(0);

    /**
     * 处理主循环线程
     */
    private volatile Thread loopThread;

    /**
     * 是否已停止
     */
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    /**
     * 租约续租调度器（懒初始化，守护线程），处理期间周期续租
     */
    private volatile ScheduledExecutorService leaseRenewer;

    /**
     * 在途任务集合，防止 {@link #submit} 重复唤醒同一任务；空转一轮后清空
     */
    private final Set<Long> inflightTaskIds = ConcurrentHashMap.newKeySet();

    /**
     * 构造投影 Worker（不带指标门面，退化为 noop）。
     *
     * @param projectionCode           投影编码，不允许为空
     * @param claimOwner               领取者实例标识，不允许为空
     * @param writerEpoch              本 Worker 的写入 Epoch，为空时回退为 0
     * @param taskStore                任务存储，不允许为空
     * @param snapshotLoader           一致快照回读 SPI，不允许为空
     * @param queryWriter              读表写入 SPI，不允许为空
     * @param rebuildInflightProvider  代次重建中查询，可空
     * @param options                  运行参数，为空时使用默认参数
     * @throws IllegalArgumentException 必填依赖为空时抛出
     */
    public ProjectionWorker(String projectionCode, String claimOwner, String writerEpoch,
                            ProjectionTaskStore taskStore, SnapshotLoader<?> snapshotLoader,
                            QueryWriter<?> queryWriter, RebuildInflightProvider rebuildInflightProvider,
                            ProjectionWorkerOptions options) {
        this(projectionCode, claimOwner, writerEpoch, taskStore, snapshotLoader,
                queryWriter, rebuildInflightProvider, options, CdcProjectionMetrics.noop());
    }

    /**
     * 构造投影 Worker。
     *
     * @param projectionCode           投影编码，不允许为空
     * @param claimOwner               领取者实例标识，不允许为空
     * @param writerEpoch              本 Worker 的写入 Epoch，为空时回退为 0
     * @param taskStore                任务存储，不允许为空
     * @param snapshotLoader           一致快照回读 SPI，不允许为空
     * @param queryWriter              读表写入 SPI，不允许为空
     * @param rebuildInflightProvider  代次重建中查询，可空
     * @param options                  运行参数，为空时使用默认参数
     * @param metrics                  指标门面，为空时退化为 noop
     * @throws IllegalArgumentException 必填依赖为空时抛出
     */
    public ProjectionWorker(String projectionCode, String claimOwner, String writerEpoch,
                            ProjectionTaskStore taskStore, SnapshotLoader<?> snapshotLoader,
                            QueryWriter<?> queryWriter, RebuildInflightProvider rebuildInflightProvider,
                            ProjectionWorkerOptions options, CdcProjectionMetrics metrics) {
        if (projectionCode == null || projectionCode.trim().isEmpty()) {
            throw new IllegalArgumentException("投影编码不能为空");
        }
        if (claimOwner == null || claimOwner.trim().isEmpty()) {
            throw new IllegalArgumentException("领取者标识不能为空");
        }
        if (taskStore == null) {
            throw new IllegalArgumentException("任务存储不能为空");
        }
        if (snapshotLoader == null) {
            throw new IllegalArgumentException("快照回读 SPI 不能为空");
        }
        if (queryWriter == null) {
            throw new IllegalArgumentException("读表写入 SPI 不能为空");
        }
        this.projectionCode = projectionCode;
        this.claimOwner = claimOwner;
        this.writerEpoch = parseEpoch(writerEpoch);
        this.taskStore = taskStore;
        this.snapshotLoader = snapshotLoader;
        this.queryWriter = queryWriter;
        this.rebuildInflightProvider = rebuildInflightProvider;
        this.options = options == null ? ProjectionWorkerOptions.defaults() : options;
        this.metrics = metrics == null ? CdcProjectionMetrics.noop() : metrics;
    }

    /**
     * 启动处理主循环。重复调用为幂等空操作。
     */
    public synchronized void start() {
        if (loopThread != null && loopThread.isAlive()) {
            return;
        }
        stopped.set(false);
        Thread thread = new Thread(this::runLoop, "cdc-projection-worker-" + projectionCode);
        thread.setDaemon(true);
        loopThread = thread;
        thread.start();
        log.info( "投影 Worker 启动, projectionCode: {}, claimOwner: {}, writerEpoch: {}",
                projectionCode, claimOwner, writerEpoch);
    }

    /**
     * 停止处理主循环。幂等；循环线程为守护线程，不阻塞 JVM 退出。
     */
    public void stop() {
        stopped.set(true);
        Thread thread = loopThread;
        if (thread != null) {
            thread.interrupt();
        }
        wakePermits.release();
        ScheduledExecutorService renewer = leaseRenewer;
        if (renewer != null) {
            renewer.shutdownNow();
        }
    }

    /**
     * 提交任务作为处理信号。任务已在此 Worker 在途时忽略，避免重复唤醒。
     *
     * @param task 任务
     * @return true 表示唤醒信号已触发；false 表示任务已在途被忽略
     */
    public boolean submit(ProjectionTask task) {
        if (task == null || task.getId() == null) {
            return false;
        }
        if (inflightTaskIds.contains(task.getId())) {
            return false;
        }
        wakeup();
        return true;
    }

    /**
     * 唤醒处理循环，使其跳过空闲等待立即扫描一次。
     */
    public void wakeup() {
        wakePermits.release();
    }

    /**
     * 直接处理一个已经通过外部 CAS 成功领取的任务。
     *
     * <p>本方法不执行领取，只复用 Worker 内部的续租、快照回读、读表写入、完成、退避与死信管线。
     * 典型调用方是 Redis BLPOP 协作消费路径；同一 taskId 已在当前 Worker 在途时返回 false。</p>
     *
     * @param claim 已成功领取的任务结果
     * @return true 表示实际进入处理；false 表示入参为空或任务已在途
     */
    public boolean processClaim(TaskClaim claim) {
        if (claim == null) {
            return false;
        }
        ProjectionTask task = claim.task().orElse(null);
        if (task == null || task.getId() == null) {
            return false;
        }
        return runClaimedTask(task, claim.getLeaseToken(), claim.getClaimedRevision());
    }

    /**
     * 处理主循环：领取任务 -> 处理 -> 等待。
     */
    private void runLoop() {
        while (!stopped.get()) {
            try {
                processOnce();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.info( "投影 Worker 循环被中断, projectionCode: {}", projectionCode);
                return;
            } catch (RuntimeException e) {
                log.error("投影 Worker 扫描异常, projectionCode: {}", projectionCode, e);
                try {
                    waitIdle();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * 单轮处理：领取一个任务并处理。无可领取任务时清空在途信号集合，
     * 避免被其他实例领取的任务永久占用唤醒去重位。
     *
     * @throws InterruptedException 循环被中断时抛出
     */
    private void processOnce() throws InterruptedException {
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = taskStore.claim(projectionCode, claimOwner, options.getLeaseSeconds(),
                now, rebuildInflightProvider);
        if (claim == null || claim.task().orElse(null) == null) {
            inflightTaskIds.clear();
            waitIdle();
            return;
        }
        ProjectionTask task = claim.task().get();
        runClaimedTask(task, claim.getLeaseToken(), claim.getClaimedRevision());
        waitIdle();
    }

    private boolean runClaimedTask(ProjectionTask task, String leaseToken, Long claimedRevision) {
        if (!inflightTaskIds.add(task.getId())) {
            return false;
        }
        metrics.claimed(projectionCode);
        ScheduledFuture<?> renewal = scheduleLeaseRenewal(task.getId(), leaseToken);
        try {
            processTask(task, leaseToken, claimedRevision);
            return true;
        } finally {
            if (renewal != null) {
                renewal.cancel(false);
            }
            inflightTaskIds.remove(task.getId());
        }
    }

    /**
     * 为当前处理的任务注册租约续租看门狗：按 {@code leaseSeconds / 2} 周期续租。
     *
     * @param taskId     任务主键
     * @param leaseToken 领取令牌
     * @return 续租调度句柄，租约时长非正时返回 null
     */
    private ScheduledFuture<?> scheduleLeaseRenewal(Long taskId, String leaseToken) {
        int leaseSeconds = options.getLeaseSeconds();
        if (leaseSeconds <= 0) {
            return null;
        }
        long periodSeconds = Math.max(1L, leaseSeconds / 2L);
        return leaseRenewer().scheduleAtFixedRate(() -> {
            try {
                taskStore.renewLease(taskId, leaseToken, claimOwner,
                        LocalDateTime.now().plusSeconds(leaseSeconds));
            } catch (RuntimeException e) {
                log.warn( "投影任务租约续租失败, projectionCode: {}, taskId: {}, 异常类型: {}",
                        projectionCode, taskId, e.getClass().getSimpleName());
            }
        }, periodSeconds, periodSeconds, TimeUnit.SECONDS);
    }

    /**
     * 懒初始化续租调度器（单线程守护线程）。
     *
     * @return 续租调度器
     */
    private ScheduledExecutorService leaseRenewer() {
        ScheduledExecutorService renewer = leaseRenewer;
        if (renewer == null) {
            synchronized (this) {
                renewer = leaseRenewer;
                if (renewer == null) {
                    renewer = Executors.newSingleThreadScheduledExecutor(r -> {
                        Thread thread = new Thread(r, "cdc-projection-lease-" + projectionCode);
                        thread.setDaemon(true);
                        return thread;
                    });
                    leaseRenewer = renewer;
                }
            }
        }
        return renewer;
    }

    /**
     * 处理单个任务：读取快照 -> 写读表 -> 完成任务或退避。
     *
     * @param task            任务
     * @param leaseToken      领取令牌
     * @param claimedRevision 领取时 Revision（完成校验）
     */
    private void processTask(ProjectionTask task, String leaseToken, Long claimedRevision) {
        Long taskId = task.getId();
        Long tenantId = task.getTenantId();
        String aggregateId = task.getAggregateId();
        SnapshotResult<?> result;
        try {
            result = snapshotLoader.load(tenantId, aggregateId);
        } catch (RuntimeException e) {
            log.error("投影快照回读异常, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}",
                              projectionCode,
                              taskId,
                              tenantId,
                              aggregateId,
                              e);
            markTechnicalFailure(task, leaseToken, ERROR_TECHNICAL, "snapshot load failure");
            return;
        }
        if (result == null) {
            markTechnicalFailure(task, leaseToken, ERROR_TECHNICAL, "snapshot result is null");
            return;
        }
        SnapshotOutcome outcome = result.getOutcome();
        if (outcome == SnapshotOutcome.READY) {
            handleReady(task, leaseToken, claimedRevision, result);
        } else if (outcome == SnapshotOutcome.DEPENDENCY_UNRESOLVED) {
            log.info(
                    "投影依赖未就绪按依赖退避, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}",
                    projectionCode, taskId, tenantId, aggregateId);
            markDependencyRetry(task, leaseToken, ERROR_DEPENDENCY_UNRESOLVED);
        } else if (outcome == SnapshotOutcome.NOT_FOUND) {
            log.info( "投影聚合不存在按空处理并依赖退避, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}",
                    projectionCode, taskId, tenantId, aggregateId);
            markDependencyRetry(task, leaseToken, ERROR_NOT_FOUND);
        } else {
            log.warn(
                    "投影快照返回未知结果按技术失败退避, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}, outcome: {}",
                    projectionCode, taskId, tenantId, aggregateId, outcome);
            markTechnicalFailure(task, leaseToken, ERROR_TECHNICAL,
                    "unknown snapshot outcome: " + outcome);
        }
    }

    /**
     * 快照就绪：写读表并以 CAS 完成。
     *
     * @param task            任务
     * @param leaseToken      领取令牌
     * @param claimedRevision 领取时 Revision
     * @param result          一致快照结果
     */
    @SuppressWarnings("unchecked")
    private void handleReady(ProjectionTask task, String leaseToken, Long claimedRevision, SnapshotResult<?> result) {
        Long taskId = task.getId();
        Long tenantId = task.getTenantId();
        String aggregateId = task.getAggregateId();
        ProjectionWriteResult writeResult;
        try {
            QueryWriter<Object> writer = (QueryWriter<Object>) queryWriter;
            writeResult = writer.write(tenantId, aggregateId, result.getSnapshot(),
                    result.getOwnerVersion(), claimedRevision, writerEpoch);
        } catch (RuntimeException e) {
            log.error("投影读表写入异常, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}",
                              projectionCode,
                              taskId,
                              tenantId,
                              aggregateId,
                              e);
            markTechnicalFailure(task, leaseToken, ERROR_TECHNICAL, "query write failure");
            return;
        }
        if (writeResult == null) {
            markTechnicalFailure(task, leaseToken, ERROR_TECHNICAL, "query write result is null");
            return;
        }
        if (writeResult.isApplied() || writeResult.getOutcome() == ProjectionWriteOutcome.STALE_REJECTED) {
            if (tryComplete(task, leaseToken, claimedRevision)) {
                metrics.completed(projectionCode);
                log.info(
                        "投影任务完成, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}, revision: {}",
                        projectionCode, taskId, tenantId, aggregateId, claimedRevision);
            }
        } else {
            markTechnicalFailure(task, leaseToken,
                    writeResult.getErrorCode() == null ? ERROR_TECHNICAL : writeResult.getErrorCode(),
                    "query write technical failure");
        }
    }

    /**
     * 尝试完成任务，CAS 校验领取时 Revision。
     *
     * @param task            任务
     * @param leaseToken      领取令牌
     * @param claimedRevision 领取时 Revision
     * @return true 表示完成成功或 Revision 已推进（均视为本执行结束）
     */
    private boolean tryComplete(ProjectionTask task, String leaseToken, Long claimedRevision) {
        try {
            boolean completed = taskStore.complete(task.getId(), leaseToken, claimOwner, claimedRevision);
            if (!completed) {
                log.info(
                        "投影任务 Revision 已推进保持待处理, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}",
                        projectionCode, task.getId(), task.getTenantId(), task.getAggregateId());
                return false;
            }
            return true;
        } catch (RuntimeException e) {
            log.error("投影任务完成更新异常, projectionCode: {}, taskId: {}",
                              projectionCode,
                              task.getId(),
                              e);
            return false;
        }
    }

    /**
     * 技术失败退避：失败计数存放在任务存储（领取时快照 + 本次递增），
     * 超过死信阈值标记 DEAD，超过重试上限标记 FAILED，其余退避重试。
     *
     * <p>计数跨实例共享，Worker 崩溃或重启后不丢失；重新登记（新事件到达）会重置计数。</p>
     *
     * @param task         任务
     * @param leaseToken   领取令牌
     * @param errorCode    标准错误码
     * @param errorSummary 脱敏摘要
     */
    private void markTechnicalFailure(ProjectionTask task, String leaseToken,
                                      String errorCode, String errorSummary) {
        Long taskId = task.getId();
        int techAttempts = task.getTechAttempts() == null ? 0 : task.getTechAttempts();
        int attemptsAfterFailure = techAttempts + 1;
        if (attemptsAfterFailure > options.getDeadLetterThreshold()) {
            metrics.failed(projectionCode);
            safeMarkDead(task, leaseToken);
            return;
        }
        if (attemptsAfterFailure > options.getRetryMaxAttempts()) {
            metrics.failed(projectionCode);
            safeMarkFailed(task, leaseToken, errorCode, errorSummary);
            return;
        }
        LocalDateTime nextRetryAt = LocalDateTime.now().plusSeconds(options.getRetryBackoffSeconds());
        try {
            taskStore.markTechnicalRetry(taskId, leaseToken, nextRetryAt, errorCode, errorSummary);
        } catch (RuntimeException e) {
            log.error("投影任务退避重试更新异常, projectionCode: {}, taskId: {}",
                              projectionCode,
                              taskId,
                              e);
        }
    }

    /**
     * 依赖未就绪退避：不计入重试预算，直接延长退避时长。
     *
     * @param task       任务
     * @param leaseToken 领取令牌
     * @param errorCode  标准错误码
     */
    private void markDependencyRetry(ProjectionTask task, String leaseToken, String errorCode) {
        LocalDateTime nextRetryAt = LocalDateTime.now().plusSeconds(options.getDependencyBackoffSeconds());
        try {
            taskStore.markRetry(task.getId(), leaseToken, nextRetryAt, errorCode, "dependent aggregate not ready");
        } catch (RuntimeException e) {
            log.error("投影任务依赖退避更新异常, projectionCode: {}, taskId: {}",
                              projectionCode,
                              task.getId(),
                              e);
        }
    }

    /**
     * 安全标记失败，异常被吞并记录日志。
     *
     * @return true 表示更新成功
     */
    private boolean safeMarkFailed(ProjectionTask task, String leaseToken, String errorCode, String errorSummary) {
        try {
            return taskStore.markFailed(task.getId(), leaseToken, errorCode, errorSummary);
        } catch (RuntimeException e) {
            log.error("投影任务标记失败更新异常, projectionCode: {}, taskId: {}",
                              projectionCode,
                              task.getId(),
                              e);
            return false;
        }
    }

    /**
     * 安全标记 DEAD，异常被吞并记录日志。
     */
    private void safeMarkDead(ProjectionTask task, String leaseToken) {
        try {
            taskStore.markDead(task.getId(), leaseToken);
            log.warn( "投影任务进入死信, projectionCode: {}, taskId: {}, tenantId: {}, aggregateId: {}",
                    projectionCode, task.getId(), task.getTenantId(), task.getAggregateId());
        } catch (RuntimeException e) {
            log.error("投影任务标记死信更新异常, projectionCode: {}, taskId: {}",
                              projectionCode,
                              task.getId(),
                              e);
        }
    }

    /**
     * 空闲等待：优先被唤醒信号打断，其次等待轮询间隔。
     *
     * @throws InterruptedException 循环被中断时抛出
     */
    private void waitIdle() throws InterruptedException {
        if (stopped.get()) {
            throw new InterruptedException("worker stopped");
        }
        // 尽量消费已有的唤醒许可
        wakePermits.drainPermits();
        long waitMillis = options.getPollIntervalMillis();
        boolean released = wakePermits.tryAcquire(waitMillis, TimeUnit.MILLISECONDS);
        if (released) {
            // 唤醒信号可能堆积多个，全部清除，等下一轮扫描
            wakePermits.drainPermits();
        }
    }

    /**
     * 解析 Writer Epoch，非法或空值回退为 0。
     *
     * @param epoch 原始 Epoch 字符串
     * @return 解析后的 Epoch
     */
    private static Integer parseEpoch(String epoch) {
        if (epoch == null || epoch.trim().isEmpty()) {
            return 0;
        }
        try {
            return Integer.valueOf(epoch.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
