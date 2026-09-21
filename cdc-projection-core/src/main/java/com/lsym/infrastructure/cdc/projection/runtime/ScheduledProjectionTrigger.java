package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 投影任务调度触发组件，{@link ProjectionTrigger} 的保底扫描实现。
 *
 * <p><b>双重信号</b>：{@link #triggerScan(String)} 是快路径（低延迟唤醒 Worker 的
 * 本地信号，由路由引擎登记成功后直接调用）；本类的周期扫描是保底路径，即使唤醒信号
 * 丢失也能在下一个扫描周期发现已提交的任务。两条路径叠加保证“登记必达”，正确性
 * 只依赖保底扫描，因此唤醒信号丢失不影响最终一致性。</p>
 *
 * <p>周期扫描把 {@link ProjectionTaskStore#scanReady} 返回的任务交给对应 Worker 的
 * {@link ProjectionWorker#submit}。Worker 内部有在途去重与租约 CAS 兜底，因此
 * 扫描与唤醒并发不会导致任务被重复处理。</p>
 *
 * <p>本类不绑定 Spring 容器，显式构造器注入；{@link #start()} 由装配层在
 * Worker 启动后调用。</p>
 *
 * @author lsym
 */
public class ScheduledProjectionTrigger implements ProjectionTrigger {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(ScheduledProjectionTrigger.class);

    /**
     * 任务存储
     */
    private final ProjectionTaskStore taskStore;

    /**
     * 目标 Worker
     */
    private final ProjectionWorker worker;

    /**
     * 运行参数
     */
    private final ProjectionWorkerOptions options;

    /**
     * 调度线程池
     */
    private volatile ScheduledExecutorService scheduler;

    /**
     * 构造调度触发组件。
     *
     * @param taskStore 任务存储，不允许为空
     * @param worker    目标 Worker，不允许为空
     * @param options   运行参数，为空时使用默认参数
     * @throws IllegalArgumentException 必填依赖为空时抛出
     */
    public ScheduledProjectionTrigger(ProjectionTaskStore taskStore, ProjectionWorker worker,
                                      ProjectionWorkerOptions options) {
        if (taskStore == null) {
            throw new IllegalArgumentException("任务存储不能为空");
        }
        if (worker == null) {
            throw new IllegalArgumentException("Worker 不能为空");
        }
        this.taskStore = taskStore;
        this.worker = worker;
        this.options = options == null ? ProjectionWorkerOptions.defaults() : options;
    }

    /**
     * 启动保底周期扫描。重复调用为幂等空操作。
     */
    public synchronized void start() {
        if (scheduler != null && !scheduler.isShutdown()) {
            return;
        }
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "cdc-projection-trigger-" + worker.getProjectionCode());
            thread.setDaemon(true);
            return thread;
        });
        scheduler = executor;
        executor.scheduleWithFixedDelay(this::scanOnce, 0L, options.getScanIntervalMillis(), TimeUnit.MILLISECONDS);
        log.info( "投影调度触发启动, projectionCode: {}, scanIntervalMillis: {}",
                worker.getProjectionCode(), options.getScanIntervalMillis());
    }

    /**
     * 停止周期扫描。幂等。
     */
    public void stop() {
        ScheduledExecutorService executor = scheduler;
        if (executor != null) {
            executor.shutdownNow();
            scheduler = null;
        }
    }

    /**
     * 触发一次扫描。实现为唤醒目标 Worker（快路径）。
     *
     * @param projectionCode 投影编码，为空时扫描全部（本实现仅唤醒本条链路的 Worker）
     */
    @Override
    public void triggerScan(String projectionCode) {
        // 正确性不依赖此信号：周期保底扫描才是最终保障
        worker.wakeup();
    }

    /**
     * 周期扫描一次：扫描可领取任务并交给 Worker 处理。
     */
    private void scanOnce() {
        try {
            LocalDateTime now = LocalDateTime.now();
            List<ProjectionTask> tasks = taskStore.scanReady(worker.getProjectionCode(),
                    options.getScanLimit(), now);
            if (tasks == null || tasks.isEmpty()) {
                return;
            }
            for (ProjectionTask task : tasks) {
                boolean handled = worker.submit(task);
                if (!handled) {
                    log.debug( "投影任务已在途忽略提交, projectionCode: {}, taskId: {}",
                            worker.getProjectionCode(), task.getId());
                }
            }
        } catch (RuntimeException e) {
            log.warn( "投影保底扫描异常, projectionCode: {}, 异常类型: {}",
                    worker.getProjectionCode(), e.getClass().getSimpleName());
        }
    }
}
