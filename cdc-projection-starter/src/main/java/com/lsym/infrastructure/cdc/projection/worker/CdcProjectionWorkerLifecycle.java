package com.lsym.infrastructure.cdc.projection.worker;

import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorker;
import com.lsym.infrastructure.cdc.projection.runtime.ScheduledProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 投影 Worker 生命周期持有器，负责统一启动/停止全部投影的 Worker 与其调度触发组件。
 *
 * <p>本类是 Worker 装配的聚合出口：构造时注入各投影的
 * {@link ProjectionWorker} 与 {@link ScheduledProjectionTrigger} 列表，
 * 通过 {@code initMethod="start"} / {@code destroyMethod="stop"} 挂入 Spring 生命周期。</p>
 *
 * <p>同时实现 {@link ProjectionTrigger}：作为 Registrar 的扫描触发 SPI 注入，
 * {@link #triggerScan} 按投影编码唤醒对应 Worker；编码为空时唤醒全部（保底）。
 * 触发信号只是快路径，正确性由各 Worker 内的周期保底扫描保证。</p>
 *
 * @author lsym
 */
public class CdcProjectionWorkerLifecycle implements ProjectionTrigger {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(CdcProjectionWorkerLifecycle.class);

    /**
     * 各投影的 Worker 列表
     */
    private final List<ProjectionWorker> workers;

    /**
     * 各投影的调度触发组件列表
     */
    private final List<ScheduledProjectionTrigger> triggers;

    /**
     * 投影编码到 Worker 的索引
     */
    @Getter
    private final Map<String, ProjectionWorker> workerByProjectionCode;

    /**
     * 是否已启动
     */
    private volatile boolean started;

    /**
     * 构造生命周期持有器。
     *
     * @param workers  各投影 Worker 列表，可为空
     * @param triggers 各投影调度触发组件列表，可为空
     */
    public CdcProjectionWorkerLifecycle(List<ProjectionWorker> workers,
                                        List<ScheduledProjectionTrigger> triggers) {
        this.workers = workers == null ? Collections.emptyList() : List.copyOf(workers);
        this.triggers = triggers == null ? Collections.emptyList() : List.copyOf(triggers);
        Map<String, ProjectionWorker> index = new HashMap<>();
        for (ProjectionWorker worker : this.workers) {
            index.put(worker.getProjectionCode(), worker);
        }
        this.workerByProjectionCode = Collections.unmodifiableMap(index);
    }

    /**
     * 启动全部 Worker 与其调度触发组件。幂等。
     */
    public void start() {
        if (started) {
            return;
        }
        started = true;
        for (ScheduledProjectionTrigger trigger : triggers) {
            trigger.start();
        }
        for (ProjectionWorker worker : workers) {
            worker.start();
        }
        log.info( "CDC 投影 Worker 生命周期启动完成, 投影数: {}",
                workerByProjectionCode.size());
    }

    /**
     * 停止全部 Worker 与其调度触发组件。幂等。
     */
    public void stop() {
        if (!started) {
            return;
        }
        started = false;
        for (ProjectionWorker worker : workers) {
            worker.stop();
        }
        for (ScheduledProjectionTrigger trigger : triggers) {
            trigger.stop();
        }
        log.info( "CDC 投影 Worker 生命周期停止完成, 投影数: {}",
                workerByProjectionCode.size());
    }

    /**
     * 触发扫描：按投影编码唤醒对应 Worker；编码为空时唤醒全部。
     *
     * @param projectionCode 投影编码，可为空（空表示全部）
     */
    @Override
    public void triggerScan(String projectionCode) {
        if (projectionCode == null) {
            for (ProjectionWorker worker : workers) {
                worker.wakeup();
            }
            return;
        }
        ProjectionWorker worker = workerByProjectionCode.get(projectionCode);
        if (worker == null) {
            log.debug( "投影 Worker 不存在, projectionCode: {}", projectionCode);
            return;
        }
        worker.wakeup();
    }
}