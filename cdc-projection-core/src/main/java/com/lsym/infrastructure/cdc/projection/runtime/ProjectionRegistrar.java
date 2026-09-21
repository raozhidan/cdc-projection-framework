package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.model.CdcEventHolder;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionNotifier;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 投影任务登记器，CDC 消费主路径的入口组件。
 *
 * <p>流程：路由 -&gt; 逐条合并登记 -&gt; 批次结束后按投影去重触发 Worker 扫描。</p>
 *
 * <p>容错策略：</p>
 * <ul>
 *     <li>单个投影的存储层异常只影响该投影，其余投影继续登记（避免一个坏投影阻塞整批）；</li>
 *     <li>登记异常按 {@link ProjectionRegistrationOptions#getMaxRegistrationAttempts()} 重试，
 *     耗尽后计入 {@code failed} 指标并返回 false，由消费端按重投/死信处理；</li>
 *     <li>就绪通知与触发扫描是可丢失的提速信号，异常仅告警，不影响登记结果。</li>
 * </ul>
 *
 * <p>无可变共享状态，线程安全；并发安全性最终依赖
 * {@link ProjectionTaskStore#registerOrUpdate} 的合并语义（取大版本、或 Scope、递增 Revision）。</p>
 *
 * @author lsym
 */
public class ProjectionRegistrar {

    private static final Logger log = LoggerFactory.getLogger(ProjectionRegistrar.class);

    /**
     * 存储层异常导致的丢弃原因
     */
    private static final String REASON_STORE_ERROR = "store-error";

    /**
     * 路由引擎，非空
     */
    private final CdcRouteEngine routeEngine;

    /**
     * 任务存储 SPI，非空
     */
    private final ProjectionTaskStore taskStore;

    /**
     * 扫描触发 SPI，可空（为空时跳过提速信号，由周期扫描保底）
     */
    private final ProjectionTrigger trigger;

    /**
     * 跨实例就绪通知 SPI，可空（为空时只唤醒本进程 Worker）
     */
    private final ProjectionNotifier notifier;

    /**
     * MIRROR 快照存储 SPI，可空（为空时只写进程内 ThreadLocal，跨实例场景必须提供）
     */
    private final SnapshotEventStore snapshotStore;

    /**
     * 指标门面，非空（构造时对 null 做 noop 替换）
     */
    private final CdcProjectionMetrics metrics;

    /**
     * 登记行为配置，非空
     */
    private final ProjectionRegistrationOptions options;

    /**
     * 构造登记器，使用默认登记配置（兼容旧入口，不启用跨实例通知/快照）。
     */
    public ProjectionRegistrar(CdcRouteEngine routeEngine,
                               ProjectionTaskStore taskStore,
                               ProjectionTrigger trigger,
                               CdcProjectionMetrics metrics) {
        this(routeEngine, taskStore, trigger, ProjectionNotifier.NOOP,
                SnapshotEventStore.NOOP, metrics, ProjectionRegistrationOptions.defaults());
    }

    /**
     * 构造登记器，带 options（兼容旧入口，不启用跨实例通知/快照）。
     */
    public ProjectionRegistrar(CdcRouteEngine routeEngine,
                               ProjectionTaskStore taskStore,
                               ProjectionTrigger trigger,
                               CdcProjectionMetrics metrics,
                               ProjectionRegistrationOptions options) {
        this(routeEngine, taskStore, trigger, ProjectionNotifier.NOOP,
                SnapshotEventStore.NOOP, metrics, options);
    }

    /**
     * 构造登记器，使用默认登记配置。
     */
    public ProjectionRegistrar(CdcRouteEngine routeEngine,
                               ProjectionTaskStore taskStore,
                               ProjectionTrigger trigger,
                               ProjectionNotifier notifier,
                               SnapshotEventStore snapshotStore,
                               CdcProjectionMetrics metrics) {
        this(routeEngine, taskStore, trigger, notifier, snapshotStore, metrics,
                ProjectionRegistrationOptions.defaults());
    }

    /**
     * 构造登记器。
     *
     * @param routeEngine    路由引擎，不可为 null
     * @param taskStore      任务存储 SPI，不可为 null
     * @param trigger        本进程扫描触发 SPI，可为 null
     * @param notifier       跨实例通知 SPI，不可为 null（无需求时传 {@link ProjectionNotifier#NOOP}）
     * @param snapshotStore  MIRROR 快照存储 SPI，不可为 null（无需求时传 {@link SnapshotEventStore#NOOP}）
     * @param metrics        指标门面，可为 null
     * @param options        登记行为配置，可为 null（取默认值）
     */
    public ProjectionRegistrar(CdcRouteEngine routeEngine,
                               ProjectionTaskStore taskStore,
                               ProjectionTrigger trigger,
                               ProjectionNotifier notifier,
                               SnapshotEventStore snapshotStore,
                               CdcProjectionMetrics metrics,
                               ProjectionRegistrationOptions options) {
        if (routeEngine == null) {
            throw new IllegalArgumentException("routeEngine must not be null");
        }
        if (taskStore == null) {
            throw new IllegalArgumentException("taskStore must not be null");
        }
        if (notifier == null) {
            throw new IllegalArgumentException("notifier must not be null; use ProjectionNotifier.NOOP");
        }
        if (snapshotStore == null) {
            throw new IllegalArgumentException("snapshotStore must not be null; use SnapshotEventStore.NOOP");
        }
        this.routeEngine = routeEngine;
        this.taskStore = taskStore;
        this.trigger = trigger;
        this.notifier = notifier;
        this.snapshotStore = snapshotStore;
        this.metrics = metrics == null ? CdcProjectionMetrics.noop() : metrics;
        this.options = options == null ? ProjectionRegistrationOptions.defaults() : options;
    }

    /**
     * 登记一条行变更事件命中的全部投影任务。
     *
     * @param event 行变更事件，可为 null（返回 0）
     * @return 登记成功的投影任务条数
     * @throws CdcProjectionRegisterException 存在投影登记失败（重试耗尽）时抛出，
     *         由消费端转 FAILURE 触发 MQ 重投；同批其它投影仍完成登记与通知
     */
    public int register(CdcRowChangeEvent event) {
        List<ProjectionRegister> registers = routeEngine.route(event);
        if (registers.isEmpty()) {
            return 0;
        }

        CdcEventPayload payload = toPayload(event);
        Set<String> succeededProjections = new LinkedHashSet<>(registers.size());
        int succeeded = 0;
        CdcProjectionRegisterException failure = null;
        for (ProjectionRegister register : registers) {
            try {
                registerOne(register, payload);
                succeeded++;
                succeededProjections.add(register.getProjectionCode());
                cacheAfterImage(event, register);
                notifyReady(register);
            } catch (CdcProjectionRegisterException ex) {
                // 单投影登记失败：不打断同批其余投影，最后统一上抛由消费端重投
                if (failure == null) {
                    failure = ex;
                }
            }
        }
        triggerScans(succeededProjections);
        if (failure != null) {
            throw failure;
        }
        return succeeded;
    }

    /**
     * 构造事件负载：INSERT/UPDATE 携带 afterImage，DELETE 携带 beforeImage（行级删除定位镜像）。
     *
     * <p>DELETE 事件不能跳过——否则 Worker 端拿不到删除镜像，子行删除会被吞掉或复活。
     * 镜像确实为空时返回 null（增量做不了，靠 Worker 全量兜底）。</p>
     */
    private CdcEventPayload toPayload(CdcRowChangeEvent event) {
        if (event == null || event.getTable() == null || event.getTable().isBlank()) {
            return null;
        }
        String changeType = event.getChangeType() != null ? event.getChangeType().name() : "UNKNOWN";
        return new CdcEventPayload(
                event.getTable(),
                changeType,
                event.getAfterImage(),
                event.getBeforeImage());
    }

    /**
     * 发布跨实例就绪通知。通知是可丢失的提速信号，失败只告警，
     * 不得打断同批其余投影的登记（契约见 {@link ProjectionNotifier#notifyReady}）。
     *
     * @param register 登记入参
     */
    private void notifyReady(ProjectionRegister register) {
        try {
            notifier.notifyReady(register.getProjectionCode(),
                    register.getTenantId(), register.getAggregateId());
        } catch (RuntimeException ex) {
            log.warn( "投影就绪通知发布失败（不影响登记结果），projectionCode={}, aggregateId={}, error={}",
                    register.getProjectionCode(), register.getAggregateId(), ex.getClass().getSimpleName());
        }
    }

    /**
     * 把 binlog 行镜像写入进程内快路径缓存：同时写入进程内 ThreadLocal（同实例零延迟快路径）
     * 与跨实例可见的 {@link SnapshotEventStore}。
     *
     * <p>INSERT/UPDATE 用 afterImage；DELETE 事件 afterImage 为空，改用 beforeImage 作为
     * 行级删除定位镜像写入（不再跳过），供进程内单槽快路径正确处理子行删除。
     * 跨实例多事件场景的完整负载由任务事件序列（{@link #toPayload}）承载，此处仅是快路径。</p>
     */
    private void cacheAfterImage(CdcRowChangeEvent event, ProjectionRegister register) {
        Map<String, Object> image = (event.getAfterImage() != null && !event.getAfterImage().isEmpty())
                ? event.getAfterImage() : event.getBeforeImage();
        if (image == null || image.isEmpty()) {
            return;
        }
        String changeType = event.getChangeType() != null ? event.getChangeType().name() : "UNKNOWN";
        log.info( "缓存 CDC 行镜像, projectionCode={}, tenantId={}, aggregateId={}, table={}, changeType={}, columns={}",
                register.getProjectionCode(), register.getTenantId(), register.getAggregateId(),
                event.getTable(), changeType, image.keySet());
        CdcEventHolder.put(register.getProjectionCode(),
                register.getTenantId(), register.getAggregateId(),
                event.getTable(), changeType, image);
        try {
            snapshotStore.putContext(register.getProjectionCode(),
                    register.getTenantId(), register.getAggregateId(),
                    event.getTable(), changeType, image);
        } catch (RuntimeException ex) {
            log.warn( "跨实例快照写入失败将降级回源, projectionCode={}, aggregateId={}, error={}",
                    register.getProjectionCode(), register.getAggregateId(), ex.getClass().getSimpleName());
        }
    }

    /**
     * 登记单条任务（携带事件负载），含有限次重试与指标埋点。
     *
     * <p>重试耗尽后抛出 {@link CdcProjectionRegisterException}，由消费端转 MQ 重投
     * （至少一次投递，登记侧按源坐标幂等），避免存储层抖动导致 CDC 事件静默丢失。</p>
     *
     * @param register 登记入参，非空
     * @param payload  增量事件负载，可为空
     * @return true 表示登记成功
     */
    private boolean registerOne(ProjectionRegister register, CdcEventPayload payload) {
        String projectionCode = register.getProjectionCode();
        int maxAttempts = options.getMaxRegistrationAttempts();
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                taskStore.registerOrUpdate(register, payload);
                metrics.registered(projectionCode);
                return true;
            } catch (RuntimeException ex) {
                if (attempt >= maxAttempts) {
                    metrics.dropped(REASON_STORE_ERROR);
                    metrics.failed(projectionCode);
                    log.error("投影任务登记失败已放弃, projectionCode={}, attempts={}, error={}",
                                      projectionCode,
                                      maxAttempts,
                                      ex.getClass().getSimpleName(),
                                      ex);
                    throw new CdcProjectionRegisterException(
                            "投影任务登记失败已放弃, projectionCode=" + projectionCode
                                    + ", attempts=" + maxAttempts, ex);
                }
                log.warn( "投影任务登记异常将重试, projectionCode={}, attempt={}/{}, error={}",
                        projectionCode, attempt, maxAttempts, ex.getClass().getSimpleName());
            }
        }
        throw new CdcProjectionRegisterException("投影任务登记失败, projectionCode=" + projectionCode);
    }

    /**
     * 对本批次至少成功一次的投影各触发一次扫描（提速信号，可丢失）。
     *
     * @param projectionCodes 投影编码集合，非空
     */
    private void triggerScans(Set<String> projectionCodes) {
        if (trigger == null || projectionCodes.isEmpty()) {
            return;
        }
        for (String projectionCode : projectionCodes) {
            try {
                trigger.triggerScan(projectionCode);
            } catch (RuntimeException ex) {
                log.warn( "触发 Worker 扫描失败（不影响登记结果），projectionCode={}, error={}",
                        projectionCode, ex.getClass().getSimpleName());
            }
        }
    }
}
