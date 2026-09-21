package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;

/**
 * 失败 / 死信任务重放器。
 *
 * <p>任务的 {@code FAILED}（重试耗尽待人工介入）与 {@code DEAD}（永久失败）两个终态
 * 没有自动出口，本类是它们的运营闭环：把终态任务重新走一遍合并登记，
 * 使其回到 {@code PENDING} 并被 Worker 正常领取。</p>
 *
 * <p><b>为什么重放就是「再登记一次」</b>：内置 Redis 实现的 register 脚本在任务非在途时
 * 会把 {@code attemptCount}/{@code techAttempts} 归零、状态置回 {@code PENDING}，
 * 并从 failed/dead 索引移除；同时 {@code taskRevision} 继续单调递增。
 * 因此重放天然复用既有幂等语义，<b>不会</b>因 revision 回退导致后续写入被 staleRejected。</p>
 *
 * <p><b>安全边界</b>：只允许重放 {@code FAILED}/{@code DEAD}。禁止对 {@code PENDING}/
 * {@code CLAIMED} 等活跃状态重放，否则会把在途任务打回待处理造成重复执行与惊群。</p>
 *
 * <p>重放使用 {@code REPAIR} 来源与 {@code SCOPE_ALL} 全量范围：
 * 终态任务通常是数据或依赖侧问题，局部范围重算容易留下残留，全量重算最稳妥。</p>
 *
 * @author lsym
 */
public class ProjectionTaskReplayer {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(ProjectionTaskReplayer.class);

    /**
     * 未显式指定 limit 时的默认批量
     */
    public static final int DEFAULT_LIMIT = 100;

    /**
     * 单次操作允许的最大批量，防止运维误操作一次性重放海量任务
     */
    public static final int MAX_LIMIT = 500;

    /**
     * 任务存储 SPI
     */
    private final ProjectionTaskStore taskStore;

    /**
     * 扫描触发 SPI，可空（为空时依赖 Worker 周期保底扫描）
     */
    private final ProjectionTrigger trigger;

    /**
     * 构造重放器。
     *
     * @param taskStore 任务存储 SPI，不允许为空
     * @param trigger   扫描触发 SPI，可为空
     * @throws IllegalArgumentException 任务存储为空时抛出
     */
    public ProjectionTaskReplayer(ProjectionTaskStore taskStore, ProjectionTrigger trigger) {
        if (taskStore == null) {
            throw new IllegalArgumentException("投影任务重放器的任务存储不能为空");
        }
        this.taskStore = taskStore;
        this.trigger = trigger;
    }

    /**
     * 列出指定投影下可重放的任务。
     *
     * @param projectionCode 投影编码，不允许空白
     * @param status         任务状态，只允许 FAILED / DEAD
     * @param limit          最大条数，非正数取 {@value #DEFAULT_LIMIT}，上限 {@value #MAX_LIMIT}
     * @return 任务列表，查询失败时返回空列表
     * @throws IllegalArgumentException 投影编码为空或状态不可重放时抛出
     */
    public List<ProjectionTask> list(String projectionCode, TaskStatus status, int limit) {
        requireProjectionCode(projectionCode);
        requireReplayable(status);
        List<ProjectionTask> tasks = taskStore.findByStatus(projectionCode, status, normalizeLimit(limit));
        return tasks == null ? Collections.emptyList() : tasks;
    }

    /**
     * 批量重放指定投影下某终态的全部（最多 limit 条）任务。
     *
     * @param projectionCode 投影编码，不允许空白
     * @param status         任务状态，只允许 FAILED / DEAD
     * @param limit          最大重放条数，非正数取 {@value #DEFAULT_LIMIT}，上限 {@value #MAX_LIMIT}
     * @return 成功重放的条数
     * @throws IllegalArgumentException 投影编码为空或状态不可重放时抛出
     */
    public int replay(String projectionCode, TaskStatus status, int limit) {
        List<ProjectionTask> tasks = list(projectionCode, status, limit);
        int replayed = 0;
        for (ProjectionTask task : tasks) {
            if (replay(task)) {
                replayed++;
            }
        }
        triggerScanQuietly(projectionCode, replayed);
        return replayed;
    }

    /**
     * 重放单个任务。
     *
     * <p>任务为空或状态已不是 FAILED/DEAD（例如被 CDC 事件重新登记回 PENDING）时
     * 记录告警并返回 false，不抛异常，避免中断批量重放。</p>
     *
     * @param task 任务，可为空
     * @return true 表示重放登记成功
     */
    public boolean replay(ProjectionTask task) {
        if (task == null) {
            return false;
        }
        TaskStatus status = task.getTaskStatus();
        if (status != TaskStatus.FAILED && status != TaskStatus.DEAD) {
            log.warn( "任务状态已变化跳过重放, projectionCode: {}, aggregateId: {}, status: {}",
                    task.getProjectionCode(), task.getAggregateId(), status);
            return false;
        }
        if (isBlank(task.getProjectionCode()) || isBlank(task.getAggregateId()) || task.getTenantId() == null) {
            log.warn( "任务关键字段缺失跳过重放, projectionCode: {}, aggregateId: {}, tenantId: {}",
                    task.getProjectionCode(), task.getAggregateId(), task.getTenantId());
            return false;
        }

        ProjectionRegister register = ProjectionRegister.builder()
                .tenantId(task.getTenantId())
                .projectionCode(task.getProjectionCode())
                .aggregateId(task.getAggregateId())
                .requestedVersion(task.getRequestedVersion())
                .dirtyScope(DirtyScope.SCOPE_ALL)
                .sourceType(SourceType.REPAIR)
                .build();
        try {
            taskStore.registerOrUpdate(register);
        } catch (RuntimeException e) {
            log.error("任务重放登记失败, projectionCode: {}, tenantId: {}, aggregateId: {}, fromStatus: {}",
                              task.getProjectionCode(),
                              task.getTenantId(),
                              task.getAggregateId(),
                              status,
                              e);
            return false;
        }
        log.warn( "任务已重放登记, projectionCode: {}, tenantId: {}, aggregateId: {}, fromStatus: {}, techAttempts: {}",
                task.getProjectionCode(), task.getTenantId(), task.getAggregateId(), status, task.getTechAttempts());
        return true;
    }

    /**
     * 校验投影编码非空。
     *
     * @param projectionCode 投影编码
     */
    private static void requireProjectionCode(String projectionCode) {
        if (isBlank(projectionCode)) {
            throw new IllegalArgumentException("投影任务重放需要明确的 projectionCode");
        }
    }

    /**
     * 校验状态可重放。
     *
     * @param status 任务状态
     */
    private static void requireReplayable(TaskStatus status) {
        if (status != TaskStatus.FAILED && status != TaskStatus.DEAD) {
            throw new IllegalArgumentException("仅允许重放 FAILED/DEAD 任务, 当前状态=" + status);
        }
    }

    /**
     * 归一化批量上限。
     *
     * @param limit 原始上限
     * @return 生效上限
     */
    private static int normalizeLimit(int limit) {
        if (limit <= 0) {
            return DEFAULT_LIMIT;
        }
        return Math.min(limit, MAX_LIMIT);
    }

    /**
     * 触发 Worker 扫描（可丢失的提速信号，异常只告警）。
     *
     * @param projectionCode 投影编码
     * @param replayed       成功重放条数，为 0 时不触发
     */
    private void triggerScanQuietly(String projectionCode, int replayed) {
        if (replayed <= 0 || trigger == null) {
            return;
        }
        try {
            trigger.triggerScan(projectionCode);
        } catch (RuntimeException e) {
            log.warn( "任务重放触发 Worker 扫描失败（不影响登记结果）, projectionCode: {}, 异常类型: {}",
                    projectionCode, e.getClass().getSimpleName());
        }
    }

    /**
     * 判断字符串是否为空或空白。
     *
     * @param value 待判断值
     * @return true 表示为空或空白
     */
    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
