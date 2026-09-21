package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.model.TaskClaim;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 投影任务存储 SPI，任务表 CRUD + 租约 CAS + 合并登记。
 *
 * <p>组件默认提供 Redis 实现 {@code RedisProjectionTaskStore}（starter 装配），
 * 消费方可替换为自定义实现。领取任务时必须通过 {@link RebuildInflightProvider}
 * 排除正在代次重建中的聚合。</p>
 *
 * @author lsym
 */
public interface ProjectionTaskStore {

    /**
     * 合并登记（取大版本、或 Scope、递增 Revision）。
     *
     * <p>实现为 {@code INSERT ... ON DUPLICATE KEY UPDATE} 语义：
     * requestedVersion=GREATEST、dirtyScope=按位或、taskRevision=+1，
     * 来源与状态回写为 PENDING。</p>
     *
     * @param register 登记入参
     * @return 登记后的任务
     */
    ProjectionTask registerOrUpdate(ProjectionRegister register);

    /**
     * 携带增量负载的合并登记。
     *
     * <p>在 {@link #registerOrUpdate(ProjectionRegister)} 的合并语义之上，把本次事件的
     * 增量负载（{@link CdcEventPayload}）追加到该聚合的事件序列。默认实现忽略负载
     * （行为退化为普通合并登记），保持自定义存储实现的源码兼容；内置 Redis 实现覆盖本方法，
     * 在同一 Lua 脚本内原子完成「任务合并 + 事件追加」。</p>
     *
     * @param register 登记入参
     * @param payload  增量事件负载，可为空（等价于普通合并登记）
     * @return 登记后的任务
     */
    default ProjectionTask registerOrUpdate(ProjectionRegister register, CdcEventPayload payload) {
        return registerOrUpdate(register);
    }

    /**
     * 读取该聚合名下待处理的事件序列（有序，按登记先后）。
     *
     * <p>Worker 领取任务后据此按序应用全部增量事件（多事件不互盖、含 DELETE），
     * 不再依赖进程内单槽缓存。默认返回空列表（表示该存储不维护事件序列，
     * Loader 退化走原单槽缓存/全量路径），保持自定义实现源码兼容。</p>
     *
     * @param projectionCode 投影编码
     * @param tenantId       租户
     * @param aggregateId    聚合根
     * @return 事件序列，非空
     */
    default List<CdcEventPayload> readPendingEvents(String projectionCode, Long tenantId, String aggregateId) {
        return List.of();
    }

    /**
     * 事件序列是否已超限（需退化全量回读兜底）。
     *
     * <p>默认返回 false（不维护事件序列时无需全量兜底）。</p>
     */
    default boolean isNeedsFull(String projectionCode, Long tenantId, String aggregateId) {
        return false;
    }

    /**
     * 清理该聚合的事件序列与超限标记。
     *
     * <p>通常由 {@code complete} 的成功分支在存储内原子完成（写入成功才清，失败重试保留），
     * 本方法用于全量退化等兜底路径的显式清理。默认空操作。</p>
     */
    default void clearEvents(String projectionCode, Long tenantId, String aggregateId) {
    }

    /**
     * 租约 CAS 领取可处理任务。
     *
     * <p>条件：状态为 PENDING（或 RETRY_WAIT 已到重试时间），且排除正在代次重建中的聚合；
     * 采用乐观锁与条件更新保证并发安全。</p>
     *
     * @param projectionCode 投影编码
     * @param claimOwner     领取者实例标识
     * @param leaseSeconds   租约时长（秒）
     * @param now            当前时间
     * @param rebuildInflight 代次重建中查询，可为空
     * @return 领取结果（空表示无可领取任务）
     */
    TaskClaim claim(String projectionCode, String claimOwner, int leaseSeconds,
                    LocalDateTime now, RebuildInflightProvider rebuildInflight);

    /**
     * 按队列成员定向领取指定任务。
     *
     * <p>用于 BLPOP、Stream 等协作消费路径：调用方已经在外部通知队列中竞争到
     * {@code tenantId:aggregateId} 成员后，直接对该成员执行 CAS 领取，避免再次批量扫描。
     * 领取条件与 {@link #claim(String, String, int, LocalDateTime, RebuildInflightProvider)} 一致。</p>
     *
     * <p>默认返回空领取结果，保持自定义存储实现的源码兼容；内置 Redis 实现覆盖本方法。</p>
     *
     * @param projectionCode  投影编码
     * @param member          队列成员，格式 {@code tenantId:aggregateId}
     * @param claimOwner      领取者实例标识
     * @param leaseSeconds    租约时长（秒）
     * @param now             当前时间
     * @param rebuildInflight 代次重建中查询，可为空
     * @return 领取结果（空表示无可领取任务）
     */
    default TaskClaim claimMember(String projectionCode, String member, String claimOwner,
                                  int leaseSeconds, LocalDateTime now,
                                  RebuildInflightProvider rebuildInflight) {
        return TaskClaim.builder().build();
    }

    /**
     * 扫描可领取任务（保底路径，不带领取语义）。
     *
     * @param projectionCode 投影编码，为空时扫描全部
     * @param limit          最大条数
     * @param now            当前时间
     * @return 可处理任务列表
     */
    List<ProjectionTask> scanReady(String projectionCode, int limit, LocalDateTime now);

    /**
     * 续租。
     *
     * @param taskId      任务主键
     * @param leaseToken  领取令牌
     * @param claimOwner  领取者
     * @param leaseUntil  新租约到期时间
     * @return true 表示续租成功
     */
    boolean renewLease(Long taskId, String leaseToken, String claimOwner, LocalDateTime leaseUntil);

    /**
     * 按租约令牌与领取 Revision 完成任务。
     *
     * <p>领取后 Revision 发生变化时不得把任务直接完成为空闲，
     * 返回 false 由 Worker 保持待处理并再次追赶。</p>
     *
     * @param taskId           任务主键
     * @param leaseToken       领取令牌
     * @param claimOwner       领取者
     * @param claimedRevision  领取时 Revision
     * @return true 表示完成成功；false 表示 Revision 已推进需保持待处理
     */
    boolean complete(Long taskId, String leaseToken, String claimOwner, Long claimedRevision);

    /**
     * 退避重试（从 CLAIMED 退回 RETRY_WAIT 或 PENDING）。
     *
     * <p>本方法用于依赖未就绪等不消耗技术失败预算的退避，
     * 实现不得递增技术失败计数。</p>
     *
     * @param taskId      任务主键
     * @param leaseToken  领取令牌
     * @param nextRetryAt 下次允许重试时间
     * @param errorCode   标准错误码（脱敏）
     * @param errorSummary 错误摘要（脱敏）
     * @return true 表示更新成功
     */
    boolean markRetry(Long taskId, String leaseToken, LocalDateTime nextRetryAt,
                      String errorCode, String errorSummary);

    /**
     * 技术失败退避：语义同 {@link #markRetry}，但实现应递增跨实例可见的技术失败计数
     * （存储在任务上，供 Worker 判定 FAILED / DEAD 阈值，多实例与重启后计数不丢）。
     *
     * <p>默认实现不区分技术/依赖退避，直接委托 {@link #markRetry}；
     * 组件 Redis 实现覆盖本方法递增 {@code techAttempts} 计数。</p>
     *
     * @param taskId       任务主键
     * @param leaseToken   领取令牌
     * @param nextRetryAt  下次允许重试时间
     * @param errorCode    标准错误码（脱敏）
     * @param errorSummary 错误摘要（脱敏）
     * @return true 表示更新成功
     */
    default boolean markTechnicalRetry(Long taskId, String leaseToken, LocalDateTime nextRetryAt,
                                       String errorCode, String errorSummary) {
        return markRetry(taskId, leaseToken, nextRetryAt, errorCode, errorSummary);
    }

    /**
     * 重试耗尽标记失败。
     *
     * @param taskId       任务主键
     * @param leaseToken   领取令牌
     * @param errorCode    标准错误码（脱敏）
     * @param errorSummary 错误摘要（脱敏）
     * @return true 表示更新成功
     */
    boolean markFailed(Long taskId, String leaseToken, String errorCode, String errorSummary);

    /**
     * 永久废弃。
     *
     * @param taskId     任务主键
     * @param leaseToken 领取令牌
     * @return true 表示更新成功
     */
    boolean markDead(Long taskId, String leaseToken);

    /**
     * 按状态查询任务（运维与观测用）。
     *
     * @param projectionCode 投影编码
     * @param status         任务状态
     * @param limit          最大条数
     * @return 任务列表
     */
    List<ProjectionTask> findByStatus(String projectionCode, TaskStatus status, int limit);
}
