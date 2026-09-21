package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.model.TaskClaim;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 内存版任务存储：为事件序列合并链路提供最小实现（不涉及 Redis）。
 *
 * <p>仅实现 load 侧需要的 registerOrUpdate(payload)/readPendingEvents/isNeedsFull/clearEvents，
 * 其余 SPI 方法返回空实现。</p>
 */
public class InMemoryProjectionTaskStore implements ProjectionTaskStore {

    private final Map<String, List<CdcEventPayload>> events = new LinkedHashMap<>();
    private boolean needsFull;
    private final AtomicLong idSeq = new AtomicLong(1);

    private static String key(String projectionCode, Long tenantId, String aggregateId) {
        return projectionCode + ":" + tenantId + ":" + aggregateId;
    }

    @Override
    public ProjectionTask registerOrUpdate(ProjectionRegister register) {
        return registerOrUpdate(register, null);
    }

    @Override
    public ProjectionTask registerOrUpdate(ProjectionRegister register, CdcEventPayload payload) {
        String k = key(register.getProjectionCode(), register.getTenantId(), register.getAggregateId());
        if (payload != null) {
            events.computeIfAbsent(k, x -> new ArrayList<>()).add(payload);
        }
        return ProjectionTask.builder().id(idSeq.getAndIncrement()).build();
    }

    @Override
    public List<CdcEventPayload> readPendingEvents(String projectionCode, Long tenantId, String aggregateId) {
        return events.getOrDefault(key(projectionCode, tenantId, aggregateId), List.of());
    }

    @Override
    public boolean isNeedsFull(String projectionCode, Long tenantId, String aggregateId) {
        return needsFull;
    }

    @Override
    public void clearEvents(String projectionCode, Long tenantId, String aggregateId) {
        events.remove(key(projectionCode, tenantId, aggregateId));
        needsFull = false;
    }

    public void setNeedsFull(boolean needsFull) {
        this.needsFull = needsFull;
    }

    @Override
    public TaskClaim claim(String projectionCode, String claimOwner, int leaseSeconds,
                           LocalDateTime now, RebuildInflightProvider rebuildInflight) {
        return TaskClaim.builder().build();
    }

    @Override
    public List<ProjectionTask> scanReady(String projectionCode, int limit, LocalDateTime now) {
        return List.of();
    }

    @Override
    public boolean renewLease(Long taskId, String leaseToken, String claimOwner, LocalDateTime leaseUntil) {
        return false;
    }

    @Override
    public boolean complete(Long taskId, String leaseToken, String claimOwner, Long claimedRevision) {
        return false;
    }

    @Override
    public boolean markRetry(Long taskId, String leaseToken, LocalDateTime nextRetryAt,
                             String errorCode, String errorSummary) {
        return false;
    }

    @Override
    public boolean markFailed(Long taskId, String leaseToken, String errorCode, String errorSummary) {
        return false;
    }

    @Override
    public boolean markDead(Long taskId, String leaseToken) {
        return false;
    }

    @Override
    public List<ProjectionTask> findByStatus(String projectionCode, TaskStatus status, int limit) {
        return List.of();
    }
}
