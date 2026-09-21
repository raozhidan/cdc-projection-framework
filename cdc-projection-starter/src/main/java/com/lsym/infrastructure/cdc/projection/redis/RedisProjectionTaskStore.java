package com.lsym.infrastructure.cdc.projection.redis;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.CdcEventPayload;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.model.TaskClaim;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import lombok.Setter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;

/**
 * 投影任务 Redis 缓冲层存储。
 *
 * <p>纯 Redis 实现，保持 SPI Long taskId 签名不变：
 * idseq 生成全局单调 taskId，idmap 维护 taskId → member 反查索引。</p>
 *
 * <p>关键语义：</p>
 * <ul>
 *     <li>合并登记对在途（CLAIMED 且租约有效）任务只合并版本/Scope/Revision，不破坏租约；</li>
 *     <li>每次领取前自动回收过期租约（CLAIMED 且 claimUntil 过期翻回 PENDING 重新入队），
     * Worker 宕机后任务不会永久卡在 CLAIMED；</li>
 *     <li>FAILED/DEAD 任务进入 {@code failed:{projection}}/{@code dead:{projection}} 集合，
 *     供状态端点与死信处理消费，重新登记或完成时移出；</li>
 *     <li>完成任务（DONE）在 {@code complete} 时兜底移除队列 ZSet 的 member 与
 *     {@code idMap} 反查索引（与 {@code doneTtl} 解耦，即使关闭 TTL 也不残留），
 *     任务 Hash 本身按 {@code doneTtlSeconds} 过期（默认 1 天）保留对账/幂等查重窗口；</li>
 *     <li>技术失败计数 {@code techAttempts} 存储在任务 Hash 上，跨实例与重启不丢失。</li>
 * </ul>
 *
 * <p>兼容边界：Lua 执行与队列扫描直接使用 {@code StringRedisTemplate}（Spring Data Redis
 * 稳定 API），不依赖 redis 模块新增的 {@code execute}/{@code zRangeByScore} 方法，
 * 也不受业务侧 value serializer（例如 FastJSON）影响。</p>
 *
 * @author lsym
 */
public class RedisProjectionTaskStore implements ProjectionTaskStore {

    private static final Logger log = LoggerFactory.getLogger(RedisProjectionTaskStore.class);
    private static final int MAX_ERROR_SUMMARY_LENGTH = 512;
    private static final int CLAIM_BATCH_SIZE = 10;
    private static final int DEFAULT_MAX_EVENTS_PER_TASK = 32;

    private final StringRedisTemplate redis;
    private final RedisProjectionKeys keys;
    private final RedisScript<List> registerScript;
    private final RedisScript<List> claimScript;
    private final RedisScript<Long> reclaimExpiredLeasesScript;
    private final RedisScript<Long> renewLeaseScript;
    private final RedisScript<Long> completeScript;
    private final RedisScript<Long> markRetryScript;
    private final RedisScript<Long> updateStatusScript;
    private long doneTtlSeconds = 86400L;
    private int claimBatchSize = CLAIM_BATCH_SIZE;

    /**
     * 单任务事件序列长度阈值，超出后保留最近 N 条并标记 needsFull 退化全量。
     */
    private int maxEventsPerTask = DEFAULT_MAX_EVENTS_PER_TASK;

    @Setter
    private boolean claimedGcEnabled = true;

    public RedisProjectionTaskStore(StringRedisTemplate redis,
                                    String namespace,
                                    RedisScript<List> registerScript,
                                    RedisScript<List> claimScript,
                                    RedisScript<Long> reclaimExpiredLeasesScript,
                                    RedisScript<Long> renewLeaseScript,
                                    RedisScript<Long> completeScript,
                                    RedisScript<Long> markRetryScript,
                                    RedisScript<Long> updateStatusScript) {
        this.redis = redis;
        this.keys = new RedisProjectionKeys(namespace);
        this.registerScript = registerScript;
        this.claimScript = claimScript;
        this.reclaimExpiredLeasesScript = reclaimExpiredLeasesScript;
        this.renewLeaseScript = renewLeaseScript;
        this.completeScript = completeScript;
        this.markRetryScript = markRetryScript;
        this.updateStatusScript = updateStatusScript;
    }

    public void setDoneTtlSeconds(long doneTtlSeconds) {
        this.doneTtlSeconds = doneTtlSeconds;
    }

    /**
     * 单次领取扫描的候选批量大小，默认 10。
     *
     * @param claimBatchSize 批量大小，小于 1 时按 1 处理
     */
    public void setClaimBatchSize(int claimBatchSize) {
        this.claimBatchSize = Math.max(1, claimBatchSize);
    }

    /**
     * 设置单任务事件序列长度阈值，超出后保留最近 N 条并标记 needsFull 退化全量。
     *
     * @param maxEventsPerTask 阈值，小于 1 时按 1 处理
     */
    public void setMaxEventsPerTask(int maxEventsPerTask) {
        this.maxEventsPerTask = Math.max(1, maxEventsPerTask);
    }

    @Override
    public ProjectionTask registerOrUpdate(ProjectionRegister register) {
        return registerOrUpdate(register, null);
    }

    @Override
    public ProjectionTask registerOrUpdate(ProjectionRegister register, CdcEventPayload payload) {
        String projectionCode = register.getProjectionCode();
        Long tenantId = register.getTenantId();
        String aggregateId = register.getAggregateId();
        String member = RedisProjectionKeys.member(tenantId, aggregateId);
        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        String queueKey = keys.queueKey(projectionCode);
        String idSeqKey = keys.idSeqKey();
        String idMapKey = keys.idMapKey();
        String claimedKey = keys.claimedKey(projectionCode);
        String failedKey = keys.failedKey(projectionCode);
        String deadKey = keys.deadKey(projectionCode);

        long now = System.currentTimeMillis();

        List<String> keysList = Arrays.asList(taskKey, queueKey, idSeqKey, idMapKey,
                claimedKey, failedKey, deadKey);
        List<String> args = new ArrayList<>(Arrays.asList(
                member,
                String.valueOf(register.getRequestedVersion()),
                String.valueOf(register.getDirtyScope() != null ? register.getDirtyScope() : 0),
                register.getSourceType().name(),
                String.valueOf(now),
                String.valueOf(tenantId),
                projectionCode,
                aggregateId
        ));
        // 事件负载：随登记 Lua 原子追加到任务事件序列（同实例合并登记 + 增量负载一次性完成）
        args.add(payload == null ? "" : JSON.toJSONString(payload));
        args.add(String.valueOf(maxEventsPerTask));

        List<String> result = redis.execute(registerScript, keysList, args.toArray());
        if (result == null || result.size() < 2 || result.get(0) == null) {
            throw new IllegalStateException("registerOrUpdate Lua 脚本返回异常: "
                    + "projectionCode=" + projectionCode + ", tenantId=" + tenantId
                    + ", aggregateId=" + aggregateId + ", result=" + result);
        }
        Long taskId = Long.parseLong(result.get(0));
        Long taskRevision = Long.parseLong(result.get(1));

        return readTaskFromRedis(taskKey, taskId, tenantId, projectionCode, aggregateId, taskRevision);
    }

    @Override
    public List<CdcEventPayload> readPendingEvents(String projectionCode, Long tenantId, String aggregateId) {
        String eventsKey = keys.eventsKey(projectionCode, tenantId, aggregateId);
        List<String> raws = redis.opsForList().range(eventsKey, 0, -1);
        if (raws == null || raws.isEmpty()) {
            return List.of();
        }
        List<CdcEventPayload> events = new ArrayList<>(raws.size());
        for (String raw : raws) {
            if (raw == null || raw.isEmpty()) {
                continue;
            }
            CdcEventPayload payload = parsePayload(raw);
            if (payload != null) {
                events.add(payload);
            }
        }
        return events;
    }

    @Override
    public boolean isNeedsFull(String projectionCode, Long tenantId, String aggregateId) {
        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        Object v = redis.opsForHash().get(taskKey, "needsFull");
        return v != null && "1".equals(v.toString());
    }

    @Override
    public void clearEvents(String projectionCode, Long tenantId, String aggregateId) {
        redis.delete(keys.eventsKey(projectionCode, tenantId, aggregateId));
        redis.opsForHash().delete(keys.taskKey(projectionCode, tenantId, aggregateId), "needsFull");
    }

    /**
     * 解析事件负载 JSON。解析失败返回 null（跳过该条，靠全量兜底）。
     */
    private CdcEventPayload parsePayload(String raw) {
        try {
            JSONObject o = JSON.parseObject(raw);
            if (o == null) {
                return null;
            }
            return new CdcEventPayload(
                    o.getString("table"),
                    o.getString("changeType"),
                    o.getJSONObject("afterImage"),
                    o.getJSONObject("beforeImage"));
        } catch (RuntimeException e) {
            log.warn("解析事件负载失败将跳过该条, error={}, payload={}",
                    e.getClass().getSimpleName(), abbreviate(raw));
            return null;
        }
    }

    @Override
    public TaskClaim claim(String projectionCode, String claimOwner, int leaseSeconds,
                           LocalDateTime now, RebuildInflightProvider rebuildInflight) {
        try {
            return doClaim(projectionCode, claimOwner, leaseSeconds, now, rebuildInflight);
        } catch (RuntimeException e) {
            log.warn("投影任务领取失败将空轮询, projectionCode={}, error={}",
                    projectionCode, e.getMessage());
            return TaskClaim.builder().build();
        }
    }

    @Override
    public TaskClaim claimMember(String projectionCode, String member, String claimOwner,
                                  int leaseSeconds, LocalDateTime now,
                                  RebuildInflightProvider rebuildInflight) {
        try {
            return doClaimMember(projectionCode, member, claimOwner, leaseSeconds, now, rebuildInflight);
        } catch (RuntimeException e) {
            log.warn("投影任务定向领取失败将跳过通知, projectionCode={}, member={}, error={}",
                    projectionCode, member, e.getMessage());
            return TaskClaim.builder().build();
        }
    }

    private TaskClaim doClaimMember(String projectionCode, String member, String claimOwner,
                                    int leaseSeconds, LocalDateTime now,
                                    RebuildInflightProvider rebuildInflight) {
        String[] parsed = parseMember(member);
        if (parsed == null) {
            return TaskClaim.builder().build();
        }
        Long tenantId = Long.parseLong(parsed[0]);
        String aggregateId = parsed[1];
        if (rebuildInflight != null
                && rebuildInflight.isRebuilding(projectionCode, tenantId, aggregateId)) {
            return TaskClaim.builder().build();
        }

        long nowMs = toEpochMilli(now);
        String leaseToken = UUID.randomUUID().toString().replace("-", "");
        long leaseUntil = nowMs + leaseSeconds * 1000L;
        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        String queueKey = keys.queueKey(projectionCode);
        String claimedKey = keys.claimedKey(projectionCode);

        List<String> result = redis.execute(claimScript, Arrays.asList(taskKey, queueKey, claimedKey),
                member, leaseToken, claimOwner, String.valueOf(leaseUntil), String.valueOf(nowMs));
        if (result == null || result.isEmpty() || result.get(0) == null) {
            return TaskClaim.builder().build();
        }
        Long taskId = Long.parseLong(result.get(0));
        Long claimedRevision = Long.parseLong(result.get(1));
        ensureTaskIdMemberIndex(taskId, projectionCode, member);
        ProjectionTask task = readTaskFromRedis(taskKey, taskId, tenantId, projectionCode,
                aggregateId, claimedRevision);
        return TaskClaim.builder()
                .task(task)
                .leaseToken(leaseToken)
                .claimedRevision(claimedRevision)
                .build();
    }

    private TaskClaim doClaim(String projectionCode, String claimOwner, int leaseSeconds,
                                LocalDateTime now, RebuildInflightProvider rebuildInflight) {
        String queueKey = keys.queueKey(projectionCode);
        String claimedKey = keys.claimedKey(projectionCode);
        long nowMs = toEpochMilli(now);

        // 先回收过期租约：CLAIMED 且 claimUntil < now 的任务翻回 PENDING 重新入队，
        // 避免 Worker 宕机后任务永久卡在 CLAIMED（正确性由 QueryWriter CAS 兜底）
        if (claimedGcEnabled) {
            reclaimExpiredLeases(projectionCode, now);
        }

        Set<String> candidates = redis.opsForZSet().rangeByScore(queueKey, 0, nowMs, 0, claimBatchSize);
        if (candidates == null || candidates.isEmpty()) {
            return TaskClaim.builder().build();
        }

        String leaseToken = UUID.randomUUID().toString().replace("-", "");
        long leaseUntil = nowMs + leaseSeconds * 1000L;

        for (String member : candidates) {
            String[] parsed = parseMember(member);
            if (parsed == null) {
                continue;
            }
            Long tenantId = Long.parseLong(parsed[0]);
            String aggregateId = parsed[1];

            if (rebuildInflight != null
                    && rebuildInflight.isRebuilding(projectionCode, tenantId, aggregateId)) {
                continue;
            }

            String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
            List<String> keysList = Arrays.asList(taskKey, queueKey, claimedKey);
            List<String> args = Arrays.asList(member, leaseToken, claimOwner,
                    String.valueOf(leaseUntil), String.valueOf(nowMs));

            List<String> result = redis.execute(claimScript, keysList, args.toArray());
            // 候选不可领取时 Lua 返回 nil，execute 结果为 null：跳过该候选继续尝试下一个
            if (result == null || result.isEmpty() || result.get(0) == null) {
                continue;
            }
            Long taskId = Long.parseLong(result.get(0));
            Long claimedRevision = Long.parseLong(result.get(1));
            ensureTaskIdMemberIndex(taskId, projectionCode, member);

            ProjectionTask task = readTaskFromRedis(taskKey, taskId, tenantId, projectionCode,
                    aggregateId, claimedRevision);

            return TaskClaim.builder()
                    .task(task)
                    .leaseToken(leaseToken)
                    .claimedRevision(claimedRevision)
                    .build();
        }

        return TaskClaim.builder().build();
    }

    /**
     * 回收过期租约：批量扫描 claimed 索引，把租约已过期（claimUntil &lt; now）的任务
     * 翻回 PENDING 并重新入队，同时清理与任务 Hash 令牌不一致的脏索引条目。
     *
     * <p>单 Lua 原子执行，无需分布式锁；条目级令牌比对保证与并发领取/续租互不冲突。
     * 本方法在每次 {@link #claim} 前自动调用，也可供运维工具单独触发。</p>
     *
     * @param projectionCode 投影编码
     * @param now            当前时间
     * @return 本次回收（含清理）的条目数
     */
    public int reclaimExpiredLeases(String projectionCode, LocalDateTime now) {
        try {
            String claimedKey = keys.claimedKey(projectionCode);
            String queueKey = keys.queueKey(projectionCode);
            String taskPrefix = String.format("%s:task:%s:", keys.getNamespace(), projectionCode);

            Long result = redis.execute(reclaimExpiredLeasesScript, Arrays.asList(claimedKey, queueKey),
                    taskPrefix, String.valueOf(toEpochMilli(now)));
            return result == null ? 0 : result.intValue();
        } catch (RuntimeException e) {
            log.warn("投影任务租约回收失败将在下轮领取重试, projectionCode={}, error={}",
                    projectionCode, e.getMessage());
            return 0;
        }
    }

    @Override
    public List<ProjectionTask> scanReady(String projectionCode, int limit, LocalDateTime now) {
        try {
            return doScanReady(projectionCode, limit, now);
        } catch (RuntimeException e) {
            log.warn("投影任务扫描失败返回空列表, projectionCode={}, error={}",
                    projectionCode, e.getMessage());
            return Collections.emptyList();
        }
    }

    private List<ProjectionTask> doScanReady(String projectionCode, int limit, LocalDateTime now) {
        String queueKey = keys.queueKey(projectionCode);
        long nowMs = toEpochMilli(now);

        Set<String> members = redis.opsForZSet().rangeByScore(queueKey, 0, nowMs, 0, limit);
        if (members == null || members.isEmpty()) {
            return Collections.emptyList();
        }

        List<ProjectionTask> tasks = new ArrayList<>();
        for (String member : members) {
            String[] parsed = parseMember(member);
            if (parsed == null) {
                continue;
            }
            Long tenantId = Long.parseLong(parsed[0]);
            String aggregateId = parsed[1];
            String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);

            ProjectionTask task = readTaskFromHash(taskKey);
            if (task != null && isReady(task, now)) {
                tasks.add(task);
            }
        }

        return tasks;
    }

    @Override
    public boolean renewLease(Long taskId, String leaseToken, String claimOwner, LocalDateTime leaseUntil) {
        try {
            return doRenewLease(taskId, leaseToken, claimOwner, leaseUntil);
        } catch (RuntimeException e) {
            log.warn("投影任务租约续期失败, taskId={}, error={}", taskId, e.getMessage());
            return false;
        }
    }

    private boolean doRenewLease(Long taskId, String leaseToken, String claimOwner, LocalDateTime leaseUntil) {
        String member = getMemberByTaskId(taskId, "renewLease");
        if (member == null) {
            return false;
        }

        String[] parts = member.split(":", 3);
        String projectionCode = parts[0];
        Long tenantId = Long.parseLong(parts[1]);
        String aggregateId = parts[2];

        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        String claimedKey = keys.claimedKey(projectionCode);

        Long result = redis.execute(renewLeaseScript, Arrays.asList(taskKey, claimedKey),
                member, leaseToken, claimOwner, String.valueOf(toEpochMilli(leaseUntil)));

        return result == 1L;
    }

    @Override
    public boolean complete(Long taskId, String leaseToken, String claimOwner, Long claimedRevision) {
        try {
            return doComplete(taskId, leaseToken, claimOwner, claimedRevision);
        } catch (RuntimeException e) {
            log.warn("投影任务完成标记失败, taskId={}, error={}", taskId, e.getMessage());
            return false;
        }
    }

    private boolean doComplete(Long taskId, String leaseToken, String claimOwner, Long claimedRevision) {
        String member = getMemberByTaskId(taskId, "complete");
        if (member == null) {
            return false;
        }

        String[] parts = member.split(":", 3);
        String projectionCode = parts[0];
        Long tenantId = Long.parseLong(parts[1]);
        String aggregateId = parts[2];

        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        String claimedKey = keys.claimedKey(projectionCode);
        String idMapKey = keys.idMapKey();
        String failedKey = keys.failedKey(projectionCode);
        String deadKey = keys.deadKey(projectionCode);
        String queueKey = keys.queueKey(projectionCode);

        Long result = redis.execute(completeScript, Arrays.asList(taskKey, claimedKey, idMapKey, failedKey, deadKey, queueKey),
                member, leaseToken, String.valueOf(claimedRevision),
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(doneTtlSeconds), String.valueOf(taskId));

        return result == 1L;
    }

    @Override
    public boolean markRetry(Long taskId, String leaseToken, LocalDateTime nextRetryAt,
                             String errorCode, String errorSummary) {
        try {
            return doMarkRetry(taskId, leaseToken, nextRetryAt, errorCode, errorSummary, false);
        } catch (RuntimeException e) {
            log.warn("投影任务重试标记失败, taskId={}, error={}", taskId, e.getMessage());
            return false;
        }
    }

    @Override
    public boolean markTechnicalRetry(Long taskId, String leaseToken, LocalDateTime nextRetryAt,
                                      String errorCode, String errorSummary) {
        try {
            return doMarkRetry(taskId, leaseToken, nextRetryAt, errorCode, errorSummary, true);
        } catch (RuntimeException e) {
            log.warn("投影任务技术失败重试标记失败, taskId={}, error={}", taskId, e.getMessage());
            return false;
        }
    }

    private boolean doMarkRetry(Long taskId, String leaseToken, LocalDateTime nextRetryAt,
                                 String errorCode, String errorSummary, boolean technical) {
        String member = getMemberByTaskId(taskId, technical ? "markTechnicalRetry" : "markRetry");
        if (member == null) {
            return false;
        }

        String[] parts = member.split(":", 3);
        String projectionCode = parts[0];
        Long tenantId = Long.parseLong(parts[1]);
        String aggregateId = parts[2];

        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        String queueKey = keys.queueKey(projectionCode);
        String claimedKey = keys.claimedKey(projectionCode);
        String failedKey = keys.failedKey(projectionCode);

        long retryMs = toEpochMilli(nextRetryAt);
        Long result = redis.execute(markRetryScript, Arrays.asList(taskKey, queueKey, claimedKey, failedKey),
                member, leaseToken, String.valueOf(retryMs),
                errorCode != null ? errorCode : "",
                abbreviate(errorSummary),
                technical ? "1" : "0");

        return result == 1L;
    }

    @Override
    public boolean markFailed(Long taskId, String leaseToken, String errorCode, String errorSummary) {
        return updateStatus(taskId, leaseToken, "FAILED", errorCode, errorSummary);
    }

    @Override
    public boolean markDead(Long taskId, String leaseToken) {
        return updateStatus(taskId, leaseToken, "DEAD", null, null);
    }

    private boolean updateStatus(Long taskId, String leaseToken, String status,
                                 String errorCode, String errorSummary) {
        try {
            return doUpdateStatus(taskId, leaseToken, status, errorCode, errorSummary);
        } catch (RuntimeException e) {
            log.warn("投影任务状态更新失败, taskId={}, status={}, error={}",
                    taskId, status, e.getMessage());
            return false;
        }
    }

    private boolean doUpdateStatus(Long taskId, String leaseToken, String status,
                                    String errorCode, String errorSummary) {
        String member = getMemberByTaskId(taskId, "updateStatus:" + status);
        if (member == null) {
            return false;
        }

        String[] parts = member.split(":", 3);
        String projectionCode = parts[0];
        Long tenantId = Long.parseLong(parts[1]);
        String aggregateId = parts[2];

        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        String claimedKey = keys.claimedKey(projectionCode);
        String failedKey = keys.failedKey(projectionCode);
        String deadKey = keys.deadKey(projectionCode);

        Long result = redis.execute(updateStatusScript,
                Arrays.asList(taskKey, claimedKey, failedKey, deadKey),
                member, leaseToken, status, String.valueOf(System.currentTimeMillis()),
                errorCode != null ? errorCode : "",
                abbreviate(errorSummary));

        return result == 1L;
    }

    @Override
    public List<ProjectionTask> findByStatus(String projectionCode, TaskStatus status, int limit) {
        try {
            return doFindByStatus(projectionCode, status, limit);
        } catch (RuntimeException e) {
            log.warn("投影任务按状态查询失败, projectionCode={}, status={}, error={}",
                    projectionCode, status, e.getMessage());
            return Collections.emptyList();
        }
    }

    /**
     * 按状态查询任务。
     *
     * <p>PENDING/RETRY_WAIT 从队列 ZSet 读取；CLAIMED 从在途索引读取；
     * FAILED/DEAD 从失败/死信集合读取（由 {@code markFailed}/{@code markDead} 维护，
     * 重新登记或完成时移除）。DONE 任务带 TTL 不做索引，恒返回空列表。</p>
     */
    private List<ProjectionTask> doFindByStatus(String projectionCode, TaskStatus status, int limit) {
        if (projectionCode == null || projectionCode.trim().isEmpty()) {
            log.warn("投影任务按状态查询需要明确的 projectionCode, status={}", status);
            return Collections.emptyList();
        }

        String queueKey = keys.queueKey(projectionCode);
        String claimedKey = keys.claimedKey(projectionCode);

        List<ProjectionTask> tasks = new ArrayList<>();

        if (status == TaskStatus.PENDING || status == TaskStatus.RETRY_WAIT) {
            long now = System.currentTimeMillis();
            Set<String> members = redis.opsForZSet().rangeByScore(queueKey, 0, now, 0, limit);
            if (members != null) {
                for (String member : members) {
                    ProjectionTask task = readTaskFromMember(member, projectionCode);
                    if (task != null && task.getTaskStatus() == status) {
                        tasks.add(task);
                    }
                }
            }
        } else if (status == TaskStatus.CLAIMED) {
            Set<Object> members = redis.opsForHash().keys(claimedKey);
            int count = 0;
            for (Object m : members) {
                if (count >= limit) break;
                String member = (String) m;
                ProjectionTask task = readTaskFromMember(member, projectionCode);
                if (task != null) {
                    tasks.add(task);
                    count++;
                }
            }
        } else if (status == TaskStatus.FAILED || status == TaskStatus.DEAD) {
            String setKey = status == TaskStatus.FAILED
                    ? keys.failedKey(projectionCode) : keys.deadKey(projectionCode);
            Set<String> members = redis.opsForSet().members(setKey);
            if (members != null) {
                int count = 0;
                for (String member : members) {
                    if (count >= limit) break;
                    ProjectionTask task = readTaskFromMember(member, projectionCode);
                    if (task != null) {
                        tasks.add(task);
                        count++;
                    }
                }
            }
        }
        // DONE：完成任务按 doneTtlSeconds 过期，不维护索引，返回空

        return tasks;
    }

    private String getMemberByTaskId(Long taskId, String action) {
        String idMapKey = keys.idMapKey();
        Object member = redis.opsForHash().get(idMapKey, String.valueOf(taskId));
        if (member == null) {
            log.warn("投影任务缺少 taskId 反查索引, action={}, taskId={}, idMapKey={}",
                    action, taskId, idMapKey);
            return null;
        }
        return member.toString();
    }

    private void ensureTaskIdMemberIndex(Long taskId, String projectionCode, String member) {
        redis.opsForHash().put(keys.idMapKey(), String.valueOf(taskId), projectionCode + ":" + member);
    }

    private ProjectionTask readTaskFromRedis(String taskKey, Long taskId, Long tenantId,
                                              String projectionCode, String aggregateId, Long revision) {
        Map<Object, Object> hash = redis.opsForHash().entries(taskKey);
        if (hash.isEmpty()) {
            return null;
        }

        return ProjectionTask.builder()
                .id(taskId)
                .tenantId(tenantId)
                .projectionCode(projectionCode)
                .aggregateId(aggregateId)
                .requestedVersion(getLong(hash, "requestedVersion"))
                .dirtyScope(getInt(hash, "dirtyScope"))
                .taskRevision(revision)
                .taskStatus(getStatus(hash, "taskStatus"))
                .attemptCount(getInt(hash, "attemptCount"))
                .techAttempts(getInt(hash, "techAttempts"))
                .nextRetryAt(getDateTime(hash, "nextRetryAt"))
                .claimOwner(getString(hash, "claimOwner"))
                .claimUntil(getDateTime(hash, "claimUntil"))
                .leaseToken(getString(hash, "leaseToken"))
                .sourceType(getSourceType(hash, "sourceType"))
                .lastErrorCode(getString(hash, "errorCode"))
                .lastErrorSummary(getString(hash, "errorSummary"))
                .version(getLong(hash, "version"))
                .build();
    }

    private ProjectionTask readTaskFromHash(String taskKey) {
        Map<Object, Object> hash = redis.opsForHash().entries(taskKey);
        if (hash.isEmpty()) {
            return null;
        }

        return ProjectionTask.builder()
                .id(getLong(hash, "id"))
                .tenantId(getLong(hash, "tenantId"))
                .projectionCode(getString(hash, "projectionCode"))
                .aggregateId(getString(hash, "aggregateId"))
                .requestedVersion(getLong(hash, "requestedVersion"))
                .dirtyScope(getInt(hash, "dirtyScope"))
                .taskRevision(getLong(hash, "taskRevision"))
                .taskStatus(getStatus(hash, "taskStatus"))
                .attemptCount(getInt(hash, "attemptCount"))
                .techAttempts(getInt(hash, "techAttempts"))
                .nextRetryAt(getDateTime(hash, "nextRetryAt"))
                .claimOwner(getString(hash, "claimOwner"))
                .claimUntil(getDateTime(hash, "claimUntil"))
                .leaseToken(getString(hash, "leaseToken"))
                .sourceType(getSourceType(hash, "sourceType"))
                .lastErrorCode(getString(hash, "errorCode"))
                .lastErrorSummary(getString(hash, "errorSummary"))
                .version(getLong(hash, "version"))
                .build();
    }

    private ProjectionTask readTaskFromMember(String member, String projectionCode) {
        String[] parts = member.split(":", 2);
        Long tenantId = Long.parseLong(parts[0]);
        String aggregateId = parts[1];
        String taskKey = keys.taskKey(projectionCode, tenantId, aggregateId);
        return readTaskFromHash(taskKey);
    }

    private boolean isReady(ProjectionTask task, LocalDateTime now) {
        if (task == null || task.getTaskStatus() == null) {
            return false;
        }
        if (task.getTaskStatus() == TaskStatus.PENDING) {
            return true;
        }
        if (task.getTaskStatus() == TaskStatus.RETRY_WAIT) {
            LocalDateTime nextRetryAt = task.getNextRetryAt();
            return nextRetryAt != null && !nextRetryAt.isAfter(now);
        }
        return false;
    }

    private String getString(Map<Object, Object> hash, String key) {
        Object value = hash.get(key);
        return value != null ? value.toString() : null;
    }

    private Long getLong(Map<Object, Object> hash, String key) {
        Object value = hash.get(key);
        return value != null ? Long.parseLong(value.toString()) : null;
    }

    private Integer getInt(Map<Object, Object> hash, String key) {
        Object value = hash.get(key);
        return value != null ? Integer.parseInt(value.toString()) : null;
    }

    private TaskStatus getStatus(Map<Object, Object> hash, String key) {
        Object value = hash.get(key);
        return value != null ? TaskStatus.valueOf(value.toString()) : null;
    }

    private SourceType getSourceType(Map<Object, Object> hash, String key) {
        Object value = hash.get(key);
        return value != null ? SourceType.valueOf(value.toString()) : null;
    }

    private LocalDateTime getDateTime(Map<Object, Object> hash, String key) {
        Object value = hash.get(key);
        if (value == null) return null;
        long epoch = Long.parseLong(value.toString());
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epoch), ZoneId.systemDefault());
    }

    private long toEpochMilli(LocalDateTime dateTime) {
        return dateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    /**
     * 解析队列 member，标准格式 {@code tenantId:aggregateId}。
     *
     * <p>tenantId 为纯数字段，按第一个冒号切分，aggregateId 允许包含任意字符（含冒号）。</p>
     *
     * @return [tenantId, aggregateId]，解析失败返回 null（跳过坏数据）
     */
    static String[] parseMember(String member) {
        if (member == null || member.isEmpty()) {
            return null;
        }
        int idx = member.indexOf(':');
        if (idx <= 0 || idx == member.length() - 1) {
            return null;
        }
        String tenantPart = member.substring(0, idx);
        String aggregateId = member.substring(idx + 1);
        try {
            Long.parseLong(tenantPart);
            return new String[]{tenantPart, aggregateId};
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private String abbreviate(String value) {
        if (value == null) return null;
        return value.length() <= MAX_ERROR_SUMMARY_LENGTH ? value : 
                value.substring(0, MAX_ERROR_SUMMARY_LENGTH);
    }
}
