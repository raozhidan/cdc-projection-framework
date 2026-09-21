package com.lsym.infrastructure.cdc.projection.redis;

import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.model.TaskClaim;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorker;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.QueryTimeoutException;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * Redis List 跨实例通知监听器。
 *
 * <p>每个投影启动一个守护线程，对 {@code notify:{projection}} 执行 {@code BLPOP}。
 * 收到成员后由当前实例直接定向领取并驱动 Worker 处理；只有 Worker 不可用时才退化为本地扫描唤醒。</p>
 *
 * <p>Redis 不可用时循环重试（间隔由 {@link #retryBackoffMillis} 控制），
 * 周期保底扫描保证最终一致性。</p>
 *
 * @author lsym
 */
@Slf4j
public class RedisNotifyListener {

    private static final long BLOCK_TIMEOUT_SECONDS = 5;

    private final StringRedisTemplate redis;
    private final RedisProjectionKeys keys;
    private final ProjectionTrigger trigger;
    private final List<String> projectionCodes;
    private final long retryBackoffMillis;
    private final ProjectionTaskStore taskStore;
    private final Function<String, ProjectionWorker> workerResolver;
    private final String claimOwner;
    private final int leaseSeconds;
    private final RebuildInflightProvider rebuildInflight;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final List<Thread> threads = new ArrayList<>();

    public RedisNotifyListener(StringRedisTemplate redis,
                                String namespace,
                                ProjectionTrigger trigger,
                                List<String> projectionCodes,
                                long retryBackoffMillis) {
        this(redis, namespace, trigger, projectionCodes, retryBackoffMillis,
                null, code -> null, null, 0, null);
    }

    public RedisNotifyListener(StringRedisTemplate redis,
                                String namespace,
                                ProjectionTrigger trigger,
                                List<String> projectionCodes,
                                long retryBackoffMillis,
                                ProjectionTaskStore taskStore,
                                Function<String, ProjectionWorker> workerResolver,
                                String claimOwner,
                                int leaseSeconds,
                                RebuildInflightProvider rebuildInflight) {
        if (redis == null) {
            throw new IllegalArgumentException("StringRedisTemplate 不能为空");
        }
        if (trigger == null) {
            throw new IllegalArgumentException("ProjectionTrigger 不能为空");
        }
        this.redis = redis;
        this.keys = new RedisProjectionKeys(namespace);
        this.trigger = trigger;
        this.projectionCodes = projectionCodes == null ? List.of() : List.copyOf(projectionCodes);
        this.retryBackoffMillis = retryBackoffMillis <= 0 ? 1000L : retryBackoffMillis;
        this.taskStore = taskStore;
        this.workerResolver = workerResolver == null ? code -> null : workerResolver;
        this.claimOwner = claimOwner;
        this.leaseSeconds = leaseSeconds;
        this.rebuildInflight = rebuildInflight;
    }

    public synchronized void start() {
        if (running.get()) {
            return;
        }
        running.set(true);
        for (String code : projectionCodes) {
            Thread t = new Thread(() -> loop(code),
                    "cdc-notify-" + code);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        log.info( "CDC 投影 Redis 通知监听器启动, 投影数={}", projectionCodes.size());
    }

    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        for (Thread t : threads) {
            t.interrupt();
        }
        threads.clear();
    }

    private void loop(String projectionCode) {
        String notifyKey = keys.notifyKey(projectionCode);
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                String member = redis.opsForList().leftPop(notifyKey,
                        BLOCK_TIMEOUT_SECONDS, java.util.concurrent.TimeUnit.SECONDS);
                if (member != null) {
                    consumeMember(projectionCode, member);
                }
            } catch (QueryTimeoutException e) {
                // BLPOP 超时是正常事件，继续下一轮
            } catch (RuntimeException e) {
                log.warn( "Redis 通知监听异常将重试, projectionCode={}, 异常={}",
                        projectionCode, e.getMessage());
                if (!sleepBeforeRetry()) {
                    return;
                }
            }
        }
    }

    private void consumeMember(String projectionCode, String member) {
        ProjectionWorker worker = workerResolver.apply(projectionCode);
        if (taskStore == null || worker == null || claimOwner == null || leaseSeconds <= 0) {
            trigger.triggerScan(projectionCode);
            return;
        }
        if (RedisProjectionTaskStore.parseMember(member) == null) {
            log.warn( "丢弃格式非法的 Redis 投影通知, projectionCode={}, member={}",
                    projectionCode, member);
            return;
        }
        TaskClaim claim = taskStore.claimMember(projectionCode, member, claimOwner,
                leaseSeconds, LocalDateTime.now(), rebuildInflight);
        ProjectionTask task = claim == null ? null : claim.task().orElse(null);
        if (task == null) {
            return;
        }
        try {
            worker.processClaim(claim);
        } catch (RuntimeException e) {
            log.error("Redis 投影通知协作消费异常, projectionCode={}, taskId={}",
                              projectionCode,
                              task.getId(),
                              e);
        }
    }

    private boolean sleepBeforeRetry() {
        try {
            Thread.sleep(retryBackoffMillis);
            return true;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
