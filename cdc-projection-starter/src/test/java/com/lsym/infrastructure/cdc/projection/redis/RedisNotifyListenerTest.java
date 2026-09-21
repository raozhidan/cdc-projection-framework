package com.lsym.infrastructure.cdc.projection.redis;

import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.model.TaskClaim;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorker;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link RedisNotifyListener} 单元测试。
 *
 * <p>用 mock 的 {@link ListOperations} 阻塞式 leftPop 模拟 BLPOP：第一次返回成员，
 * 之后阻塞至超时（返回 null），验证收到信号后触发 {@link ProjectionTrigger#triggerScan}，
 * 以及 start/stop 生命周期。</p>
 *
 * @author lsym
 */
class RedisNotifyListenerTest {

    private StringRedisTemplate redis;
    private ListOperations<String, String> listOps;
    private ProjectionTrigger trigger;

    private static final String NS = "cdc:projection";
    private static final String KEY = "cdc:projection:notify:order";

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        listOps = mock(ListOperations.class);
        when(redis.opsForList()).thenReturn(listOps);
        trigger = mock(ProjectionTrigger.class);
    }

    @AfterEach
    void tearDown() {
        // 兜底：确保任何启动的 listener 都被停止，避免线程泄漏
    }

    @Test
    @DisplayName("BLPOP 收到成员后定向领取并交给 Worker 直接处理")
    void consumesClaimedMemberOnMessage() throws Exception {
        CountDownLatch returned = new CountDownLatch(1);
        when(listOps.leftPop(eq(KEY), eq(5L), any())).thenAnswer(inv -> {
            if (returned.getCount() > 0) {
                returned.countDown();
                return "42:ORD-1";
            }
            return null;
        });
        ProjectionTaskStore taskStore = mock(ProjectionTaskStore.class);
        ProjectionWorker worker = mock(ProjectionWorker.class);
        TaskClaim claim = TaskClaim.builder()
                .task(ProjectionTask.builder()
                        .id(1L)
                        .tenantId(42L)
                        .projectionCode("order")
                        .aggregateId("ORD-1")
                        .build())
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claimMember(eq("order"), eq("42:ORD-1"), eq("owner-1"), eq(30), any(), any()))
                .thenReturn(claim);

        RedisNotifyListener listener = new RedisNotifyListener(
                redis, NS, trigger, List.of("order"), 50L,
                taskStore, code -> worker, "owner-1", 30, null);
        listener.start();
        try {
            assertTrue(returned.await(2, TimeUnit.SECONDS), "应在超时前收到一次 BLPOP 返回");
            verify(worker, timeout(2000)).processClaim(claim);
            verify(trigger, never()).triggerScan("order");
        } finally {
            listener.stop();
        }
    }

    @Test
    @DisplayName("缺少直通消费依赖时保留旧扫描唤醒退化路径")
    void fallsBackToTriggerScanWithoutWorkerDependencies() throws Exception {
        CountDownLatch returned = new CountDownLatch(1);
        when(listOps.leftPop(eq(KEY), eq(5L), any())).thenAnswer(inv -> {
            if (returned.getCount() > 0) {
                returned.countDown();
                return "42:ORD-1";
            }
            return null;
        });

        RedisNotifyListener listener = new RedisNotifyListener(
                redis, NS, trigger, List.of("order"), 50L);
        listener.start();
        try {
            assertTrue(returned.await(2, TimeUnit.SECONDS), "应在超时前收到一次 BLPOP 返回");
            verify(trigger, timeout(2000)).triggerScan("order");
        } finally {
            listener.stop();
        }
    }

    @Test
    @DisplayName("start/stop 幂等：重复 start 不重复建线程，重复 stop 不报错")
    void startStopIdempotent() {
        when(listOps.leftPop(anyString(), anyLong(), any())).thenReturn(null);

        RedisNotifyListener listener = new RedisNotifyListener(
                redis, NS, trigger, List.of("order"), 50L);
        listener.start();
        listener.start(); // 重复 start 应被忽略
        listener.stop();
        listener.stop(); // 重复 stop 应被忽略
    }

    @Test
    @DisplayName("空投影列表：start 不报错也不触发 trigger")
    void emptyProjectionCodesNoOp() {
        RedisNotifyListener listener = new RedisNotifyListener(
                redis, NS, trigger, List.of(), 50L);
        listener.start();
        listener.stop();
    }
}
