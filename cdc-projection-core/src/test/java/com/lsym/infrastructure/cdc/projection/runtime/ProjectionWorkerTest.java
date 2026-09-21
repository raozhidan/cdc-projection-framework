package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.model.TaskClaim;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link ProjectionWorker} 处理主循环单元测试。
 *
 * <p>Worker 以真实守护线程运行，测试通过 mock 存储与 SPI、控制领取结果与
 * 快照/写入结果，轮询等待异步处理结果。覆盖：快照就绪写读表并完成、
 * 依赖未就绪退避、聚合不存在、快照读取异常重试、写库技术失败重试、
 * 重试耗尽标记失败、死信阈值标记 DEAD、提交去重与构造校验。</p>
 *
 * @author lsym
 */
class ProjectionWorkerTest {

    private static final String PROJECTION_CODE = "order-summary";

    private ProjectionTaskStore taskStore;
    private SnapshotLoader<Object> snapshotLoader;
    private QueryWriter<Object> queryWriter;
    private ProjectionWorkerOptions options;
    private ProjectionWorker worker;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        taskStore = mock(ProjectionTaskStore.class);
        snapshotLoader = mock(SnapshotLoader.class);
        queryWriter = mock(QueryWriter.class);
        options = ProjectionWorkerOptions.builder()
                .pollIntervalMillis(20L)
                .retryBackoffSeconds(0)
                .retryMaxAttempts(1)
                .deadLetterThreshold(2)
                .build();
        worker = new ProjectionWorker(PROJECTION_CODE, "instance-1", "1",
                taskStore, snapshotLoader, queryWriter, null, options);
    }

    @AfterEach
    void tearDown() {
        worker.stop();
        reset(taskStore, snapshotLoader, queryWriter);
    }

    /**
     * 构造一个待处理任务（无技术失败计数）。
     */
    private ProjectionTask task(long id, String aggregateId) {
        return task(id, aggregateId, null);
    }

    /**
     * 构造一个待处理任务，携带存储侧累计的技术失败次数。
     */
    private ProjectionTask task(long id, String aggregateId, Integer techAttempts) {
        return ProjectionTask.builder()
                .id(id)
                .tenantId(42L)
                .projectionCode(PROJECTION_CODE)
                .aggregateId(aggregateId)
                .requestedVersion(5L)
                .taskRevision(1L)
                .techAttempts(techAttempts)
                .build();
    }

    /**
     * 轮询等待条件成立，超时失败。
     */
    private static void awaitTrue(BooleanSupplier condition, long timeoutMillis) {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("等待被中断");
            }
        }
        fail("等待条件在 " + timeoutMillis + "ms 内未成立");
    }

    @Test
    @DisplayName("快照 READY 且写入 applied：完成任务并清理在途")
    void readSnapshotWriteAndComplete() throws Exception {
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(claim, TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new Object())
                        .ownerVersion(5L)
                        .build());
        when(queryWriter.write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt()))
                .thenReturn(ProjectionWriteResult.applied());
        when(taskStore.complete(anyLong(), anyString(), anyString(), anyLong())).thenReturn(true);

        worker.start();
        // 必须等待链路的最终态 complete，而不是中间态 write：
        // write 的桩在返回前置位标志会让主线程在 Worker 走到 tryComplete 之前就被唤醒，造成偶发空验证。
        awaitTrue(() -> {
            try {
                verify(taskStore).complete(eq(1L), eq("token-1"), eq("instance-1"), eq(1L));
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);

        verify(queryWriter).write(eq(42L), eq("A"), any(), eq(5L), eq(1L), eq(1));
    }

    @Test
    @DisplayName("快照 READY 且写入 STALE_REJECTED：仍按完成处理")
    void staleRejectedIsTreatedAsDone() throws Exception {
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(claim, TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new Object())
                        .ownerVersion(5L)
                        .build());
        when(queryWriter.write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt()))
                .thenReturn(ProjectionWriteResult.staleRejected());
        when(taskStore.complete(anyLong(), anyString(), anyString(), anyLong())).thenReturn(true);

        worker.start();
        awaitTrue(() -> {
            try {
                verify(taskStore).complete(eq(1L), anyString(), anyString(), anyLong());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);

        verify(taskStore, never()).markRetry(anyLong(), anyString(), any(), anyString(), anyString());
        verify(taskStore, never()).markTechnicalRetry(anyLong(), anyString(), any(), anyString(), anyString());
    }

    @Test
    @DisplayName("依赖未就绪：按依赖退避 markRetry，不计入失败")
    void dependencyUnresolvedBacksOff() throws Exception {
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(claim, TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.DEPENDENCY_UNRESOLVED)
                        .build());
        when(taskStore.markRetry(anyLong(), anyString(), any(), anyString(), anyString())).thenReturn(true);

        worker.start();
        awaitTrue(() -> {
            try {
                verify(taskStore).markRetry(eq(1L), eq("token-1"), any(), anyString(), anyString());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);

        verify(queryWriter, never()).write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt());
    }

    @Test
    @DisplayName("聚合不存在（NOT_FOUND）：按依赖退避")
    void notFoundBacksOff() throws Exception {
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(claim, TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder().outcome(SnapshotOutcome.NOT_FOUND).build());
        when(taskStore.markRetry(anyLong(), anyString(), any(), anyString(), anyString())).thenReturn(true);

        worker.start();
        awaitTrue(() -> {
            try {
                verify(taskStore).markRetry(eq(1L), eq("token-1"), any(), anyString(), anyString());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);
    }

    @Test
    @DisplayName("快照读取异常：消耗重试预算，重试耗尽标记失败")
    void snapshotLoadExceptionRetriesThenFails() throws Exception {
        // 存储侧计数语义：首次领取 techAttempts=0 → 失败一次后 markTechnicalRetry；
        // 存储递增计数，二次领取 techAttempts=1 → 本次失败后 attempts=2 超过 retryMaxAttempts=1 → markFailed
        TaskClaim firstClaim = TaskClaim.builder()
                .task(task(1L, "A", 0))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        TaskClaim secondClaim = TaskClaim.builder()
                .task(task(1L, "A", 1))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(firstClaim, secondClaim, TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenThrow(new RuntimeException("db down"));
        when(taskStore.markTechnicalRetry(anyLong(), anyString(), any(), anyString(), anyString())).thenReturn(true);
        when(taskStore.markFailed(anyLong(), anyString(), anyString(), anyString())).thenReturn(true);

        worker.start();
        awaitTrue(() -> {
            try {
                verify(taskStore).markFailed(eq(1L), anyString(), anyString(), anyString());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);

        verify(taskStore).markTechnicalRetry(eq(1L), eq("token-1"), any(), anyString(), anyString());
    }

    @Test
    @DisplayName("写库技术失败：按技术错误重试")
    void writeTechnicalFailureRetries() throws Exception {
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(claim, TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new Object())
                        .ownerVersion(5L)
                        .build());
        when(queryWriter.write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt()))
                .thenReturn(ProjectionWriteResult.technicalFailure("WRITE_TIMEOUT"));
        when(taskStore.markTechnicalRetry(anyLong(), anyString(), any(), anyString(), anyString())).thenReturn(true);

        worker.start();
        awaitTrue(() -> {
            try {
                verify(taskStore).markTechnicalRetry(eq(1L), eq("token-1"), any(), eq("WRITE_TIMEOUT"), anyString());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);
    }

    @Test
    @DisplayName("processClaim：外部已领取任务直接进入处理管线")
    void processClaimRunsExistingPipelineWithoutClaimingAgain() {
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new Object())
                        .ownerVersion(5L)
                        .build());
        when(queryWriter.write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt()))
                .thenReturn(ProjectionWriteResult.applied());
        when(taskStore.complete(anyLong(), anyString(), anyString(), anyLong())).thenReturn(true);

        assertTrue(worker.processClaim(claim));

        verify(taskStore, never()).claim(anyString(), anyString(), anyInt(), any(), any());
        verify(taskStore).complete(eq(1L), eq("token-1"), eq("instance-1"), eq(1L));
        verify(queryWriter).write(eq(42L), eq("A"), any(), eq(5L), eq(1L), eq(1));
    }

    @Test
    @DisplayName("submit：只发送唤醒信号，不提前占用处理中的任务标记")
    void submitDoesNotBlockWorkerClaim() throws Exception {
        ProjectionTask task = task(1L, "A");
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(TaskClaim.builder()
                        .task(task)
                        .leaseToken("token-1")
                        .claimedRevision(1L)
                        .build(), TaskClaim.builder().build());
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new Object())
                        .ownerVersion(5L)
                        .build());
        when(queryWriter.write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt()))
                .thenReturn(ProjectionWriteResult.applied());
        when(taskStore.complete(anyLong(), anyString(), anyString(), anyLong())).thenReturn(true);

        assertTrue(worker.submit(task));
        worker.start();

        awaitTrue(() -> {
            try {
                verify(queryWriter).write(eq(42L), eq("A"), any(), eq(5L), eq(1L), eq(1));
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);
    }

    @Test
    @DisplayName("processClaim：完成 CAS 被拒绝时不计完成指标")
    void processClaimDoesNotRecordCompletedWhenCompleteCasFails() {
        AtomicInteger completed = new AtomicInteger();
        CdcProjectionMetrics metrics = new CdcProjectionMetrics((name, tags, amount) -> {
            if (CdcProjectionMetrics.METRIC_COMPLETED.equals(name)) {
                completed.incrementAndGet();
            }
        }, true);
        ProjectionWorker meteredWorker = new ProjectionWorker(PROJECTION_CODE, "instance-1", "1",
                taskStore, snapshotLoader, queryWriter, null, options, metrics);
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenReturn(SnapshotResult.<Object>builder()
                        .outcome(SnapshotOutcome.READY)
                        .snapshot(new Object())
                        .ownerVersion(5L)
                        .build());
        when(queryWriter.write(anyLong(), anyString(), any(), anyLong(), anyLong(), anyInt()))
                .thenReturn(ProjectionWriteResult.applied());
        when(taskStore.complete(anyLong(), anyString(), anyString(), anyLong())).thenReturn(false);

        assertTrue(meteredWorker.processClaim(claim));

        assertEquals(0, completed.get());
        verify(taskStore).complete(eq(1L), eq("token-1"), eq("instance-1"), eq(1L));
    }

    @Test
    @DisplayName("稳定期无任务：循环空闲等待不报错")
    void idleLoopToleratesNoTask() throws Exception {
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(TaskClaim.builder().build());

        worker.start();
        Thread.sleep(200);
        worker.stop();

        verify(taskStore, never()).complete(anyLong(), anyString(), anyString(), anyLong());
    }

    @Test
    @DisplayName("submit：同一任务二次提交返回 true（仅发送唤醒），实际处理阶段负责去重")
    @SuppressWarnings("unchecked")
    void submitDeduplicatesInflightTask() throws Exception {
        ProjectionTask t = task(1L, "A");
        assertTrue(worker.submit(t));
        assertTrue(worker.submit(t));
    }

    @Test
    @DisplayName("repeatableClaim：同一任务反复处理直到成功计数规则正确")
    void repeatedAttemptsCountTowardsFailure() throws Exception {
        // 该场景已在 snapshotLoadExceptionRetriesThenFails 覆盖，此处验证死信阈值分支
        ProjectionWorker failingWorker = new ProjectionWorker(PROJECTION_CODE, "instance-1", "1",
                taskStore, snapshotLoader, queryWriter, null,
                ProjectionWorkerOptions.builder()
                        .pollIntervalMillis(10L)
                        .retryBackoffSeconds(0)
                        .retryMaxAttempts(0)
                        .deadLetterThreshold(0)
                        .build());
        TaskClaim claim = TaskClaim.builder()
                .task(task(1L, "A"))
                .leaseToken("token-1")
                .claimedRevision(1L)
                .build();
        when(taskStore.claim(anyString(), anyString(), anyInt(), any(), any()))
                .thenReturn(claim);
        when(snapshotLoader.load(anyLong(), anyString()))
                .thenThrow(new RuntimeException("db down"));
        when(taskStore.markTechnicalRetry(anyLong(), anyString(), any(), anyString(), anyString())).thenReturn(true);
        when(taskStore.markFailed(anyLong(), anyString(), anyString(), anyString())).thenReturn(true);
        when(taskStore.markDead(anyLong(), anyString())).thenReturn(true);

        failingWorker.start();
        awaitTrue(() -> {
            try {
                verify(taskStore).markDead(eq(1L), anyString());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 5000);
        failingWorker.stop();
    }

    @Test
    @DisplayName("构造校验：必填依赖为空抛 IllegalArgumentException")
    void constructorRejectsNullDependencies() {
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionWorker(null, "owner", "1", taskStore, snapshotLoader, queryWriter, null, options));
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionWorker(PROJECTION_CODE, "  ", "1", taskStore, snapshotLoader, queryWriter, null, options));
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionWorker(PROJECTION_CODE, "owner", "1", null, snapshotLoader, queryWriter, null, options));
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionWorker(PROJECTION_CODE, "owner", "1", taskStore, null, queryWriter, null, options));
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionWorker(PROJECTION_CODE, "owner", "1", taskStore, snapshotLoader, null, null, options));
    }
}
