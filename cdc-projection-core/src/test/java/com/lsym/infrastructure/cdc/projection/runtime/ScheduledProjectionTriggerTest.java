package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link ScheduledProjectionTrigger} 保底周期扫描单元测试。
 *
 * <p>Trigger 以真实调度线程运行，测试通过 mock 存储与 Worker，轮询等待
 * 周期扫描将可领取任务交给 Worker。覆盖：周期扫描提交任务、无任务不提交、
 * 触发唤醒、构造校验。</p>
 *
 * @author lsym
 */
class ScheduledProjectionTriggerTest {

    private ProjectionTaskStore taskStore;
    private ProjectionWorker worker;
    private ProjectionWorkerOptions options;
    private ScheduledProjectionTrigger trigger;

    @BeforeEach
    void setUp() {
        taskStore = mock(ProjectionTaskStore.class);
        worker = mock(ProjectionWorker.class);
        options = ProjectionWorkerOptions.builder()
                .scanIntervalMillis(20L)
                .scanLimit(10)
                .build();
        when(worker.getProjectionCode()).thenReturn("order-summary");
        when(worker.getOptions()).thenReturn(options);
        trigger = new ScheduledProjectionTrigger(taskStore, worker, options);
    }

    @AfterEach
    void tearDown() {
        trigger.stop();
        reset(taskStore, worker);
    }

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
    @DisplayName("周期扫描：可领取任务交给 Worker 处理")
    void periodicScanSubmitsTasks() throws Exception {
        ProjectionTask t = ProjectionTask.builder()
                .id(1L)
                .tenantId(42L)
                .projectionCode("order-summary")
                .aggregateId("A")
                .build();
        // 只在首轮扫描返回任务，后续返回空列表：
        // scanIntervalMillis=20 时调度器会扫描数百次，若每轮都返回同一任务，
        // submit 会被调用多次，times(1) 只在极短窗口内成立，断言必然偶发失败。
        when(taskStore.scanReady(anyString(), anyInt(), any()))
                .thenReturn(List.of(t), List.of());
        when(worker.submit(any())).thenReturn(true);

        trigger.start();
        awaitTrue(() -> {
            try {
                verify(worker, times(1)).submit(org.mockito.ArgumentMatchers.argThat(arg -> arg != null && arg.getId() == 1L));
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 15000);
    }

    @Test
    @DisplayName("周期扫描：无任务不打扰 Worker")
    void periodicScanNoTaskSkipsSubmit() throws Exception {
        when(taskStore.scanReady(anyString(), anyInt(), any())).thenReturn(List.of());

        trigger.start();
        Thread.sleep(100);
        trigger.stop();

        verify(worker, never()).submit(any());
    }

    @Test
    @DisplayName("保底扫描异常：只告警不中断调度线程")
    void scanExceptionTolerated() throws Exception {
        ProjectionTask t = ProjectionTask.builder()
                .id(1L)
                .tenantId(42L)
                .projectionCode("order-summary")
                .aggregateId("A")
                .build();
        // 第一次扫描抛异常（被 scanOnce 捕获告警），后续返回任务证明调度未中断
        // 首轮抛异常（被 scanOnce 捕获告警），次轮返回任务证明调度未中断，
        // 其后返回空列表以保证 times(1) 断言确定性成立。
        when(taskStore.scanReady(anyString(), anyInt(), any()))
                .thenThrow(new RuntimeException("db down"))
                .thenReturn(List.of(t), List.of());
        when(worker.submit(any())).thenReturn(true);

        trigger.start();
        awaitTrue(() -> {
            try {
                verify(worker, times(1)).submit(any());
                return true;
            } catch (AssertionError e) {
                return false;
            }
        }, 15000);
        trigger.stop();
    }

    @Test
    @DisplayName("triggerScan：直接唤醒目标 Worker")
    void triggerScanWakesWorker() {
        trigger.triggerScan("order-summary");
        verify(worker).wakeup();
    }

    @Test
    @DisplayName("构造校验：taskStore 或 worker 为空抛 IllegalArgumentException")
    void constructorRejectsNullDependencies() {
        assertThrows(IllegalArgumentException.class,
                () -> new ScheduledProjectionTrigger(null, worker, options));
        assertThrows(IllegalArgumentException.class,
                () -> new ScheduledProjectionTrigger(taskStore, null, options));
    }
}