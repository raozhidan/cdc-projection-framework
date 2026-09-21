package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionNotifier;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link ProjectionRegistrar} 跨实例通知与快照写入测试。
 *
 * <p>覆盖：登记成功后写 snapshot + 发 notifier；DELETE/空 afterImage 不写 snapshot；
 * 登记失败不写 snapshot/notifier；旧构造器默认注入 NOOP；notifier 为 null 拒绝构造。</p>
 *
 * @author lsym
 */
class ProjectionRegistrarNotifierTest {

    private CdcRouteEngine routeEngine;
    private ProjectionTaskStore taskStore;
    private ProjectionTrigger trigger;
    private ProjectionNotifier notifier;
    private SnapshotEventStore snapshotStore;
    private CdcProjectionMetrics metrics;
    private ProjectionRegistrar registrar;

    @BeforeEach
    void setUp() {
        routeEngine = mock(CdcRouteEngine.class);
        taskStore = mock(ProjectionTaskStore.class);
        trigger = mock(ProjectionTrigger.class);
        notifier = mock(ProjectionNotifier.class);
        snapshotStore = mock(SnapshotEventStore.class);
        metrics = mock(CdcProjectionMetrics.class);
        registrar = new ProjectionRegistrar(routeEngine, taskStore, trigger,
                notifier, snapshotStore, metrics);
    }

    @AfterEach
    void tearDown() {
        reset(routeEngine, taskStore, trigger, notifier, snapshotStore, metrics);
    }

    private ProjectionRegister register(String aggregateId, long version, String code) {
        return ProjectionRegister.builder()
                .tenantId(42L)
                .projectionCode(code)
                .aggregateId(aggregateId)
                .requestedVersion(version)
                .dirtyScope(DirtyScope.SCOPE_ALL)
                .sourceType(SourceType.CDC)
                .build();
    }

    private CdcRowChangeEvent event(Map<String, Object> afterImage, ChangeType type) {
        return CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(type)
                .afterImage(afterImage)
                .build();
    }

    @Test
    @DisplayName("登记成功：写 snapshot + 发 notifier + 触发本进程 trigger")
    void successWritesSnapshotAndNotifies() {
        when(routeEngine.route(any())).thenReturn(List.of(register("ORD-1", 1L, "order")));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());
        Map<String, Object> after = new HashMap<>();
        after.put("order_id", 1L);
        after.put("status", "PAID");

        assertEquals(1, registrar.register(event(after, ChangeType.UPDATE)));

        verify(snapshotStore).putContext(eq("order"), eq(42L), eq("ORD-1"),
                eq("oms_order"), eq("UPDATE"), eq(after));
        verify(notifier).notifyReady("order", 42L, "ORD-1");
        verify(trigger).triggerScan("order");
    }

    @Test
    @DisplayName("UPDATE 但 afterImage 为空：不写 snapshot 仍发 notifier 触发扫描")
    void emptyAfterImageSkipsSnapshotButNotifies() {
        when(routeEngine.route(any())).thenReturn(List.of(register("ORD-1", 1L, "order")));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());

        assertEquals(1, registrar.register(event(new HashMap<>(), ChangeType.UPDATE)));

        verify(snapshotStore, never()).putContext(any(), any(), any(), any(), any(), any());
        verify(notifier).notifyReady("order", 42L, "ORD-1");
    }

    @Test
    @DisplayName("DELETE 事件 afterImage 为 null：不写 snapshot 仍发 notifier")
    void deleteNullAfterImageSkipsSnapshot() {
        when(routeEngine.route(any())).thenReturn(List.of(register("ORD-1", 1L, "order")));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());

        assertEquals(1, registrar.register(event(null, ChangeType.DELETE)));

        verify(snapshotStore, never()).putContext(any(), any(), any(), any(), any(), any());
        verify(notifier).notifyReady("order", 42L, "ORD-1");
    }

    @Test
    @DisplayName("登记失败：不写 snapshot、不发 notifier、不触发 trigger")
    void failedRegistrationDoesNotSnapshotOrNotify() {
        when(routeEngine.route(any())).thenReturn(List.of(register("ORD-1", 1L, "order")));
        when(taskStore.registerOrUpdate(any(), any())).thenThrow(new RuntimeException("db down"));
        Map<String, Object> after = new HashMap<>();
        after.put("order_id", 1L);

        assertThrows(CdcProjectionRegisterException.class,
                () -> registrar.register(event(after, ChangeType.UPDATE)));

        verify(snapshotStore, never()).putContext(any(), any(), any(), any(), any(), any());
        verify(notifier, never()).notifyReady(any(), any(), any());
        verify(trigger, never()).triggerScan(any());
    }

    @Test
    @DisplayName("多投影命中：每个成功投影各写一次 snapshot/notifier")
    void multipleProjectionsEachNotified() {
        when(routeEngine.route(any())).thenReturn(List.of(
                register("ORD-1", 1L, "order"),
                register("ORD-1", 1L, "order-line")));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());
        Map<String, Object> after = new HashMap<>();
        after.put("order_id", 1L);

        assertEquals(2, registrar.register(event(after, ChangeType.UPDATE)));

        verify(snapshotStore).putContext("order", 42L, "ORD-1", "oms_order", "UPDATE", after);
        verify(snapshotStore).putContext("order-line", 42L, "ORD-1", "oms_order", "UPDATE", after);
        verify(notifier).notifyReady("order", 42L, "ORD-1");
        verify(notifier).notifyReady("order-line", 42L, "ORD-1");
    }

    @Test
    @DisplayName("snapshot.putContext 抛异常：不影响 notifier 与登记结果（降级回源）")
    void snapshotPutFailureDoesNotFailRegistration() {
        when(routeEngine.route(any())).thenReturn(List.of(register("ORD-1", 1L, "order")));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());
        // 注意：RedisSnapshotEventStore 内部吞异常，但 Registrar 也对 putContext 做了 try-catch 兜底。
        // 这里直接让 mock 抛异常验证 Registrar 层的防御。
        org.mockito.Mockito.doThrow(new RuntimeException("redis down"))
                .when(snapshotStore).putContext(any(), any(), any(), any(), any(), any());
        Map<String, Object> after = new HashMap<>();
        after.put("order_id", 1L);

        assertEquals(1, registrar.register(event(after, ChangeType.UPDATE)));

        verify(notifier).notifyReady("order", 42L, "ORD-1");
        verify(trigger).triggerScan("order");
    }

    @Test
    @DisplayName("旧构造器：默认注入 NOOP，notifier/snapshot 不被调用")
    void legacyConstructorUsesNoop() {
        ProjectionRegistrar legacy = new ProjectionRegistrar(routeEngine, taskStore, trigger, metrics);
        when(routeEngine.route(any())).thenReturn(List.of(register("ORD-1", 1L, "order")));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());
        Map<String, Object> after = new HashMap<>();
        after.put("order_id", 1L);

        assertEquals(1, legacy.register(event(after, ChangeType.UPDATE)));
        // 旧构造器路径不与 mock notifier/snapshotStore 关联，无法直接 verify NOOP。
        // 主要验证不抛异常、trigger 仍被调用。
        verify(trigger).triggerScan("order");
    }

    @Test
    @DisplayName("构造校验：notifier 或 snapshotStore 为 null 抛 IllegalArgumentException")
    void constructorRejectsNullNotifierOrSnapshotStore() {
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionRegistrar(routeEngine, taskStore, trigger,
                        null, snapshotStore, metrics));
        assertThrows(IllegalArgumentException.class,
                () -> new ProjectionRegistrar(routeEngine, taskStore, trigger,
                        notifier, null, metrics));
    }

    @Test
    @DisplayName("NOOP SnapshotEventStore：put/get/remove 无副作用")
    void noopSnapshotEventStoreIsSafe() {
        SnapshotEventStore noop = SnapshotEventStore.NOOP;
        Map<String, Object> after = new HashMap<>();
        after.put("a", 1);
        noop.put("order", 42L, "ORD-1", after);
        var got = noop.get("order", 42L, "ORD-1");
        noop.remove("order", 42L, "ORD-1");
        // NOOP get 应返回 null
        org.junit.jupiter.api.Assertions.assertNull(got);
    }
}
