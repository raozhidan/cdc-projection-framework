package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link ProjectionRegistrar} 登记器单元测试。
 *
 * <p>覆盖：正常登记、空事件/无命中短路、单投影存储异常重试与放弃、
 * 部分成功只对成功投影触发扫描、触发扫描异常不影响登记结果。</p>
 *
 * @author lsym
 */
class ProjectionRegistrarTest {

    private CdcRouteEngine routeEngine;
    private ProjectionTaskStore taskStore;
    private ProjectionTrigger trigger;
    private CdcProjectionMetrics metrics;
    private ProjectionRegistrar registrar;

    @BeforeEach
    void setUp() {
        routeEngine = mock(CdcRouteEngine.class);
        taskStore = mock(ProjectionTaskStore.class);
        trigger = mock(ProjectionTrigger.class);
        metrics = mock(CdcProjectionMetrics.class);
        registrar = new ProjectionRegistrar(routeEngine, taskStore, trigger, metrics);
    }

    @AfterEach
    void tearDown() {
        reset(routeEngine, taskStore, trigger, metrics);
    }

    /**
     * 构造一条命中 order-summary 的登记入参。
     */
    private ProjectionRegister register(String aggregateId, long version) {
        return ProjectionRegister.builder()
                .tenantId(42L)
                .projectionCode("order-summary")
                .aggregateId(aggregateId)
                .requestedVersion(version)
                .dirtyScope(com.lsym.infrastructure.cdc.projection.model.DirtyScope.SCOPE_ALL)
                .sourceType(SourceType.CDC)
                .build();
    }

    /**
     * 构造一条行变更事件（路由结果由 mock 控制，事件本身仅作入参）。
     */
    private CdcRowChangeEvent event() {
        Map<String, Object> afterImage = new HashMap<>();
        afterImage.put("order_id", 1L);
        return CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.UPDATE)
                .afterImage(afterImage)
                .build();
    }

    @Test
    @DisplayName("正常登记：逐条落库、计数 registered、触发扫描")
    void registersAndTriggersScan() {
        when(routeEngine.route(any())).thenReturn(List.of(
                register("A", 1L),
                register("B", 2L)));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());

        int succeeded = registrar.register(event());

        assertEquals(2, succeeded);
        verify(taskStore, times(2)).registerOrUpdate(any(), any());
        verify(metrics, times(2)).registered("order-summary");
        verify(trigger).triggerScan("order-summary");
    }

    @Test
    @DisplayName("null 事件：委托引擎判空返回 0，不落库不触发扫描")
    void nullEventReturnsZero() {
        when(routeEngine.route(any())).thenReturn(List.of());

        assertEquals(0, registrar.register(null));
        verify(routeEngine).route(null);
        verify(taskStore, never()).registerOrUpdate(any(), any());
        verify(trigger, never()).triggerScan(any());
    }

    @Test
    @DisplayName("无路由命中：返回 0 不触发扫描")
    void noRoutesHitsReturnsZero() {
        when(routeEngine.route(any())).thenReturn(List.of());
        assertEquals(0, registrar.register(event()));
        verify(taskStore, never()).registerOrUpdate(any(), any());
        verify(trigger, never()).triggerScan(any());
    }

    @Test
    @DisplayName("登记异常：重试耗尽上抛由消费端重投（不再静默丢弃）并计数 dropped/failed")
    void storeErrorRetriesThenGivesUp() {
        when(routeEngine.route(any())).thenReturn(List.of(register("A", 1L)));
        when(taskStore.registerOrUpdate(any(), any())).thenThrow(new RuntimeException("db down"));

        org.junit.jupiter.api.Assertions.assertThrows(CdcProjectionRegisterException.class,
                () -> registrar.register(event()));

        verify(taskStore, times(3)).registerOrUpdate(any(), any());
        verify(metrics).dropped("store-error");
        verify(metrics).failed("order-summary");
        verify(trigger, never()).triggerScan(any());
    }

    @Test
    @DisplayName("maxRegistrationAttempts=1 时异常只尝试一次即上抛")
    void singleAttemptOnError() {
        ProjectionRegistrationOptions options = ProjectionRegistrationOptions.builder()
                .maxRegistrationAttempts(1)
                .build();
        ProjectionRegistrar oneAttemptRegistrar =
                new ProjectionRegistrar(routeEngine, taskStore, trigger, metrics, options);
        when(routeEngine.route(any())).thenReturn(List.of(register("A", 1L)));
        when(taskStore.registerOrUpdate(any(), any())).thenThrow(new RuntimeException("db down"));

        org.junit.jupiter.api.Assertions.assertThrows(CdcProjectionRegisterException.class,
                () -> oneAttemptRegistrar.register(event()));
        verify(taskStore, times(1)).registerOrUpdate(any(), any());
    }

    @Test
    @DisplayName("部分成功：成功投影仍通知与触发扫描，失败投影最后统一上抛供重投")
    void partialSuccessTriggersOnlySucceededProjection() {
        ProjectionRegister ok = register("A", 1L);
        ProjectionRegister bad = ProjectionRegister.builder()
                .tenantId(42L)
                .projectionCode("line-projection")
                .aggregateId("B")
                .requestedVersion(1L)
                .sourceType(SourceType.CDC)
                .build();
        when(routeEngine.route(any())).thenReturn(List.of(ok, bad));
        when(taskStore.registerOrUpdate(registerWithCode("order-summary"), any()))
                .thenReturn(ProjectionTask.builder().build());
        when(taskStore.registerOrUpdate(registerWithCode("line-projection"), any()))
                .thenThrow(new RuntimeException("db down"));

        org.junit.jupiter.api.Assertions.assertThrows(CdcProjectionRegisterException.class,
                () -> registrar.register(event()));

        verify(trigger).triggerScan("order-summary");
        verify(trigger, never()).triggerScan("line-projection");
    }

    @Test
    @DisplayName("trigger 为空：跳过提速信号仍正常登记")
    void nullTriggerSkipsScanSignal() {
        ProjectionRegistrar noTrigger = new ProjectionRegistrar(routeEngine, taskStore, null, metrics);
        when(routeEngine.route(any())).thenReturn(List.of(register("A", 1L)));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());

        assertEquals(1, noTrigger.register(event()));
    }

    @Test
    @DisplayName("trigger 异常：只告警不影响登记结果")
    void triggerExceptionDoesNotFailRegistration() {
        when(routeEngine.route(any())).thenReturn(List.of(register("A", 1L)));
        when(taskStore.registerOrUpdate(any(), any())).thenReturn(ProjectionTask.builder().build());
        doThrow(new RuntimeException("trigger down")).when(trigger).triggerScan(any());

        assertEquals(1, registrar.register(event()));
    }

    @Test
    @DisplayName("构造校验：routeEngine 或 taskStore 为空抛 IllegalArgumentException")
    void constructorRejectsNullDependencies() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ProjectionRegistrar(null, taskStore, trigger, metrics));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ProjectionRegistrar(routeEngine, null, trigger, metrics));
    }

    private ProjectionRegister registerWithCode(String code) {
        return org.mockito.ArgumentMatchers.argThat(r ->
                r != null && code.equals(r.getProjectionCode()));
    }
}