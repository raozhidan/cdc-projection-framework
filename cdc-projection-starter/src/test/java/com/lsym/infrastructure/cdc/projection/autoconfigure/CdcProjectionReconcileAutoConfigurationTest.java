package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.model.ReconcileBatch;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionTaskReplayer;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionBound;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileCandidateProvider;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileChecker;
import com.lsym.infrastructure.cdc.projection.worker.CdcProjectionReconcileLifecycle;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * CDC 投影对账自愈自动装配契约测试。
 *
 * <p>覆盖：重放器始终注册、缺候选/检查 SPI 时不装配扫描器、
 * 按 {@link ProjectionBound} 精确路由、无匹配投影时跳过、
 * 多个未绑定候选视为配置错误快速失败。</p>
 *
 * @author lsym
 */
class CdcProjectionReconcileAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(CdcProjectionReconcileAutoConfiguration.class))
            .withPropertyValues("lsym.cdc.projection.reconcile.initial-delay-millis=3600000");

    /**
     * 提供任务存储基线，满足自动配置的 {@code @ConditionalOnBean} 条件。
     */
    private ApplicationContextRunner withTaskStore() {
        return runner.withBean(ProjectionTaskStore.class, () -> mock(ProjectionTaskStore.class));
    }

    /**
     * 构造指定编码的投影描述符。
     */
    private static ProjectionDescriptor descriptor(String projectionCode) {
        ProjectionDescriptor descriptor = mock(ProjectionDescriptor.class);
        when(descriptor.projectionCode()).thenReturn(projectionCode);
        return descriptor;
    }

    @Test
    @DisplayName("提供任务存储即注册重放器，即使没有任何对账 SPI")
    void replayerRegisteredWithoutReconcileSpi() {
        withTaskStore().run(ctx -> {
            assertFalse(ctx.getStartupFailure() != null,
                    () -> "装配不应失败: " + ctx.getStartupFailure());
            assertTrue(ctx.containsBean("projectionTaskReplayer"));
            assertNotNull(ctx.getBean(ProjectionTaskReplayer.class));
        });
    }

    @Test
    @DisplayName("缺少候选提供者或检查器：不装配扫描器且不产生任何副作用")
    void noScannerWithoutProviders() {
        withTaskStore()
                .withBean(ProjectionDescriptor.class, () -> descriptor("order-summary"))
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null);
                    CdcProjectionReconcileLifecycle lifecycle =
                            ctx.getBean(CdcProjectionReconcileLifecycle.class);
                    assertEquals(0, lifecycle.size());
                });
    }

    @Test
    @DisplayName("投影绑定的候选提供者 + 未绑定的检查器：为该投影装配一个扫描器")
    void scannerRegisteredForBoundProvider() {
        withTaskStore()
                .withBean(ProjectionDescriptor.class, () -> descriptor("order-summary"))
                .withBean("provider", ReconcileCandidateProvider.class, () -> new BoundProvider("order-summary"))
                .withBean(ReconcileChecker.class, PlainChecker::new)
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "装配不应失败: " + ctx.getStartupFailure());
                    CdcProjectionReconcileLifecycle lifecycle =
                            ctx.getBean(CdcProjectionReconcileLifecycle.class);
                    assertEquals(1, lifecycle.size());
                });
    }

    @Test
    @DisplayName("候选提供者绑定的编码与本投影不符且无未绑定候选：跳过该投影")
    void scannerSkippedWhenNoMatchedProvider() {
        withTaskStore()
                .withBean(ProjectionDescriptor.class, () -> descriptor("order-summary"))
                .withBean("provider", ReconcileCandidateProvider.class, () -> new BoundProvider("other-projection"))
                .withBean(ReconcileChecker.class, PlainChecker::new)
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null);
                    assertEquals(0, ctx.getBean(CdcProjectionReconcileLifecycle.class).size());
                });
    }

    @Test
    @DisplayName("存在多个未绑定的候选提供者：视为配置错误快速失败")
    void ambiguousUnboundProviderFailsFast() {
        withTaskStore()
                .withBean(ProjectionDescriptor.class, () -> descriptor("order-summary"))
                .withBean("providerA", ReconcileCandidateProvider.class, PlainProvider::new)
                .withBean("providerB", ReconcileCandidateProvider.class, PlainProvider::new)
                .withBean(ReconcileChecker.class, PlainChecker::new)
                .run(ctx -> {
                    assertTrue(ctx.getStartupFailure() != null, "多候选必须快速失败");
                    assertTrue(rootMessage(ctx.getStartupFailure()).contains("ProjectionBound"),
                            () -> "失败信息应给出绑定指引: " + ctx.getStartupFailure());
                });
    }

    @Test
    @DisplayName("对账总开关关闭：不装配扫描器与重放器")
    void reconcileDisabledSkipsAssembly() {
        withTaskStore()
                .withPropertyValues("lsym.cdc.projection.reconcile.enabled=false")
                .withBean(ProjectionDescriptor.class, () -> descriptor("order-summary"))
                .withBean("provider", ReconcileCandidateProvider.class, () -> new BoundProvider("order-summary"))
                .withBean(ReconcileChecker.class, PlainChecker::new)
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null);
                    assertFalse(ctx.containsBean("cdcProjectionReconcileLifecycle"));
                });
    }

    /**
     * 提取启动失败的根因消息。
     */
    private static String rootMessage(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return String.valueOf(current.getMessage());
    }

    /**
     * 绑定到指定投影编码的候选提供者。
     */
    private static final class BoundProvider implements ReconcileCandidateProvider, ProjectionBound {

        private final String projectionCode;

        private BoundProvider(String projectionCode) {
            this.projectionCode = projectionCode;
        }

        @Override
        public String getProjectionCode() {
            return projectionCode;
        }

        @Override
        public ReconcileBatch fetch(String projectionCode, String cursor, int limit) {
            return ReconcileBatch.empty();
        }
    }

    /**
     * 未绑定的候选提供者。
     */
    private static final class PlainProvider implements ReconcileCandidateProvider {

        @Override
        public ReconcileBatch fetch(String projectionCode, String cursor, int limit) {
            return ReconcileBatch.empty();
        }
    }

    /**
     * 未绑定的差异检查器。
     */
    private static final class PlainChecker implements ReconcileChecker {

        @Override
        public String checkDiff(Long tenantId, String aggregateId) {
            return null;
        }
    }
}
