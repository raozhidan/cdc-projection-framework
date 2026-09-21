package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.redis.RedisProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRouteRegistry;
import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import com.lsym.infrastructure.cdc.projection.worker.CdcProjectionWorkerLifecycle;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * CDC 投影自动装配契约测试。
 *
 * <p>覆盖：总开关关闭后全部装配退出、缺任务存储时快速失败并给出修复指引、
 * 自定义 ProjectionTaskStore 的优雅降级、提供 StringRedisTemplate 或仅提供
 * RedisConnectionFactory 时默认 Redis 任务存储注册、通知生命周期不抢先触发原生缺参错误。</p>
 *
 * @author lsym
 */
class CdcProjectionAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    CdcProjectionRedisAutoConfiguration.class,
                    CdcProjectionAutoConfiguration.class));

    /**
     * 提供路由索引与数据源解析 Bean，绕开 YAML 映射合成与 DataSource 依赖，聚焦装配开关本身。
     *
     * <p>无 DataSource Bean 时 {@code cdcProjectionDataSourceResolver} 不创建，
     * {@code cdcProjectionQueryDataSourceResolver} 会因依赖缺失在到达被测逻辑前失败，
     * 因此基线必须显式提供 DataSourceResolver。</p>
     */
    private ApplicationContextRunner withBaselineBeans() {
        return runner.withBean("cdcProjectionRouteRegistry", ProjectionRouteRegistry.class,
                        () -> new ProjectionRouteRegistry(List.of()))
                .withBean(DataSourceResolver.class, () -> mock(DataSourceResolver.class));
    }

    @Test
    @DisplayName("总开关关闭：装配整体退出，不注册任何投影 Bean")
    void disabledByPropertySkipsAssembly() {
        runner.withPropertyValues("lsym.cdc.projection.enabled=false")
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "关闭开关不应启动失败: " + rootMessage(ctx.getStartupFailure()));
                    assertFalse(ctx.containsBean("cdcProjectionRegistrar"));
                    assertFalse(ctx.containsBean("cdcProjectionMetrics"));
                    assertFalse(ctx.containsBean("cdcProjectionTaskStore"));
                    assertFalse(ctx.containsBean("cdcProjectionHealthIndicator"));
                });
    }

    @Test
    @DisplayName("缺 ProjectionTaskStore 且无 Redis 模板：启动快速失败并给出修复指引")
    void missingTaskStoreFailsFastWithGuidance() {
        withBaselineBeans().run(ctx -> {
            assertTrue(ctx.getStartupFailure() != null, "缺少任务存储必须快速失败而非静默降级");
            String message = rootMessage(ctx.getStartupFailure());
            assertTrue(message.contains("ProjectionTaskStore"), "失败信息应包含缺失 Bean 名称: " + message);
            assertTrue(message.contains("lsym.cdc.projection.enabled=false"), "失败信息应给出禁用指引: " + message);
        });
    }

    @Test
    @DisplayName("通知开启但无 Redis 模板：任务存储创建失败并给出指引，通知生命周期不抢先触发原生缺参错误")
    void notifyLifecycleBacksOffWhenTaskStoreMissing() {
        withBaselineBeans()
                .withPropertyValues("lsym.cdc.projection.notify.enabled=true")
                .withBean(ProjectionTrigger.class, () -> mock(ProjectionTrigger.class))
                .run(ctx -> {
                    assertTrue(ctx.getStartupFailure() != null, "缺少任务存储必须快速失败而非静默降级");
                    String message = rootMessage(ctx.getStartupFailure());
                    assertTrue(message.contains("ProjectionTaskStore"), "失败信息应包含缺失 Bean 名称: " + message);
                    assertFalse(message.contains("Consider defining a bean"),
                            "通知生命周期不应抢先触发 Spring 原生缺参错误: " + message);
                });
    }

    @Test
    @DisplayName("自定义 ProjectionTaskStore：无 Redis 也能完成装配（优雅降级不强制 Redis）")
    void customTaskStoreSatisfiesAssembly() {
        withBaselineBeans()
                .withBean(ProjectionTaskStore.class, () -> mock(ProjectionTaskStore.class))
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "装配失败: " + rootMessage(ctx.getStartupFailure()));
                    assertTrue(ctx.containsBean("cdcProjectionRegistrar"));
                    assertTrue(ctx.getBean(ProjectionTaskStore.class)
                            .getClass().getName().contains("Mock"), "自定义 Bean 应被优先使用");
                });
    }

    @Test
    @DisplayName("提供 StringRedisTemplate：默认注册 RedisProjectionTaskStore 并被登记器引用")
    void redisTemplateTriggersDefaultStore() {
        withBaselineBeans()
                .withBean(StringRedisTemplate.class, () -> mock(StringRedisTemplate.class))
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "装配失败: " + rootMessage(ctx.getStartupFailure()));
                    ProjectionTaskStore store = ctx.getBean(ProjectionTaskStore.class);
                    assertTrue(store instanceof RedisProjectionTaskStore,
                            "应默认注册 Redis 任务存储，实际: " + store.getClass());
                    assertTrue(ctx.containsBean("cdcProjectionRegistrar"));
                });
    }

    @Test
    @DisplayName("仅提供 RedisConnectionFactory：组件创建专用模板并注册 RedisProjectionTaskStore")
    void redisConnectionFactoryTriggersDefaultStore() {
        withBaselineBeans()
                .withBean(RedisConnectionFactory.class, () -> mock(RedisConnectionFactory.class))
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "装配失败: " + rootMessage(ctx.getStartupFailure()));
                    ProjectionTaskStore store = ctx.getBean(ProjectionTaskStore.class);
                    assertTrue(store instanceof RedisProjectionTaskStore,
                            "应默认注册 Redis 任务存储，实际: " + store.getClass());
                    assertTrue(ctx.containsBean("cdcProjectionRegistrar"));
                });
    }

    @Test
    @DisplayName("Worker 先于登记器装配：Registrar 持有 WorkerLifecycle 触发器")
    void registrarReceivesWorkerLifecycleTrigger() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        CdcProjectionWorkerAutoConfiguration.class,
                        CdcProjectionAutoConfiguration.class))
                .withBean("cdcProjectionRouteRegistry", ProjectionRouteRegistry.class,
                        () -> new ProjectionRouteRegistry(List.of(descriptor("order"))))
                .withBean(DataSourceResolver.class, () -> mock(DataSourceResolver.class))
                .withBean(ProjectionDefinitionAutoConfiguration.ProjectionDefinitionSynthesisResult.class,
                        () -> new ProjectionDefinitionAutoConfiguration.ProjectionDefinitionSynthesisResult(List.of("order")))
                .withBean(ProjectionTaskStore.class, () -> mock(ProjectionTaskStore.class))
                .withBean(SnapshotLoader.class, () -> mock(SnapshotLoader.class))
                .withBean(QueryWriter.class, () -> mock(QueryWriter.class))
                .withPropertyValues(
                        "lsym.cdc.projection.worker.poll-interval-millis=50",
                        "lsym.cdc.projection.worker.scan-interval-millis=50")
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "装配失败: " + rootMessage(ctx.getStartupFailure()));
                    assertTrue(ctx.getBean(CdcProjectionWorkerLifecycle.class) instanceof ProjectionTrigger);
                    ProjectionRegistrar registrar = ctx.getBean(ProjectionRegistrar.class);
                    Object trigger = ReflectionTestUtils.getField(registrar, "trigger");
                    assertTrue(trigger instanceof CdcProjectionWorkerLifecycle,
                            "Registrar 应持有 WorkerLifecycle 触发器，实际: " + trigger);
                });
    }

    /**
     * 构造一个 BLPOP 立即“超时”返回的 StringRedisTemplate mock，
     * 使通知监听线程以短间隔轮询而不忙等、不抛异常。
     */
    @SuppressWarnings("unchecked")
    private static StringRedisTemplate idleRedisTemplate() {
        StringRedisTemplate template = mock(StringRedisTemplate.class);
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(template.opsForList()).thenReturn(listOps);
        when(listOps.leftPop(anyString(), anyLong(), any())).thenAnswer(invocation -> {
            Thread.sleep(200);
            return null;
        });
        return template;
    }

    @Test
    @DisplayName("通知开启且依赖齐备：注册 Redis 通知生命周期（含 Worker 生命周期前置条件）")
    void notifyLifecycleRegisteredWhenDependenciesPresent() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        CdcProjectionWorkerAutoConfiguration.class,
                        CdcProjectionRedisAutoConfiguration.class,
                        CdcProjectionAutoConfiguration.class))
                .withBean("cdcProjectionRouteRegistry", ProjectionRouteRegistry.class,
                        () -> new ProjectionRouteRegistry(List.of(descriptor("order"))))
                .withBean(DataSourceResolver.class, () -> mock(DataSourceResolver.class))
                .withBean(ProjectionDefinitionAutoConfiguration.ProjectionDefinitionSynthesisResult.class,
                        () -> new ProjectionDefinitionAutoConfiguration.ProjectionDefinitionSynthesisResult(List.of("order")))
                .withBean(ProjectionTaskStore.class, () -> mock(ProjectionTaskStore.class))
                .withBean(SnapshotLoader.class, () -> mock(SnapshotLoader.class))
                .withBean(QueryWriter.class, () -> mock(QueryWriter.class))
                .withBean(StringRedisTemplate.class, CdcProjectionAutoConfigurationTest::idleRedisTemplate)
                .withPropertyValues(
                        "lsym.cdc.projection.notify.enabled=true",
                        "lsym.cdc.projection.worker.poll-interval-millis=50",
                        "lsym.cdc.projection.worker.scan-interval-millis=50")
                .run(ctx -> {
                    assertFalse(ctx.getStartupFailure() != null,
                            () -> "装配失败: " + rootMessage(ctx.getStartupFailure()));
                    assertTrue(ctx.containsBean("cdcProjectionRedisNotificationLifecycle"),
                            "依赖齐备时应注册 Redis 通知监听生命周期");
                });
    }

    /**
     * 展开异常链取根因消息，避免断言依赖 BeanCreationException 的包装格式。
     */
    private static String rootMessage(Throwable failure) {
        Throwable cursor = failure;
        while (cursor.getCause() != null && cursor.getCause() != cursor) {
            cursor = cursor.getCause();
        }
        return cursor.getMessage() == null ? "" : cursor.getMessage();
    }

    private static ProjectionDescriptor descriptor(String projectionCode) {
        return new ProjectionDescriptor() {
            @Override
            public String projectionCode() {
                return projectionCode;
            }

            @Override
            public Set<String> sourceTables() {
                return Set.of("oms_order");
            }

            @Override
            public String aggregateKeyColumn() {
                return "order_no";
            }

            @Override
            public String queryTable() {
                return "oms_order_query";
            }

            @Override
            public Set<String> queryUniqueKeys() {
                return Set.of("order_no");
            }
        };
    }
}
