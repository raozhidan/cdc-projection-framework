package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionTaskReplayer;
import com.lsym.infrastructure.cdc.projection.runtime.ReconcileOptions;
import com.lsym.infrastructure.cdc.projection.runtime.ReconcileScanner;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionBound;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileCandidateProvider;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileChecker;
import com.lsym.infrastructure.cdc.projection.worker.CdcProjectionReconcileLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * CDC 投影对账自愈自动装配。
 *
 * <p>为每个投影装配一个 {@link ReconcileScanner}：按 {@link ProjectionDescriptor} 枚举投影，
 * 通过 {@link ProjectionBound} 精确路由消费方提供的 {@link ReconcileCandidateProvider}
 * 与 {@link ReconcileChecker}（未实现绑定的唯一 Bean 作为默认实现）；两者缺一时该投影不启用对账。</p>
 *
 * <p>对账是<b>可选能力</b>：消费方不提供候选提供者时不装配任何扫描器，也不产生副作用。
 * 同时本配置总是注册 {@link ProjectionTaskReplayer}，为失败/死信任务提供重放入口
 * （运维端点由 {@link CdcProjectionWebAutoConfiguration} 按开关装配）。</p>
 *
 * @author lsym
 */
@AutoConfiguration(after = {
        CdcProjectionWorkerAutoConfiguration.class
})
@EnableConfigurationProperties(CdcProjectionProperties.class)
@ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX, name = "enabled",
        havingValue = "true", matchIfMissing = true)
@ConditionalOnBean(ProjectionTaskStore.class)
public class CdcProjectionReconcileAutoConfiguration {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(CdcProjectionReconcileAutoConfiguration.class);

    /**
     * 失败 / 死信任务重放器。
     *
     * <p>只依赖任务存储，因此即使未启用对账扫描也可用；扫描触发 SPI 缺失时
     * 退化为依赖 Worker 周期保底扫描。</p>
     *
     * @param taskStore 任务存储
     * @param trigger   扫描触发 SPI（可空）
     * @return 任务重放器
     */
    @Bean
    @ConditionalOnMissingBean
    public ProjectionTaskReplayer projectionTaskReplayer(ProjectionTaskStore taskStore,
                                                        ObjectProvider<ProjectionTrigger> trigger) {
        return new ProjectionTaskReplayer(taskStore, trigger.getIfAvailable());
    }

    /**
     * 对账扫描生命周期：为满足条件的投影各创建一个扫描器并统一启停。
     *
     * @param descriptors        投影描述符
     * @param candidateProviders 候选提供者 SPI
     * @param reconcileCheckers  差异检查 SPI
     * @param taskStore          任务存储
     * @param trigger            扫描触发 SPI（可空）
     * @param properties         框架配置
     * @param metricsProvider    指标门面（可空）
     * @return 对账扫描生命周期
     */
    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX + ".reconcile",
            name = "enabled", havingValue = "true", matchIfMissing = true)
    public CdcProjectionReconcileLifecycle cdcProjectionReconcileLifecycle(
            ObjectProvider<ProjectionDescriptor> descriptors,
            ObjectProvider<ReconcileCandidateProvider> candidateProviders,
            ObjectProvider<ReconcileChecker> reconcileCheckers,
            ProjectionTaskStore taskStore,
            ObjectProvider<ProjectionTrigger> trigger,
            CdcProjectionProperties properties,
            ObjectProvider<CdcProjectionMetrics> metricsProvider) {

        List<ReconcileCandidateProvider> providers = candidateProviders.orderedStream()
                .collect(Collectors.toList());
        List<ReconcileChecker> checkers = reconcileCheckers.orderedStream()
                .collect(Collectors.toList());
        if (providers.isEmpty() || checkers.isEmpty()) {
            log.info( "CDC 投影对账未启用：缺少 ReconcileCandidateProvider 或 ReconcileChecker, providerCount: {}, checkerCount: {}",
                    providers.size(), checkers.size());
            return new CdcProjectionReconcileLifecycle(List.of());
        }

        ReconcileOptions options = buildOptions(properties);
        ProjectionTrigger scanTrigger = trigger.getIfAvailable();
        CdcProjectionMetrics metrics = metricsProvider.getIfAvailable();

        List<ReconcileScanner> scanners = new ArrayList<>();
        for (ProjectionDescriptor descriptor : descriptors.orderedStream().collect(Collectors.toList())) {
            String code = descriptor.projectionCode();
            ReconcileCandidateProvider provider = resolveOptional(providers, code, "ReconcileCandidateProvider");
            ReconcileChecker checker = resolveOptional(checkers, code, "ReconcileChecker");
            if (provider == null || checker == null) {
                continue;
            }
            scanners.add(new ReconcileScanner(code, provider, checker, taskStore, scanTrigger, options, metrics));
        }
        log.info( "CDC 投影对账装配完成, 启用投影数: {}, scanIntervalMillis: {}, maxRegistrationsPerRound: {}",
                scanners.size(), options.getScanIntervalMillis(), options.getMaxRegistrationsPerRound());
        return new CdcProjectionReconcileLifecycle(scanners);
    }

    /**
     * 按 {@link ProjectionBound} 精确匹配；无绑定实现时回退到唯一的非绑定 Bean。
     *
     * <p>与 Worker 装配的差异：SPI 完全缺失时返回 null 由调用方跳过该投影
     * （对账是可选能力），但存在多个未绑定候选时仍视为配置错误并快速失败。</p>
     *
     * @param beans          全部 SPI Bean
     * @param projectionCode 投影编码
     * @param spiName        SPI 名称（异常与日志用）
     * @return 匹配的 Bean；不可用时返回 null
     * @throws IllegalStateException 存在多个未绑定候选时抛出
     */
    private static <T> T resolveOptional(List<T> beans, String projectionCode, String spiName) {
        for (T bean : beans) {
            if (bean instanceof ProjectionBound
                    && projectionCode.equals(((ProjectionBound) bean).getProjectionCode())) {
                return bean;
            }
        }
        List<T> unbound = beans.stream()
                .filter(b -> !(b instanceof ProjectionBound))
                .collect(Collectors.toList());
        if (unbound.size() == 1) {
            return unbound.get(0);
        }
        if (unbound.isEmpty()) {
            return null;
        }
        throw new IllegalStateException("CDC 投影 " + spiName + " 无法唯一路由: projectionCode="
                + projectionCode + ", 候选非绑定 Bean 数量=" + unbound.size()
                + "; 请让实现类实现 ProjectionBound 并声明所属 projectionCode");
    }

    /**
     * 由配置构建对账运行参数。
     *
     * @param properties 框架配置
     * @return 对账运行参数
     */
    private static ReconcileOptions buildOptions(CdcProjectionProperties properties) {
        CdcProjectionProperties.Reconcile reconcile = properties.getReconcile();
        return ReconcileOptions.builder()
                .initialDelayMillis(reconcile.getInitialDelayMillis())
                .scanIntervalMillis(reconcile.getScanIntervalMillis())
                .batchSize(reconcile.getBatchSize())
                .maxRegistrationsPerRound(reconcile.getMaxRegistrationsPerRound())
                .build();
    }
}
