package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorker;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorkerOptions;
import com.lsym.infrastructure.cdc.projection.runtime.ScheduledProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionBound;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import com.lsym.infrastructure.cdc.projection.worker.CdcProjectionWorkerLifecycle;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * CDC 投影 Worker 自动装配。
 *
 * <p>为每个 {@link ProjectionDescriptor} 创建一个 {@link ProjectionWorker}，
 * 通过 {@link ProjectionBound} 标记接口精确路由对应的
 * {@link SnapshotLoader} / {@link QueryWriter}，修复多投影下单 SPI 共享缺陷。</p>
 *
 * <p>未实现 {@link ProjectionBound} 的 SPI Bean 走兜底路径：
 * 当只有一个非绑定 Bean 时作为全部投影的默认实现（后向兼容）。</p>
 *
 * @author lsym
 */
@AutoConfiguration(after = {
        CdcProjectionRedisAutoConfiguration.class,
        ProjectionDefinitionAutoConfiguration.class
}, before = {
        CdcProjectionAutoConfiguration.class
})
@EnableConfigurationProperties(CdcProjectionProperties.class)
@ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX, name = "enabled",
        havingValue = "true", matchIfMissing = true)
@ConditionalOnBean({ProjectionTaskStore.class})
public class CdcProjectionWorkerAutoConfiguration {

    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnBean({ProjectionTaskStore.class})
    public CdcProjectionWorkerLifecycle cdcProjectionWorkerLifecycle(
            ObjectProvider<ProjectionDescriptor> descriptors,
            ProjectionTaskStore taskStore,
            ObjectProvider<SnapshotLoader<?>> snapshotLoaders,
            ObjectProvider<QueryWriter<?>> queryWriters,
            ObjectProvider<RebuildInflightProvider> rebuildInflightProvider,
            CdcProjectionProperties properties,
            CdcProjectionMetrics metrics,
            Environment environment,
            ProjectionDefinitionAutoConfiguration.ProjectionDefinitionSynthesisResult synthesisResult) {
        ProjectionWorkerOptions options = buildOptions(properties);
        String claimOwner = CdcProjectionWorkerIdentity.resolveClaimOwner(properties, environment);
        int writerEpoch = properties.getWorker().getWriterEpoch();

        List<SnapshotLoader<?>> loaderBeans = snapshotLoaders.orderedStream().collect(Collectors.toList());
        List<QueryWriter<?>> writerBeans = queryWriters.orderedStream().collect(Collectors.toList());

        List<ProjectionDescriptor> descriptorList = descriptors.orderedStream().collect(Collectors.toList());
        List<ProjectionWorker> workers = new ArrayList<>();
        List<ScheduledProjectionTrigger> triggers = new ArrayList<>();
        if (descriptorList != null) {
            for (ProjectionDescriptor descriptor : descriptorList) {
                String code = descriptor.projectionCode();
                SnapshotLoader<?> loader = resolveBound(loaderBeans, code, "SnapshotLoader");
                QueryWriter<?> writer = resolveBound(writerBeans, code, "QueryWriter");
                ProjectionWorker worker = new ProjectionWorker(
                        code, claimOwner, String.valueOf(writerEpoch),
                        taskStore, loader, writer,
                        rebuildInflightProvider.getIfAvailable(), options, metrics);
                workers.add(worker);
                triggers.add(new ScheduledProjectionTrigger(taskStore, worker, options));
            }
        }
        return new CdcProjectionWorkerLifecycle(workers, triggers);
    }

    /**
     * 按 {@link ProjectionBound} 精确匹配，未命中时回退到唯一的非绑定 Bean。
     *
     * @param beans          全部 SPI Bean
     * @param projectionCode 投影编码
     * @param spiName        SPI 名称（日志用）
     * @return 匹配的 Bean
     * @throws IllegalStateException 无匹配或歧义时
     */
    @SuppressWarnings("unchecked")
    private static <T> T resolveBound(List<T> beans, String projectionCode, String spiName) {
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
            throw new IllegalStateException("CDC 投影缺少可用 " + spiName
                    + ": projectionCode=" + projectionCode
                    + "; 请提供实现 ProjectionBound 的实现或声明 mode=generic");
        }
        throw new IllegalStateException("CDC 投影 " + spiName + " 无法唯一路由: projectionCode="
                + projectionCode + ", 候选非绑定 Bean 数量=" + unbound.size()
                + "; 请让实现类实现 ProjectionBound 并声明所属 projectionCode");
    }

    private ProjectionWorkerOptions buildOptions(CdcProjectionProperties properties) {
        CdcProjectionProperties.Worker worker = properties.getWorker();
        return ProjectionWorkerOptions.builder()
                .leaseSeconds(worker.getLeaseSeconds())
                .pollIntervalMillis(worker.getPollIntervalMillis())
                .retryMaxAttempts(worker.getRetryMaxAttempts())
                .retryBackoffSeconds(worker.getRetryBackoffSeconds())
                .dependencyBackoffSeconds(worker.getDependencyBackoffSeconds())
                .scanIntervalMillis(worker.getScanIntervalMillis())
                .scanLimit(worker.getScanLimit())
                .deadLetterThreshold(worker.getDeadLetterThreshold())
                .build();
    }

}
