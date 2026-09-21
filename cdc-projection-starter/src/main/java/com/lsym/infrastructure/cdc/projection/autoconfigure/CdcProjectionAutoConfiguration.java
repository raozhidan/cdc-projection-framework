package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.jdbc.JdbcSupportForeignKeyResolver;
import com.lsym.infrastructure.cdc.projection.redis.RedisNotificationLifecycle;
import com.lsym.infrastructure.cdc.projection.redis.RedisProjectionNotifier;
import com.lsym.infrastructure.cdc.projection.redis.RedisSnapshotEventStore;
import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.CdcRouteEngine;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRouteRegistry;
import com.lsym.infrastructure.cdc.projection.spi.AggregateIdResolver;
import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.DirtyScopeResolver;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionNotifier;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionShardStrategy;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.QueryDataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import com.lsym.infrastructure.cdc.projection.spi.SupportForeignKeyResolver;
import com.lsym.infrastructure.cdc.projection.spi.TenantResolver;
import com.lsym.infrastructure.cdc.projection.support.NoShardProjectionShardStrategy;
import com.lsym.infrastructure.cdc.projection.support.RowColumnTenantResolver;
import com.lsym.infrastructure.cdc.projection.support.SameAsBusinessQueryDataSourceResolver;
import com.lsym.infrastructure.cdc.projection.support.SingleDataSourceResolver;
import com.lsym.infrastructure.cdc.projection.worker.CdcProjectionWorkerLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;

import javax.sql.DataSource;
import java.util.List;

/**
 * CDC 投影框架自动装配：路由、登记与默认 SPI。
 *
 * <p>装配根配置：启用开关 {@code lsym.cdc.projection.enabled}（默认 true）。
 * 默认提供租户解析（行列）、分片（不分片）、业务数据源（单数据源）、
 * Query 数据源（与业务同源）、指标门面（noop）与路由/登记引擎。
 * 消费方可通过同名 Bean 覆盖默认实现（{@code @ConditionalOnMissingBean}）。</p>
 *
 * <p><b>指标说明</b>：starter 编译闭包不含 micrometer（已递归解析验证），
 * 因此默认注册 {@link CdcProjectionMetrics#noop()}。接入 Micrometer 的消费方
 * 在自己的模块内提供覆盖 Bean：构造
 * {@code new CdcProjectionMetrics(name, tags, amount) -> meterRegistry.counter(name, tags).increment(amount), true)}。</p>
 *
 * <p>消费方 SPI（{@code SnapshotLoader} / {@code QueryWriter} / {@code AggregateIdResolver} /
 * {@code DirtyScopeResolver} / {@code RebuildInflightProvider}）不由本配置创建，
 * 缺失时路由/登记引擎按可空 SPI 降级（回退列名解析），Worker 装配由
 * {@code CdcProjectionWorkerAutoConfiguration} 按需开启。</p>
 *
 * @author lsym
 */
@AutoConfiguration(after = {
        CdcProjectionRedisAutoConfiguration.class,
        ProjectionDefinitionAutoConfiguration.class
})
@EnableConfigurationProperties(CdcProjectionProperties.class)
@ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX, name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class CdcProjectionAutoConfiguration {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(CdcProjectionAutoConfiguration.class);

    /**
     * 指标门面：默认 noop，消费方可覆盖为 Micrometer 适配。
     *
     * @return 指标门面
     */
    @Bean
    @ConditionalOnMissingBean
    public CdcProjectionMetrics cdcProjectionMetrics() {
        return CdcProjectionMetrics.noop();
    }

    /**
     * 默认租户解析：从行数据 tenant 列提取。
     *
     * <p>读取 {@link CdcProjectionProperties.Tenant} 的无租户列豁免表与默认租户标识：
     * 命中豁免表的事件直接落到默认租户，不再读取租户列，兼容“并非所有表都有租户字段”的场景。</p>
     *
     * @param properties CDC 投影框架配置
     * @return 租户解析器
     */
    @Bean
    @ConditionalOnMissingBean(TenantResolver.class)
    public TenantResolver cdcProjectionTenantResolver(CdcProjectionProperties properties) {
        CdcProjectionProperties.Tenant tenant = properties.getTenant();
        java.util.Set<String> exemptTables = tenant.getExemptTables() == null
                ? java.util.Set.of()
                : new java.util.HashSet<>(tenant.getExemptTables());
        return new RowColumnTenantResolver(null, exemptTables, tenant.getDefaultTenantId());
    }

    /**
     * 默认分片策略：不分片。
     *
     * @return 分片策略
     */
    @Bean
    @ConditionalOnMissingBean(ProjectionShardStrategy.class)
    public ProjectionShardStrategy cdcProjectionShardStrategy() {
        return new NoShardProjectionShardStrategy();
    }

    /**
     * 默认业务数据源解析：单数据源。
     *
     * @param dataSource 应用数据源
     * @return 数据源解析器
     */
    @Bean
    @ConditionalOnMissingBean(DataSourceResolver.class)
    @ConditionalOnSingleCandidate(DataSource.class)
    public DataSourceResolver cdcProjectionDataSourceResolver(DataSource dataSource) {
        return new SingleDataSourceResolver(dataSource);
    }

    /**
     * 默认 Query 数据源解析：与业务数据源同源。
     *
     * @param dataSourceResolver 业务数据源解析器
     * @return Query 数据源解析器
     */
    @Bean
    @ConditionalOnMissingBean(QueryDataSourceResolver.class)
    public QueryDataSourceResolver cdcProjectionQueryDataSourceResolver(
            DataSourceResolver dataSourceResolver) {
        return new SameAsBusinessQueryDataSourceResolver(dataSourceResolver);
    }

    /**
     * 路由索引：从消费方声明的 {@link ProjectionDescriptor} 构建。
     *
     * <p>依赖 {@code ProjectionDefinitionSynthesisResult} 强制 Spring 先完成
     * ProjectionDefinition 的 Descriptor 合成，再收集路由索引。</p>
     *
     * @param descriptorsProvider 投影描述符列表提供者
     * @param synthesisResult    ProjectionDefinition 合成结果（仅用于排序保证，不读其内容）
     * @return 路由索引
     */
    @Bean
    @ConditionalOnMissingBean
    public ProjectionRouteRegistry cdcProjectionRouteRegistry(
            ObjectProvider<ProjectionDescriptor> descriptorsProvider,
            ProjectionDefinitionAutoConfiguration.ProjectionDefinitionSynthesisResult synthesisResult) {
        List<ProjectionDescriptor> descriptors = descriptorsProvider.orderedStream().collect(java.util.stream.Collectors.toList());
        return new ProjectionRouteRegistry(descriptors);
    }

    /**
     * SUPPORT 外键反查器：按投影源库回读父表，把 SUPPORT 外键值翻译成根聚合键值。
     *
     * <p>仅根级 SUPPORT 声明了 {@code parentKey} 的投影会实际触发反查
     * （描述符未提供反查元数据时路由引擎不调用）。消费方可覆盖为缓存/注册中心实现。</p>
     *
     * @param dataSourceResolver 业务数据源解析器
     * @return SUPPORT 外键反查器
     */
    @Bean
    @ConditionalOnMissingBean(SupportForeignKeyResolver.class)
    public SupportForeignKeyResolver cdcProjectionSupportForeignKeyResolver(
            DataSourceResolver dataSourceResolver) {
        return new JdbcSupportForeignKeyResolver(dataSourceResolver);
    }

    /**
     * 路由引擎。
     *
     * <p>租户/聚合/脏范围解析均通过 {@code ObjectProvider} 注入，消费方提供对应
     * SPI Bean 时优先使用；缺失时引擎回退到描述符列名解析（见引擎实现）。
     * SUPPORT 外键反查器可选注入，用于根级 SUPPORT 自身变更事件的端到端路由。</p>
     *
     * @param registry                  路由索引
     * @param tenantResolver            全局租户解析 SPI（可空）
     * @param aggregateIdResolver       全局聚合根解析 SPI（可空）
     * @param dirtyScopeResolver        全局脏范围解析 SPI（可空）
     * @param supportForeignKeyResolver SUPPORT 外键反查 SPI（可空）
     * @param metrics                   指标门面
     * @return 路由引擎
     */
    @Bean
    @ConditionalOnMissingBean
    public CdcRouteEngine cdcProjectionRouteEngine(
            ProjectionRouteRegistry registry,
            ObjectProvider<TenantResolver> tenantResolver,
            ObjectProvider<AggregateIdResolver> aggregateIdResolver,
            ObjectProvider<DirtyScopeResolver> dirtyScopeResolver,
            ObjectProvider<SupportForeignKeyResolver> supportForeignKeyResolver,
            CdcProjectionMetrics metrics) {
        return new CdcRouteEngine(registry,
                tenantResolver.getIfAvailable(),
                aggregateIdResolver.getIfAvailable(),
                dirtyScopeResolver.getIfAvailable(),
                supportForeignKeyResolver.getIfAvailable(),
                metrics);
    }

    /**
     * MIRROR 快照存储：开启跨实例通知时使用 Redis Hash，否则 NOOP。
     */
    @Bean
    @ConditionalOnMissingBean
    public SnapshotEventStore cdcProjectionSnapshotEventStore(
            CdcProjectionProperties properties,
            ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        CdcProjectionProperties.Notify notify = properties.getNotify();
        if (notify == null || !notify.isEnabled()) {
            return SnapshotEventStore.NOOP;
        }
        StringRedisTemplate redis = redisTemplateProvider.getIfAvailable();
        if (redis == null) {
            log.warn( "lsym.cdc.projection.notify.enabled=true 但容器中无 StringRedisTemplate，快照存储降级为 NOOP");
            return SnapshotEventStore.NOOP;
        }
        return new RedisSnapshotEventStore(redis,
                properties.getRedis().getNamespace(),
                notify.getSnapshotTtlSeconds());
    }

    /**
     * 跨实例通知发布者：开启时 LPUSH Redis List，否则 NOOP。
     */
    @Bean
    @ConditionalOnMissingBean
    public ProjectionNotifier cdcProjectionNotifier(
            CdcProjectionProperties properties,
            ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        CdcProjectionProperties.Notify notify = properties.getNotify();
        if (notify == null || !notify.isEnabled()) {
            return ProjectionNotifier.NOOP;
        }
        StringRedisTemplate redis = redisTemplateProvider.getIfAvailable();
        if (redis == null) {
            log.warn( "lsym.cdc.projection.notify.enabled=true 但容器中无 StringRedisTemplate，通知发布降级为 NOOP");
            return ProjectionNotifier.NOOP;
        }
        return new RedisProjectionNotifier(redis, properties.getRedis().getNamespace());
    }

    /**
     * 任务登记器。
     *
     * <p>扫描触发 SPI 在 Worker 装配存在时自动注入（{@code CdcProjectionWorkerLifecycle}），
     * 缺失时登记仍生效（保底扫描路径）。开启跨实例通知时注入 Redis 实现的
     * {@link ProjectionNotifier} 与 {@link SnapshotEventStore}。
     * 容器缺少 {@link ProjectionTaskStore} 时快速失败并给出修复指引。</p>
     */
    @Bean
    @ConditionalOnMissingBean
    public ProjectionRegistrar cdcProjectionRegistrar(
            CdcRouteEngine routeEngine,
            ObjectProvider<ProjectionTaskStore> taskStoreProvider,
            ObjectProvider<ProjectionTrigger> trigger,
            ProjectionNotifier notifier,
            SnapshotEventStore snapshotStore,
            CdcProjectionMetrics metrics) {
        ProjectionTaskStore taskStore = taskStoreProvider.getIfAvailable();
        if (taskStore == null) {
            throw new IllegalStateException("CDC 投影已启用但缺少 ProjectionTaskStore："
                    + "请确保容器存在 RedisConnectionFactory 或 StringRedisTemplate Bean，"
                    + "或自定义 ProjectionTaskStore Bean，或设置 lsym.cdc.projection.enabled=false 禁用");
        }
        ProjectionRegistrar registrar = new ProjectionRegistrar(routeEngine, taskStore,
                trigger.getIfAvailable(), notifier, snapshotStore, metrics);
        log.info( "CDC 投影登记器装配完成, notifyEnabled={}",
                notifier != ProjectionNotifier.NOOP);
        return registrar;
    }

    /**
     * Redis 通知监听器生命周期：开启跨实例通知时启动 BLPOP 守护线程。
     *
     * <p>依赖 Worker 生命周期 Bean（{@code CdcProjectionWorkerLifecycle}）提供触发 SPI 与
     * {@link StringRedisTemplate} Bean；任一缺失时不启动监听，避免空转
     * （快照存储与通知发布侧已各自输出降级告警）。</p>
     */
    @Bean
    @ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX + ".notify",
            name = "enabled", havingValue = "true")
    @ConditionalOnBean({ProjectionTrigger.class, ProjectionTaskStore.class,
            StringRedisTemplate.class, CdcProjectionWorkerLifecycle.class})
    public RedisNotificationLifecycle cdcProjectionRedisNotificationLifecycle(
            CdcProjectionProperties properties,
            StringRedisTemplate redisTemplate,
            ProjectionTrigger trigger,
            ProjectionRouteRegistry registry,
            ProjectionTaskStore taskStore,
            CdcProjectionWorkerLifecycle workerLifecycle,
            ObjectProvider<RebuildInflightProvider> rebuildInflightProvider,
            Environment environment) {
        String claimOwner = CdcProjectionWorkerIdentity.resolveClaimOwner(properties, environment);
        return new RedisNotificationLifecycle(redisTemplate, properties, trigger, registry,
                taskStore, workerLifecycle, claimOwner, rebuildInflightProvider.getIfAvailable());
    }
}
