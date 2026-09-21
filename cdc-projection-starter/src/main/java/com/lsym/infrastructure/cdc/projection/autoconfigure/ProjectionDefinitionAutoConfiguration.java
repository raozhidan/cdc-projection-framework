package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.mapping.MappingProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.expr.ExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.expr.CompositeExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.expr.SimpleDslExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.expr.SpelExpressionEngine;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionJoinSelfCheck;
import com.lsym.infrastructure.cdc.projection.jdbc.AggregateJdbcQueryWriter;
import com.lsym.infrastructure.cdc.projection.jdbc.AggregateJdbcSnapshotLoader;
import com.lsym.infrastructure.cdc.projection.jdbc.IncrementalAggregateJdbcLoader;
import com.lsym.infrastructure.cdc.projection.jdbc.JdbcProjectionPlan;
import com.lsym.infrastructure.cdc.projection.jdbc.DdlIntrospectionService;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformRegistry;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.AggregateTransform;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.FieldTransformEngine;
import com.lsym.infrastructure.cdc.projection.jdbc.transform.SpelTransform;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.IncrementalRouter;
import com.lsym.infrastructure.cdc.projection.spi.MergeResolver;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.QueryDataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import com.lsym.infrastructure.cdc.projection.support.SameAsBusinessQueryDataSourceResolver;
import com.lsym.infrastructure.cdc.projection.support.SingleDataSourceResolver;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;

/**
 * ProjectionDefinition 代码配置自动装配。
 *
 * <p>扫描容器中的 {@link ProjectionDefinition} Bean，逐个合成 Descriptor、
 * SnapshotLoader 与 QueryWriter。ProjectionDefinition 的图是唯一的声明来源；
 * JDBC 运行时仅消费由图派生的内部映射模型。</p>
 *
 * @author lsym
 */
@Slf4j
@AutoConfiguration(before = CdcProjectionAutoConfiguration.class)
@ConditionalOnClass(JdbcTemplate.class)
@ConditionalOnProperty(prefix = "lsym.cdc.projection", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class ProjectionDefinitionAutoConfiguration implements ApplicationContextAware {

    private ApplicationContext applicationContext;

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) {
        this.applicationContext = applicationContext;
    }

    @Bean
    @ConditionalOnMissingBean(DataSourceResolver.class)
    @ConditionalOnSingleCandidate(DataSource.class)
    public DataSourceResolver projectionDefinitionDataSourceResolver(DataSource dataSource) {
        return new SingleDataSourceResolver(dataSource);
    }

    @Bean
    @ConditionalOnMissingBean(QueryDataSourceResolver.class)
    public QueryDataSourceResolver projectionDefinitionQueryDataSourceResolver(
            DataSourceResolver dataSourceResolver) {
        return new SameAsBusinessQueryDataSourceResolver(dataSourceResolver);
    }

    @Bean
    @ConditionalOnMissingBean
    public DdlIntrospectionService ddlIntrospectionService(DataSourceResolver dataSourceResolver,
                                                            QueryDataSourceResolver queryDataSourceResolver) {
        return new DdlIntrospectionService(dataSourceResolver, queryDataSourceResolver);
    }

    @Bean
    @ConditionalOnMissingBean(ExpressionEngine.class)
    public ExpressionEngine projectionExpressionEngine() {
        return new CompositeExpressionEngine(List.of(new SimpleDslExpressionEngine(), new SpelExpressionEngine()));
    }

    @Bean
    public ProjectionDefinitionSynthesisResult projectionDefinitionSynthesis(
            List<ProjectionDefinition> projectionDefinitions,
            DdlIntrospectionService introspectionService,
            ExpressionEngine expressionEngine,
            DataSourceResolver dataSourceResolver,
            QueryDataSourceResolver queryDataSourceResolver,
            ObjectProvider<SnapshotEventStore> snapshotEventStoreProvider) {
        ConfigurableListableBeanFactory beanFactory =
                ((ConfigurableListableBeanFactory) applicationContext.getAutowireCapableBeanFactory());
        SnapshotEventStore snapshotStore = snapshotEventStoreProvider.getIfAvailable();
        if (snapshotStore == null) {
            snapshotStore = SnapshotEventStore.NOOP;
        }

        List<String> synthesized = new ArrayList<>();

        for (ProjectionDefinition projectionDefinition : projectionDefinitions) {
            String code = projectionDefinition.getProjectionCode();
            checkNoConflict(beanFactory, code);

            ProjectionGraph projectionGraph = projectionDefinition.toGraph();
            // 启动期关联自检：根级 SUPPORT 未声明 parentKey 且关联列≠根聚合键时扇出不安全，WARN 告警
            for (String joinWarning : ProjectionJoinSelfCheck.check(projectionGraph)) {
                log.warn(joinWarning);
            }
            JdbcProjectionPlan plan = introspectionService.introspectAndValidate(projectionGraph);

            MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(projectionGraph);
            registerBean(beanFactory, code + "MappingProjectionDescriptor",
                    descriptor, ProjectionDescriptor.class);

            DataSource sourceDataSource = dataSourceResolver.resolve(code);
            DataSource queryDataSource = queryDataSourceResolver.resolveQuery(code);
            JdbcTemplate sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
            JdbcTemplate queryJdbcTemplate = new JdbcTemplate(queryDataSource);
            TransactionTemplate sourceTransactionTemplate = new TransactionTemplate(
                    new DataSourceTransactionManager(sourceDataSource));
            sourceTransactionTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
            sourceTransactionTemplate.setReadOnly(true);
            TransactionTemplate queryTransactionTemplate = new TransactionTemplate(
                    new DataSourceTransactionManager(queryDataSource));
            SpelTransform.register(expressionEngine);
            AggregateTransform.register(queryJdbcTemplate);
            FieldTransformEngine transformEngine = new FieldTransformEngine();
            AggregateJdbcSnapshotLoader fullLoader = new AggregateJdbcSnapshotLoader(plan, sourceJdbcTemplate,
                    sourceTransactionTemplate, expressionEngine, transformEngine,
                    applicationContext.getBeanProvider(MergeResolver.class).getIfAvailable());
            IncrementalAggregateJdbcLoader incrementalLoader = new IncrementalAggregateJdbcLoader(plan, sourceJdbcTemplate,
                    sourceTransactionTemplate, expressionEngine, transformEngine, fullLoader, snapshotStore,
                    applicationContext.getBeanProvider(IncrementalRouter.class).getIfAvailable(),
                    applicationContext.getBeanProvider(MergeResolver.class).getIfAvailable(),
                    applicationContext.getBeanProvider(ProjectionTaskStore.class).getIfAvailable());
            AggregateJdbcQueryWriter writer = new AggregateJdbcQueryWriter(
                    plan, queryJdbcTemplate, queryTransactionTemplate);
            registerBean(beanFactory, code + "AggregateJdbcSnapshotLoader", incrementalLoader, SnapshotLoader.class);
            registerBean(beanFactory, code + "AggregateJdbcQueryWriter", writer, QueryWriter.class);

            synthesized.add(code);
            log.info( "ProjectionDefinition 投影已合成, projectionCode={}, 根源表={}, 子目标数={}",
                    code, projectionGraph.rootTarget().baseBinding().table(),
                    projectionGraph.rootTarget().children().size());
        }

        log.info( "ProjectionDefinition 代码配置合成完成, 合成={}", synthesized);
        return new ProjectionDefinitionSynthesisResult(synthesized);
    }

    private void checkNoConflict(ConfigurableListableBeanFactory beanFactory, String code) {
        for (String name : beanFactory.getBeanNamesForType(ProjectionDescriptor.class)) {
            ProjectionDescriptor d = beanFactory.getBean(name, ProjectionDescriptor.class);
            if (code.equals(d.projectionCode())) {
                throw new IllegalStateException(
                        "CDC 投影配置冲突: projectionCode=" + code
                                + " 已存在 ProjectionDescriptor Bean，不能重复声明");
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> void registerBean(ConfigurableListableBeanFactory beanFactory,
                                          String name, Object instance, Class<T> type) {
        if (beanFactory instanceof org.springframework.beans.factory.support.DefaultListableBeanFactory registry) {
            RootBeanDefinition bd = new RootBeanDefinition();
            bd.setTargetType(type);
            bd.setScope(RootBeanDefinition.SCOPE_SINGLETON);
            bd.setAutowireCandidate(true);
            if (registry.containsBeanDefinition(name)) {
                registry.removeBeanDefinition(name);
            }
            registry.registerBeanDefinition(name, bd);
            if (registry.containsSingleton(name)) {
                registry.destroySingleton(name);
            }
            registry.registerSingleton(name, instance);
        }
    }

    /**
     * ProjectionDefinition 代码配置合成结果摘要。
     */
    public record ProjectionDefinitionSynthesisResult(List<String> synthesizedCodes) {}
}
