package com.lsym.infrastructure.cdc.projection.verify;

import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.spi.DirtyScopeResolver;
import com.lsym.infrastructure.cdc.projection.spi.QueryDataSourceResolver;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

/**
 * 验证程序 CDC 投影 Java 配置。
 *
 * <p>ProjectionDefinition 声明源表、读表、列转换和 schema 策略；starter 将其合成为
 * Descriptor、SnapshotLoader 和 QueryWriter。</p>
 *
 * <p>本类同时提供 verify 模块特有的数据源解析与脏范围 SPI：</p>
 * <ul>
 *   <li>{@link ProjectionDefinition} — 叫货单前向查询投影定义</li>
 *   <li>{@link FulfillmentDirtyScopeResolver} — 脏范围判定（路由层，非映射层）</li>
 * </ul>
 *
 * @author lsym
 */
@Configuration
public class VerifySpiConfig {

    @Bean
    public ProjectionDefinition fulfillmentProjectionDefinition() {
        return FulfillmentProjectionDefinition.create();
    }

    @Bean
    public QueryDataSourceResolver fulfillmentQueryDataSourceResolver(
            @Qualifier("queryDataSource") DataSource queryDataSource) {
        return projectionCode -> queryDataSource;
    }


    /**
     * 叫货单脏范围判定实现。
     *
     * @return 脏范围解析器
     */
    @Bean
    public DirtyScopeResolver fulfillmentDirtyScopeResolver() {
        return new FulfillmentDirtyScopeResolver();
    }
}
