package com.lsym.infrastructure.cdc.projection.verify;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

/**
 * 验证程序双数据源配置。
 *
 * <p>源库（{@code oms_fulfillment}）供 SnapshotLoader 一致读，
 * 读库（{@code oms_fulfillment_query}）供 QueryWriter 写入，
 * 各自持有独立的 TransactionManager 以保证两侧事务边界互不干扰。</p>
 *
 * <p>源库为 {@code @Primary}，因为 CDC 投影框架的默认
 * {@code DataSourceResolver} 会注入唯一主数据源作为业务数据源。</p>
 *
 * @author lsym
 */
@Configuration
public class VerifyDataSourceConfig {

    /**
     * 源库数据源。
     *
     * @return 源库数据源
     */
    @Bean
    @Primary
    @ConfigurationProperties("verify.datasource.source")
    public DataSource sourceDataSource() {
        return new HikariDataSource();
    }

    /**
     * 读库数据源。
     *
     * @return 读库数据源
     */
    @Bean
    @ConfigurationProperties("verify.datasource.query")
    public DataSource queryDataSource() {
        return new HikariDataSource();
    }

    /**
     * 源库 JdbcTemplate。
     *
     * @param sourceDataSource 源库数据源
     * @return 源库 JdbcTemplate
     */
    @Bean
    @Primary
    public JdbcTemplate sourceJdbcTemplate(@Qualifier("sourceDataSource") DataSource sourceDataSource) {
        return new JdbcTemplate(sourceDataSource);
    }

    /**
     * 读库 JdbcTemplate。
     *
     * @param queryDataSource 读库数据源
     * @return 读库 JdbcTemplate
     */
    @Bean
    public JdbcTemplate queryJdbcTemplate(@Qualifier("queryDataSource") DataSource queryDataSource) {
        return new JdbcTemplate(queryDataSource);
    }

    /**
     * 源库事务管理器。
     *
     * @param sourceDataSource 源库数据源
     * @return 源库事务管理器
     */
    @Bean
    @Primary
    public PlatformTransactionManager sourceTransactionManager(
            @Qualifier("sourceDataSource") DataSource sourceDataSource) {
        return new DataSourceTransactionManager(sourceDataSource);
    }

    /**
     * 读库事务管理器。
     *
     * @param queryDataSource 读库数据源
     * @return 读库事务管理器
     */
    @Bean
    public PlatformTransactionManager queryTransactionManager(
            @Qualifier("queryDataSource") DataSource queryDataSource) {
        return new DataSourceTransactionManager(queryDataSource);
    }
}
