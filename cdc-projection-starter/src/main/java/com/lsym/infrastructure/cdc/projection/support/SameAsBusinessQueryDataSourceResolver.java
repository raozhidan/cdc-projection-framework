package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;
import com.lsym.infrastructure.cdc.projection.spi.QueryDataSourceResolver;

import javax.sql.DataSource;

/**
 * Query 数据源与业务数据源同库解析器，{@link QueryDataSourceResolver} 的默认实现。
 *
 * <p>直接委派给业务侧 {@link DataSourceResolver}，即读表与 Owner 表位于同一个数据源。
 * 适用于未做读写库分离的应用：投影写读表与快照读 Owner 表在同一个库内，
 * 可由同一个本地事务覆盖。</p>
 *
 * <p>读写库分离场景由消费方自行实现，返回独立的 Query 数据源。</p>
 *
 * <p>本实现无自身状态，线程安全性取决于被委派的 {@link DataSourceResolver}。</p>
 *
 * @author lsym
 */
public class SameAsBusinessQueryDataSourceResolver implements QueryDataSourceResolver {

    /**
     * 被委派的业务数据源解析器
     */
    private final DataSourceResolver dataSourceResolver;

    /**
     * 构造同库 Query 数据源解析器。
     *
     * @param dataSourceResolver 业务数据源解析器，不允许为空
     * @throws IllegalArgumentException 业务数据源解析器为空时抛出
     */
    public SameAsBusinessQueryDataSourceResolver(DataSourceResolver dataSourceResolver) {
        if (dataSourceResolver == null) {
            throw new IllegalArgumentException("同库 Query 数据源解析器的业务数据源解析器不能为空");
        }
        this.dataSourceResolver = dataSourceResolver;
    }

    /**
     * 返回业务数据源解析器针对同一投影编码给出的数据源。
     *
     * @param projectionCode 投影编码
     * @return Query 数据源，与业务数据源为同一个实例
     */
    @Override
    public DataSource resolveQuery(String projectionCode) {
        return dataSourceResolver.resolve(projectionCode);
    }
}
