package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.spi.DataSourceResolver;

import javax.sql.DataSource;

/**
 * 单数据源解析器，{@link DataSourceResolver} 的默认实现。
 *
 * <p>任意投影都返回同一个固定业务数据源，适用于单库应用。
 * 多数据源场景由消费方自行实现按投影编码路由到不同数据源。</p>
 *
 * <p>本实现无状态且不可变，可安全地在多线程与多 Worker 之间共享。</p>
 *
 * @author lsym
 */
public class SingleDataSourceResolver implements DataSourceResolver {

    /**
     * 固定业务数据源
     */
    private final DataSource dataSource;

    /**
     * 构造单数据源解析器。
     *
     * @param dataSource 固定业务数据源，不允许为空
     * @throws IllegalArgumentException 数据源为空时抛出
     */
    public SingleDataSourceResolver(DataSource dataSource) {
        if (dataSource == null) {
            throw new IllegalArgumentException("单数据源解析器的业务数据源不能为空");
        }
        this.dataSource = dataSource;
    }

    /**
     * 返回构造时传入的固定业务数据源，忽略投影编码。
     *
     * @param projectionCode 投影编码，本实现不读取
     * @return 固定业务数据源
     */
    @Override
    public DataSource resolve(String projectionCode) {
        return dataSource;
    }
}
