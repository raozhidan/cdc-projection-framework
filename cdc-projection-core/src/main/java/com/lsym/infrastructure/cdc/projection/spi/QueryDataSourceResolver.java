package com.lsym.infrastructure.cdc.projection.spi;

import javax.sql.DataSource;

/**
 * Query 数据源解析 SPI，决定 QueryWriter 写读表的数据源。
 *
 * <p>组件提供默认实现 {@code SameAsBusiness}（与业务数据源相同）。
 * 读写库分离场景由消费方实现返回独立 Query 数据源。</p>
 *
 * @author lsym
 */
public interface QueryDataSourceResolver {

    /**
     * 解析投影对应的 Query 数据源。
     *
     * @param projectionCode 投影编码
     * @return Query 数据源
     */
    DataSource resolveQuery(String projectionCode);
}
