package com.lsym.infrastructure.cdc.projection.spi;

import javax.sql.DataSource;

/**
 * 业务数据源解析 SPI，决定 SnapshotLoader 读取 Owner 的数据源。
 *
 * <p>组件提供默认实现 {@code SingleDataSource}（单数据源）。
 * 多数据源场景由消费方实现按投影返回对应数据源。</p>
 *
 * @author lsym
 */
public interface DataSourceResolver {


    DataSource resolve(String projectionCode);
}
