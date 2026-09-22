package pi.bullet.cdc.projection.spi;

import pi.bullet.cdc.projection.model.CdcRowChangeEvent;

/**
 * 租户解析 SPI。
 *
 * <p>组件提供默认实现：{@code SingleTenantConstant}（单租户）与
 * {@code RowColumnTenantResolver}（从行数据 tenant 列提取，OMS 默认）。</p>
 *
 * @author bullet
 */
public interface TenantResolver {

    /**
     * 从行变更事件解析租户标识。
     *
     * @param event 行变更事件
     * @return 租户标识
     */
    Long resolveTenantId(CdcRowChangeEvent event);
}
