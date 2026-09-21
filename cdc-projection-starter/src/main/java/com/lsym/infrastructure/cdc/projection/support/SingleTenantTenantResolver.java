package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.spi.TenantResolver;

/**
 * 单租户常量租户解析器，{@link TenantResolver} 的默认实现之一。
 *
 * <p>适用于未启用租户隔离的应用：不读取行数据，任何行变更事件都归属同一个固定租户。
 * 租户标识由构造参数传入，通常取 {@code 0}，与仓库内其他组件“非租户场景 tenantId=0”
 * 的约定保持一致。</p>
 *
 * <p>本实现无状态且不可变，可安全地在多线程与多 Worker 之间共享。</p>
 *
 * @author lsym
 */
public class SingleTenantTenantResolver implements TenantResolver {

    /**
     * 固定租户标识
     */
    private final Long tenantId;

    /**
     * 构造单租户常量解析器。
     *
     * @param tenantId 固定租户标识，不允许为空
     * @throws IllegalArgumentException 租户标识为空时抛出
     */
    public SingleTenantTenantResolver(Long tenantId) {
        if (tenantId == null) {
            throw new IllegalArgumentException("单租户解析器的固定租户标识不能为空");
        }
        this.tenantId = tenantId;
    }

    /**
     * 返回构造时传入的固定租户标识，忽略事件内容。
     *
     * @param event 行变更事件，本实现不读取
     * @return 固定租户标识
     */
    @Override
    public Long resolveTenantId(CdcRowChangeEvent event) {
        return tenantId;
    }

    /**
     * 获取固定租户标识，供装配层与观测输出使用。
     *
     * @return 固定租户标识
     */
    public Long getTenantId() {
        return tenantId;
    }
}
