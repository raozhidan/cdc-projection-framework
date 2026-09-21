package com.lsym.infrastructure.cdc.projection.verify;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.spi.DirtyScopeResolver;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * 叫货单脏范围判定实现。
 *
 * <p>INSERT 与 DELETE 一律返回 {@link DirtyScope#SCOPE_ALL}；
 * UPDATE 时若变更列命中主源关注列则返回 {@link DirtyScope#SCOPE_BASE}，
 * 否则返回 SCOPE_ALL。</p>
 *
 * <p><b>注意</b>：本 SPI 返回值小于等于 0 时，{@code CdcRouteEngine} 会兜底为
 * SCOPE_ALL 并仍然登记任务，因此无法通过返回 0 实现“无关变更不登记”。
 * 过滤无关变更需要在投递侧或后续增强的路由层完成，本实现只负责表达影响范围。</p>
 *
 * @author lsym
 */
public class FulfillmentDirtyScopeResolver implements DirtyScopeResolver {

    /**
     * 头表关注列：变更这些列需要刷新读表头部字段
     */
    private static final Set<String> HEADER_COLUMNS = Collections.unmodifiableSet(
            new HashSet<>(java.util.Arrays.asList(
                    "status", "store_code", "total_amount", "version")));

    /**
     * 判定变更影响范围。
     *
     * @param event          行变更事件
     * @param changedColumns 变更列集合
     * @return Scope 位图
     */
    @Override
    public int resolveDirtyScope(CdcRowChangeEvent event, Set<String> changedColumns) {
        if (event == null || event.getChangeType() != ChangeType.UPDATE) {
            return DirtyScope.SCOPE_ALL;
        }
        if (changedColumns == null || changedColumns.isEmpty()) {
            return DirtyScope.SCOPE_ALL;
        }
        for (String column : changedColumns) {
            if (column != null && HEADER_COLUMNS.contains(column.trim().toLowerCase())) {
                return DirtyScope.SCOPE_BASE;
            }
        }
        return DirtyScope.SCOPE_ALL;
    }
}
