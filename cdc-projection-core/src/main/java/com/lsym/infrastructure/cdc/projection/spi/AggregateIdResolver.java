package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;

/**
 * 聚合根定位 SPI，由消费方实现。
 *
 * <p>从行数据（含 DELETE 前镜像）解析聚合根标识。定位失败时不允许
 * 返回空值登记任务，由消费端进入死信并触发 Reconcile。</p>
 *
 * @author lsym
 */
public interface AggregateIdResolver {

    /**
     * 从行变更事件解析聚合根标识。
     *
     * @param event 行变更事件
     * @return 聚合根标识，定位失败时返回 null（调用方按死信处理）
     */
    String resolveAggregateId(CdcRowChangeEvent event);
}
