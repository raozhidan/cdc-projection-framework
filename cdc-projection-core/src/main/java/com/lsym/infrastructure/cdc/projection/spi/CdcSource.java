package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;

/**
 * CDC 行变更来源 SPI。
 *
 * <p>契约是「至少一次的行变更流 + 源坐标」，不绑定具体 CDC 引擎。
 * 默认实现由组件提供（CanalRocketMq、CanalKafka、EmbeddedCanalClient），
 * 消费方无需实现。</p>
 *
 * @author lsym
 */
public interface CdcSource {

    /**
     * 启动订阅，开始向消费端投递行变更事件。
     */
    void start();

    /**
     * 停止订阅并释放资源。
     */
    void stop();

    /**
     * 投递行变更事件给下游处理器。
     *
     * <p>实现必须保证至少一次投递，重复投递由消费端幂等层拦截。
     * 处理失败时由调用方决定是否重投。</p>
     *
     * @param event 行变更事件
     * @return true 表示投递成功；false 表示投递失败需要重试
     */
    boolean deliver(CdcRowChangeEvent event);
}
