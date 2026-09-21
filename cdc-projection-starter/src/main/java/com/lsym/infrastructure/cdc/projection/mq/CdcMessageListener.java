package com.lsym.infrastructure.cdc.projection.mq;

import org.apache.rocketmq.client.apis.consumer.ConsumeResult;

/**
 * CDC 行变更消息监听契约。
 *
 * <p>实现类由框架注册为 Spring Bean，并由 MQ 适配层绑定到具体消费者
 * （见 {@code RocketMqCdcConsumerRegistrar}）。</p>
 *
 * @author lsym
 */
public interface CdcMessageListener {

    /**
     * 消费一条行变更消息。
     *
     * @param message 消息视图
     * @return 消费结果；{@code SUCCESS} 表示已确认，{@code FAILURE} 表示交由 MQ 重投
     */
    ConsumeResult consumeMessage(CdcMessage message);
}
