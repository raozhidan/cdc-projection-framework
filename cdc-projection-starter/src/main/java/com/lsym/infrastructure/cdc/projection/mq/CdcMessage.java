package com.lsym.infrastructure.cdc.projection.mq;

/**
 * CDC 行变更消息的抽象视图。
 *
 * <p>隔离具体 MQ 客户端：消费入口只依赖本接口读取消息体与标识，
 * 由 MQ 适配层（如 RocketMQ）负责把客户端消息转换成本接口实现。</p>
 *
 * @author lsym
 */
public interface CdcMessage {

    /**
     * 获取消息体文本（UTF-8 解码后）。
     *
     * @return 消息体文本，可能为 null
     */
    String getMessageBodyStr();

    /**
     * 获取消息标识，用于日志与幂等定位。
     *
     * @return 消息标识，未知时返回 null
     */
    String getMessageId();

    /**
     * 获取消息来源 topic。
     *
     * @return topic，未知时返回 null
     */
    String getTopic();
}
