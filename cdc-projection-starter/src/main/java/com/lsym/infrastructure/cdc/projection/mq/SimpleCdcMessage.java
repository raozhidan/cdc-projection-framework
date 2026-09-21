package com.lsym.infrastructure.cdc.projection.mq;

/**
 * {@link CdcMessage} 的默认实现，用于 MQ 适配层与测试构造消息。
 *
 * @author lsym
 */
public class SimpleCdcMessage implements CdcMessage {

    private final String messageBodyStr;
    private final String messageId;
    private final String topic;

    /**
     * 构造消息视图。
     *
     * @param messageBodyStr 消息体文本
     * @param messageId      消息标识，可空
     * @param topic          来源 topic，可空
     */
    public SimpleCdcMessage(String messageBodyStr, String messageId, String topic) {
        this.messageBodyStr = messageBodyStr;
        this.messageId = messageId;
        this.topic = topic;
    }

    /**
     * 构造消息视图（不含 topic）。
     *
     * @param messageBodyStr 消息体文本
     * @param messageId      消息标识，可空
     */
    public SimpleCdcMessage(String messageBodyStr, String messageId) {
        this(messageBodyStr, messageId, null);
    }

    @Override
    public String getMessageBodyStr() {
        return messageBodyStr;
    }

    @Override
    public String getMessageId() {
        return messageId;
    }

    @Override
    public String getTopic() {
        return topic;
    }
}
