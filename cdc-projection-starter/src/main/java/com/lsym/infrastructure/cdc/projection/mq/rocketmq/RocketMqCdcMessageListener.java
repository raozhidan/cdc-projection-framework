package com.lsym.infrastructure.cdc.projection.mq.rocketmq;

import com.lsym.infrastructure.cdc.projection.mq.CdcMessage;
import com.lsym.infrastructure.cdc.projection.mq.CdcMessageListener;
import com.lsym.infrastructure.cdc.projection.mq.SimpleCdcMessage;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.message.MessageId;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * RocketMQ 5.x PushConsumer 监听适配器。
 *
 * <p>把 RocketMQ 的 {@link MessageView} 归一为与客户端无关的 {@link CdcMessage}，
 * 再委派给 {@link CdcMessageListener}。适配层只做消息体解码与元信息提取，
 * 不含任何投影解析逻辑，便于替换为其他 MQ 客户端（Kafka、Pulsar 等）。</p>
 *
 * <p>消费结果语义与 RocketMQ 一致：{@code SUCCESS} 表示已确认，{@code FAILURE}
 * 表示交由 MQ 重投。</p>
 *
 * @author lsym
 */
public class RocketMqCdcMessageListener implements MessageListener {

    /**
     * 被委派的 CDC 消息监听器
     */
    private final CdcMessageListener delegate;

    /**
     * 构造适配器。
     *
     * @param delegate CDC 消息监听器，不允许为空
     * @throws IllegalArgumentException 监听器为空时抛出
     */
    public RocketMqCdcMessageListener(CdcMessageListener delegate) {
        if (delegate == null) {
            throw new IllegalArgumentException("CDC 消息监听器不能为空");
        }
        this.delegate = delegate;
    }

    @Override
    public ConsumeResult consume(MessageView messageView) {
        if (messageView == null) {
            return ConsumeResult.SUCCESS;
        }
        return delegate.consumeMessage(toCdcMessage(messageView));
    }

    /**
     * 把 RocketMQ 消息视图转换为 {@link CdcMessage}。
     *
     * @param messageView RocketMQ 消息视图
     * @return CDC 消息视图
     */
    private CdcMessage toCdcMessage(MessageView messageView) {
        String body = readBody(messageView.getBody());
        MessageId messageId = messageView.getMessageId();
        return new SimpleCdcMessage(body,
                messageId == null ? null : messageId.getVersion(),
                messageView.getTopic());
    }

    /**
     * 按 UTF-8 解码消息体。使用 {@code duplicate()} 避免改动原缓冲区位置。
     *
     * @param buffer 消息体缓冲区，可能为 null
     * @return 解码后的文本，入参为空时返回 null
     */
    private String readBody(ByteBuffer buffer) {
        if (buffer == null) {
            return null;
        }
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
