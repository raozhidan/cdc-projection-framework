package com.lsym.infrastructure.cdc.projection.mq.rocketmq;

import com.lsym.infrastructure.cdc.projection.mq.CdcMessage;
import com.lsym.infrastructure.cdc.projection.mq.CdcMessageListener;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.message.MessageId;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link RocketMqCdcMessageListener} 单元测试。
 *
 * <p>覆盖 RocketMQ {@link MessageView} 到 {@link CdcMessage} 的归一：
 * UTF-8 消息体解码、消息标识与 topic 透传、null 视图防御、消费结果透传。</p>
 *
 * @author lsym
 */
class RocketMqCdcMessageListenerTest {

    /**
     * 记录委派消息的测试监听器。
     */
    private static final class RecordingListener implements CdcMessageListener {

        private final List<CdcMessage> received = new ArrayList<>();

        private ConsumeResult result = ConsumeResult.SUCCESS;

        @Override
        public ConsumeResult consumeMessage(CdcMessage message) {
            received.add(message);
            return result;
        }
    }

    /**
     * 构造 mock 的 RocketMQ 消息视图。
     */
    private MessageView view(String body, String topic) {
        MessageView view = mock(MessageView.class);
        MessageId id = mock(MessageId.class);
        when(id.getVersion()).thenReturn("test-message-id");
        when(view.getBody()).thenReturn(ByteBuffer.wrap(body.getBytes(StandardCharsets.UTF_8)));
        when(view.getMessageId()).thenReturn(id);
        when(view.getTopic()).thenReturn(topic);
        return view;
    }

    @Test
    @DisplayName("MessageView 归一：UTF-8 解码消息体并透传消息标识与 topic")
    void convertsMessageViewToCdcMessage() {
        RecordingListener delegate = new RecordingListener();
        RocketMqCdcMessageListener adapter = new RocketMqCdcMessageListener(delegate);

        ConsumeResult result = adapter.consume(view("{\"id\":\"101\"}", "cdc-row-change"));

        assertEquals(ConsumeResult.SUCCESS, result);
        assertEquals(1, delegate.received.size());
        CdcMessage message = delegate.received.get(0);
        assertEquals("{\"id\":\"101\"}", message.getMessageBodyStr());
        assertEquals("test-message-id", message.getMessageId());
        assertEquals("cdc-row-change", message.getTopic());
    }

    @Test
    @DisplayName("非 ASCII 消息体：按 UTF-8 正确解码")
    void decodesNonAsciiBodyAsUtf8() {
        RecordingListener delegate = new RecordingListener();
        RocketMqCdcMessageListener adapter = new RocketMqCdcMessageListener(delegate);

        adapter.consume(view("{\"remark\":\"正常\"}", "cdc-row-change"));

        assertEquals("{\"remark\":\"正常\"}", delegate.received.get(0).getMessageBodyStr());
    }

    @Test
    @DisplayName("消费结果透传：委派返回 FAILURE 时适配器同样返回 FAILURE")
    void propagatesFailureResult() {
        RecordingListener delegate = new RecordingListener();
        delegate.result = ConsumeResult.FAILURE;
        RocketMqCdcMessageListener adapter = new RocketMqCdcMessageListener(delegate);

        assertEquals(ConsumeResult.FAILURE, adapter.consume(view("{}", "cdc-row-change")));
    }

    @Test
    @DisplayName("null 视图：直接 ack，不委派")
    void nullViewAckedWithoutDelegation() {
        RecordingListener delegate = new RecordingListener();
        RocketMqCdcMessageListener adapter = new RocketMqCdcMessageListener(delegate);

        assertEquals(ConsumeResult.SUCCESS, adapter.consume(null));
        assertTrue(delegate.received.isEmpty());
    }

    @Test
    @DisplayName("空消息体：以 null 消息体委派（由下游按坏消息丢弃）")
    void nullBodyDelegatedAsNull() {
        RecordingListener delegate = new RecordingListener();
        RocketMqCdcMessageListener adapter = new RocketMqCdcMessageListener(delegate);
        MessageView view = mock(MessageView.class);
        when(view.getBody()).thenReturn(null);

        adapter.consume(view);

        assertEquals(1, delegate.received.size());
        assertNull(delegate.received.get(0).getMessageBodyStr());
    }

    @Test
    @DisplayName("构造校验：委派监听器为空抛 IllegalArgumentException")
    void constructorRejectsNullDelegate() {
        assertThrows(IllegalArgumentException.class, () -> new RocketMqCdcMessageListener(null));
    }
}
