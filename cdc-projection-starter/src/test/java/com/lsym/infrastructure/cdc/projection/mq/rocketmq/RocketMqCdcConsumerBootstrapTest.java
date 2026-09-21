package com.lsym.infrastructure.cdc.projection.mq.rocketmq;

import com.lsym.infrastructure.cdc.projection.autoconfigure.CdcProjectionProperties;
import com.lsym.infrastructure.cdc.projection.mq.CdcMessage;
import com.lsym.infrastructure.cdc.projection.mq.CdcMessageListener;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link RocketMqCdcConsumerBootstrap} 测试。
 *
 * <p>只覆盖不触网的行为：接入点缺失时不自动启动、构造参数校验。
 * 真实消费者启动需要可用的 RocketMQ 接入点，不在此单测范围。</p>
 *
 * @author lsym
 */
class RocketMqCdcConsumerBootstrapTest {

    private static CdcMessageListener listener() {
        return new CdcMessageListener() {
            @Override
            public ConsumeResult consumeMessage(CdcMessage message) {
                return ConsumeResult.SUCCESS;
            }
        };
    }

    private static CdcProjectionProperties propertiesWithEndpoints(String endpoints) {
        CdcProjectionProperties properties = new CdcProjectionProperties();
        properties.getConsumer().setEndpoints(endpoints);
        return properties;
    }

    @Test
    @DisplayName("未配置接入点：不自动启动（消费方自行接入 MQ）")
    void doesNotAutoStartWithoutEndpoints() {
        RocketMqCdcConsumerBootstrap bootstrap =
                new RocketMqCdcConsumerBootstrap(propertiesWithEndpoints(""), listener());

        assertFalse(bootstrap.isAutoStartup());
        assertFalse(bootstrap.isRunning());
    }

    @Test
    @DisplayName("配置了接入点：自动启动")
    void autoStartsWithEndpoints() {
        RocketMqCdcConsumerBootstrap bootstrap =
                new RocketMqCdcConsumerBootstrap(propertiesWithEndpoints("127.0.0.1:8080"), listener());

        assertTrue(bootstrap.isAutoStartup());
    }

    @Test
    @DisplayName("构造校验：配置为空抛 IllegalArgumentException")
    void constructorRejectsNullProperties() {
        assertThrows(IllegalArgumentException.class,
                () -> new RocketMqCdcConsumerBootstrap(null, listener()));
    }

    @Test
    @DisplayName("构造校验：监听器为空抛 IllegalArgumentException")
    void constructorRejectsNullListener() {
        assertThrows(IllegalArgumentException.class,
                () -> new RocketMqCdcConsumerBootstrap(propertiesWithEndpoints("127.0.0.1:8080"), null));
    }
}
