package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.mq.CdcMessageListener;
import com.lsym.infrastructure.cdc.projection.mq.CdcProjectionBaseMqListener;
import com.lsym.infrastructure.cdc.projection.mq.rocketmq.RocketMqCdcConsumerBootstrap;
import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * CDC 投影 MQ 行变更消费者自动装配。
 *
 * <p>注册 {@link CdcProjectionBaseMqListener} 为 {@link CdcMessageListener} Bean，
 * 并在配置了 RocketMQ 接入点（{@code lsym.cdc.projection.consumer.endpoints}）时
 * 由 {@link RocketMqCdcConsumerBootstrap} 订阅行变更 topic 并驱动该监听器。</p>
 *
 * <p>消费开关：{@code lsym.cdc.projection.consumer.mq-enabled}，默认 true，
 * 关闭后不注册任何消费者 Bean。消费方提供自定义 {@link CdcMessageListener} Bean 时
 * 覆盖默认实现（{@code @ConditionalOnMissingBean}）。</p>
 *
 * @author lsym
 */
@AutoConfiguration(after = CdcProjectionAutoConfiguration.class)
@EnableConfigurationProperties(CdcProjectionProperties.class)
@ConditionalOnClass(ClientServiceProvider.class)
@ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX + ".consumer",
        name = "mq-enabled", havingValue = "true", matchIfMissing = true)
public class CdcProjectionMqAutoConfiguration {

    /**
     * CDC 行变更消息消费者。
     *
     * @param registrar 登记器
     * @param metrics   指标门面
     * @return 消费者 Bean
     */
    @Bean
    @ConditionalOnMissingBean(CdcMessageListener.class)
    public CdcProjectionBaseMqListener cdcProjectionMqListener(
            ProjectionRegistrar registrar,
            CdcProjectionMetrics metrics) {
        return new CdcProjectionBaseMqListener(registrar, metrics);
    }

    /**
     * 内置 RocketMQ 消费者引导。
     *
     * <p>未配置 {@code consumer.endpoints} 时 Bean 仍存在但不会自动启动
     * （见 {@link RocketMqCdcConsumerBootstrap#isAutoStartup()}），
     * 便于消费方接入其他 MQ 客户端。</p>
     *
     * @param properties CDC 投影配置
     * @param listener   CDC 消息监听器
     * @return 消费者引导
     */
    @Bean
    @ConditionalOnMissingBean
    public RocketMqCdcConsumerBootstrap cdcProjectionRocketMqConsumer(
            CdcProjectionProperties properties,
            CdcMessageListener listener) {
        return new RocketMqCdcConsumerBootstrap(properties, listener);
    }
}
