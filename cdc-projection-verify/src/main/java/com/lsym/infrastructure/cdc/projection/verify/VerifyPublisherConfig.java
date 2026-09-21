package com.lsym.infrastructure.cdc.projection.verify;

import com.lsym.infrastructure.cdc.projection.autoconfigure.CdcProjectionProperties;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

/**
 * 验证程序事件投递器装配。
 *
 * <p>投递 topic 复用 {@code lsym.cdc.projection.consumer.topic}，
 * 连接参数复用 {@code lsym.cdc.projection.consumer.endpoints/access-key/secret-key}，
 * 保证灌入侧与消费侧使用同一套 MQ 接入配置。</p>
 *
 * <p>未配置接入点时（{@code consumer.endpoints} 为空）不装配生产者与投递器，
 * 验证程序仍可通过 {@code /verify/register-direct} 绕过 MQ 驱动主链路。</p>
 *
 * @author lsym
 */
@Configuration
@ConditionalOnExpression("'${lsym.cdc.projection.consumer.endpoints:}'.length() > 0")
public class VerifyPublisherConfig {

    /**
     * 验证程序 RocketMQ 生产者。
     *
     * @param properties CDC 投影配置
     * @return RocketMQ 生产者
     * @throws ClientException 客户端构建失败时抛出
     */
    @Bean(destroyMethod = "close")
    public Producer cdcVerifyProducer(CdcProjectionProperties properties) throws ClientException {
        CdcProjectionProperties.Consumer config = properties.getConsumer();
        ClientConfigurationBuilder builder = ClientConfiguration.newBuilder()
                .setEndpoints(config.getEndpoints());
        if (StringUtils.hasText(config.getAccessKey())) {
            builder.setCredentialProvider(new StaticSessionCredentialsProvider(
                    config.getAccessKey(), config.getSecretKey()));
        }
        return ClientServiceProvider.loadService().newProducerBuilder()
                .setClientConfiguration(builder.build())
                .build();
    }

    /**
     * CDC 行变更事件投递器。
     *
     * @param producer   RocketMQ 生产者
     * @param properties CDC 投影配置
     * @return 事件投递器
     */
    @Bean
    public CdcEventPublisher cdcEventPublisher(Producer cdcVerifyProducer,
                                              CdcProjectionProperties properties) {
        return new CdcEventPublisher(cdcVerifyProducer, properties.getConsumer().getTopic());
    }
}
