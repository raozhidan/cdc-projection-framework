package com.lsym.infrastructure.cdc.projection.mq.rocketmq;

import com.lsym.infrastructure.cdc.projection.autoconfigure.CdcProjectionProperties;
import com.lsym.infrastructure.cdc.projection.mq.CdcMessageListener;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.util.StringUtils;

import java.util.Collections;

/**
 * CDC 投影 RocketMQ 消费者引导。
 *
 * <p>按 {@code lsym.cdc.projection.consumer.*} 配置创建 RocketMQ 5.x PushConsumer，
 * 订阅行变更 topic 并把消息交给 {@link CdcMessageListener}。作为 {@link SmartLifecycle}
 * 在容器刷新末期启动、关闭时优雅停机。</p>
 *
 * <p>启用条件：{@code consumer.mq-enabled=true} 且 {@code consumer.endpoints} 非空。
 * 未配置接入点时本类不装配，框架只暴露 {@code CdcMessageListener} Bean，
 * 由消费方自行接入其他 MQ 客户端。</p>
 *
 * @author lsym
 */
public class RocketMqCdcConsumerBootstrap implements SmartLifecycle {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(RocketMqCdcConsumerBootstrap.class);

    /**
     * CDC 投影配置
     */
    private final CdcProjectionProperties properties;

    /**
     * 被驱动的 CDC 消息监听器
     */
    private final CdcMessageListener listener;

    /**
     * 运行中的 PushConsumer，未启动时为 null
     */
    private volatile PushConsumer consumer;

    /**
     * 运行状态
     */
    private volatile boolean running;

    /**
     * 构造引导器。
     *
     * @param properties CDC 投影配置，不允许为空
     * @param listener   CDC 消息监听器，不允许为空
     */
    public RocketMqCdcConsumerBootstrap(CdcProjectionProperties properties, CdcMessageListener listener) {
        if (properties == null) {
            throw new IllegalArgumentException("CDC 投影配置不能为空");
        }
        if (listener == null) {
            throw new IllegalArgumentException("CDC 消息监听器不能为空");
        }
        this.properties = properties;
        this.listener = listener;
    }

    /**
     * 仅在配置了 RocketMQ 接入点时自动启动。
     *
     * <p>{@code lsym.cdc.projection.consumer.endpoints} 为空表示消费方不使用内置
     * RocketMQ 适配，此时框架只保留 {@code CdcMessageListener} Bean，
     * 由消费方自行把 MQ 消息投递给该监听器。</p>
     *
     * @return 是否自动启动
     */
    @Override
    public boolean isAutoStartup() {
        if (!StringUtils.hasText(properties.getConsumer().getEndpoints())) {
            log.info("未配置 lsym.cdc.projection.consumer.endpoints，跳过内置 RocketMQ 消费者；"
                    + "如使用其他 MQ 客户端，请自行把消息交给 CdcMessageListener Bean");
            return false;
        }
        return true;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        CdcProjectionProperties.Consumer config = properties.getConsumer();        try {
            consumer = ClientServiceProvider.loadService().newPushConsumerBuilder()
                    .setClientConfiguration(buildClientConfiguration(config))
                    .setConsumerGroup(config.getConsumerGroup())
                    .setSubscriptionExpressions(Collections.singletonMap(
                            config.getTopic(), buildFilterExpression(config.getTags())))
                    .setMessageListener(new RocketMqCdcMessageListener(listener))
                    .setConsumptionThreadCount(config.getConsumptionThreadCount())
                    .setMaxCacheMessageCount(config.getMaxCacheMessageCount())
                    .build();
            running = true;
            log.info("CDC 投影 RocketMQ 消费者已启动, topic={}, group={}, endpoints={}",
                    config.getTopic(), config.getConsumerGroup(), config.getEndpoints());
        } catch (ClientException e) {
            throw new IllegalStateException("CDC 投影 RocketMQ 消费者启动失败, topic="
                    + config.getTopic() + ", group=" + config.getConsumerGroup(), e);
        }
    }

    @Override
    public synchronized void stop() {
        PushConsumer current = consumer;
        consumer = null;
        running = false;
        if (current != null) {
            try {
                current.close();
                log.info("CDC 投影 RocketMQ 消费者已关闭");
            } catch (Exception e) {
                log.warn("CDC 投影 RocketMQ 消费者关闭异常, 异常类型: {}", e.getClass().getSimpleName());
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * 起步晚于普通业务 Bean，停机早于它们，避免消费线程访问已销毁的依赖。
     *
     * @return 生命周期阶段
     */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }

    /**
     * 构造 RocketMQ 客户端配置。配置了访问密钥时启用静态凭证。
     *
     * @param config 消费配置
     * @return 客户端配置
     */
    private ClientConfiguration buildClientConfiguration(CdcProjectionProperties.Consumer config) {
        ClientConfigurationBuilder builder = ClientConfiguration.newBuilder()
                .setEndpoints(config.getEndpoints());
        if (StringUtils.hasText(config.getAccessKey())) {
            builder.setCredentialProvider(new StaticSessionCredentialsProvider(
                    config.getAccessKey(), config.getSecretKey()));
        }
        return builder.build();
    }

    /**
     * 构造订阅过滤表达式。标签含 {@code *} 或为空时订阅全部。
     *
     * @param tags 标签数组
     * @return 过滤表达式
     */
    private FilterExpression buildFilterExpression(String[] tags) {
        if (tags == null || tags.length == 0) {
            return FilterExpression.SUB_ALL;
        }
        for (String tag : tags) {
            if ("*".equals(tag)) {
                return FilterExpression.SUB_ALL;
            }
        }
        return new FilterExpression(String.join("||", tags));
    }
}
