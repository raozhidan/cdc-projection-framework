package com.lsym.infrastructure.cdc.projection.verify;

import com.alibaba.fastjson2.JSON;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * CDC 行变更事件投递器（验证用）。
 *
 * <p>按 {@code CdcMessageListener} 约定的消息契约构造 JSON 并投递到行变更 topic，
 * 替代 Canal Server 的采集与投递职责，用于在没有 Canal 的环境下验证
 * 「MQ 消费 → 路由 → 登记 → Worker → 写读表」主链路。</p>
 *
 * <p>消息契约字段：{@code type}、{@code database}、{@code schema}、{@code table}、
 * {@code beforeImage}、{@code afterImage}、{@code changedColumns}、{@code sourceCoordinates}。</p>
 *
 * @author lsym
 */
@Slf4j
public class CdcEventPublisher {

    /**
     * 源库名
     */
    private static final String SOURCE_DATABASE = "oms_fulfillment";

    /**
     * RocketMQ 生产者
     */
    private final Producer producer;

    /**
     * RocketMQ 客户端服务提供者，用于构造消息
     */
    private final ClientServiceProvider provider;

    /**
     * 行变更 topic
     */
    private final String topic;

    /**
     * 构造事件投递器。
     *
     * @param producer RocketMQ 生产者，不允许为空
     * @param topic    行变更 topic，不允许为空
     */
    public CdcEventPublisher(Producer producer, String topic) {
        if (producer == null) {
            throw new IllegalArgumentException("MQ 生产者不能为空");
        }
        if (topic == null || topic.trim().isEmpty()) {
            throw new IllegalArgumentException("行变更 topic 不能为空");
        }
        this.producer = producer;
        this.topic = topic;
        this.provider = ClientServiceProvider.loadService();
    }

    /**
     * 投递一条 INSERT 行变更事件。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param status        状态码
     * @param version       Owner Version
     * @return MQ 消息标识
     * @throws ClientException MQ 发送失败时抛出
     */
    public String publishInsert(Long tenantId, String fulfillmentNo, Integer status, Long version)
            throws ClientException {
        Map<String, Object> afterImage = buildImage(tenantId, fulfillmentNo, status, version);
        return publish("INSERT", null, afterImage, afterImage.keySet());
    }

    /**
     * 投递一条 UPDATE 行变更事件。
     *
     * @param tenantId       租户
     * @param fulfillmentNo  叫货单号
     * @param beforeStatus   变更前状态码
     * @param beforeVersion  变更前 Owner Version
     * @param afterStatus    变更后状态码
     * @param afterVersion   变更后 Owner Version
     * @param changedColumns 变更列集合
     * @return MQ 消息标识
     * @throws ClientException MQ 发送失败时抛出
     */
    public String publishUpdate(Long tenantId, String fulfillmentNo,
                                Integer beforeStatus, Long beforeVersion,
                                Integer afterStatus, Long afterVersion,
                                List<String> changedColumns) throws ClientException {
        Map<String, Object> beforeImage = buildImage(tenantId, fulfillmentNo, beforeStatus, beforeVersion);
        Map<String, Object> afterImage = buildImage(tenantId, fulfillmentNo, afterStatus, afterVersion);
        List<String> columns = changedColumns == null || changedColumns.isEmpty()
                ? Arrays.asList("status", "version") : changedColumns;
        return publish("UPDATE", beforeImage, afterImage, columns);
    }

    /**
     * 构造行镜像。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param status        状态码
     * @param version       Owner Version
     * @return 行镜像
     */
    private Map<String, Object> buildImage(Long tenantId, String fulfillmentNo,
                                           Integer status, Long version) {
        Map<String, Object> image = new LinkedHashMap<>();
        image.put("tenant_id", tenantId);
        image.put("fulfillment_no", fulfillmentNo);
        image.put("status", status);
        image.put("version", version);
        return image;
    }

    /**
     * 组装并投递行变更消息。
     *
     * @param changeType     变更类型
     * @param beforeImage    变更前镜像，可空
     * @param afterImage     变更后镜像
     * @param changedColumns 变更列集合
     * @return MQ 消息标识
     * @throws ClientException MQ 发送失败时抛出
     */
    private String publish(String changeType, Map<String, Object> beforeImage,
                           Map<String, Object> afterImage,
                           java.util.Collection<String> changedColumns) throws ClientException {
        Map<String, Object> sourceCoordinates = new LinkedHashMap<>();
        sourceCoordinates.put("database", SOURCE_DATABASE);
        sourceCoordinates.put("logfileName", "verify-binlog.000001");
        sourceCoordinates.put("logfileOffset", System.nanoTime());
        sourceCoordinates.put("timestamp", System.currentTimeMillis());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", changeType);
        payload.put("database", SOURCE_DATABASE);
        payload.put("schema", SOURCE_DATABASE);
        payload.put("table", FulfillmentProjectionDefinition.SOURCE_TABLE);
        payload.put("beforeImage", beforeImage);
        payload.put("afterImage", afterImage);
        payload.put("changedColumns", changedColumns);
        payload.put("sourceCoordinates", sourceCoordinates);

        Message message = provider.newMessageBuilder()
                .setTopic(topic)
                .setTag(FulfillmentProjectionDefinition.SOURCE_TABLE)
                .setBody(JSON.toJSONBytes(payload))
                .build();

        SendReceipt receipt = producer.send(message);
        String messageId = receipt == null ? "unknown" : String.valueOf(receipt.getMessageId());
        log.info("已投递 CDC 行变更事件, type={}, table={}, messageId={}",
                changeType, FulfillmentProjectionDefinition.SOURCE_TABLE, messageId);
        return messageId;
    }
}
