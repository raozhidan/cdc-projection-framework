package com.lsym.infrastructure.cdc.projection.mq;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link CdcProjectionBaseMqListener} 单元测试。
 *
 * <p>通过 {@link SimpleCdcMessage} 构造 Canal FlatMessage JSON 投递
 * （{@code canal.mq.flatMessage=true}），覆盖 INSERT/UPDATE/DELETE、DDL 跳过、
 * 未知类型丢弃、多行顺序、SQL NULL 归一、坐标无 binlog 位点、内部自定义单事件 JSON、
 * 非 JSON 投递丢弃、坏消息、登记失败与空消息体。</p>
 *
 * @author lsym
 */
class CdcProjectionBaseMqListenerTest {

    private ProjectionRegistrar registrar;
    private CdcProjectionMetrics metrics;
    private CdcProjectionBaseMqListener listener;

    @BeforeEach
    void setUp() {
        registrar = mock(ProjectionRegistrar.class);
        metrics = mock(CdcProjectionMetrics.class);
        listener = new CdcProjectionBaseMqListener(registrar, metrics);
    }

    @AfterEach
    void tearDown() {
        reset(registrar, metrics);
    }

    /**
     * 用给定 JSON 文本构造消息视图。
     */
    private CdcMessage message(String json) {
        return new SimpleCdcMessage(json, "test-message-id", "cdc-row-change");
    }

    /**
     * 用给定字节数组按 UTF-8 构造消息视图。
     */
    private CdcMessage message(byte[] body) {
        return new SimpleCdcMessage(new String(body, StandardCharsets.UTF_8), "test-message-id");
    }

    /**
     * 按 UTF-8 取消息字节。
     */
    private byte[] bytes(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("FlatMessage INSERT：解析并登记")
    void parsesFlatMessageJsonInsert() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"INSERT\","
                + "\"ts\":1700000000000,\"data\":[{\"id\":\"101\",\"status\":\"PAID\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar).register(captor.capture());
        CdcRowChangeEvent event = captor.getValue();
        assertEquals(ChangeType.INSERT, event.getChangeType());
        assertEquals("oms", event.getDatabase());
        assertEquals("oms", event.getSchema());
        assertEquals("oms_order", event.getTable());
        assertEquals("101", event.getAfterImage().get("id"));
        assertEquals("PAID", event.getAfterImage().get("status"));
        assertTrue(event.getBeforeImage().isEmpty());
        assertTrue(event.getChangedColumns().isEmpty());
    }

    @Test
    @DisplayName("FlatMessage UPDATE：前镜像由 old 旧值覆盖，变更列=old 键集合")
    void parsesFlatMessageJsonUpdate() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"UPDATE\","
                + "\"ts\":1700000000000,"
                + "\"data\":[{\"id\":\"1\",\"status\":\"NEW\",\"qty\":\"10\"}],"
                + "\"old\":[{\"status\":\"OLD\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar).register(captor.capture());
        CdcRowChangeEvent event = captor.getValue();
        assertEquals(ChangeType.UPDATE, event.getChangeType());
        assertEquals("NEW", event.getAfterImage().get("status"));
        assertEquals("OLD", event.getBeforeImage().get("status"));
        assertEquals("1", event.getBeforeImage().get("id"));
        assertEquals("10", event.getBeforeImage().get("qty"));
        assertEquals(Set.of("status"), event.getChangedColumns());
    }

    @Test
    @DisplayName("FlatMessage DELETE：data 行作为前镜像，无后镜像与变更列")
    void flatMessageDeleteUsesDataAsBeforeImage() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"DELETE\","
                + "\"ts\":1700000000000,\"data\":[{\"id\":\"101\",\"status\":\"PAID\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar).register(captor.capture());
        CdcRowChangeEvent event = captor.getValue();
        assertEquals(ChangeType.DELETE, event.getChangeType());
        assertEquals("101", event.getBeforeImage().get("id"));
        assertEquals("PAID", event.getBeforeImage().get("status"));
        assertTrue(event.getAfterImage().isEmpty());
        assertTrue(event.getChangedColumns().isEmpty());
    }

    @Test
    @DisplayName("FlatMessage DDL（isDdl=true）：跳过不登记，不计数丢弃")
    void flatMessageDdlSkipped() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"ALTER\","
                + "\"isDdl\":true,\"ts\":1700000000000,\"data\":[]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        verify(registrar, never()).register(any());
        verify(metrics, never()).dropped(any());
    }

    @Test
    @DisplayName("FlatMessage 未知类型（QUERY）：计数 unknown-change-type 并不登记")
    void flatMessageUnknownTypeDropped() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"QUERY\","
                + "\"ts\":1700000000000,\"data\":[{\"id\":\"1\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        verify(metrics).dropped("unknown-change-type");
        verify(registrar, never()).register(any());
    }

    @Test
    @DisplayName("FlatMessage 多行：按 data 下标顺序逐行登记")
    void flatMessageMultipleRowsInOrder() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"INSERT\","
                + "\"ts\":1700000000000,"
                + "\"data\":[{\"id\":\"101\"},{\"id\":\"102\"},{\"id\":\"103\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar, times(3)).register(captor.capture());
        assertEquals(List.of("101", "102", "103"), captor.getAllValues().stream()
                .map(event -> (String) event.getAfterImage().get("id"))
                .toList());
    }

    @Test
    @DisplayName("FlatMessage SQL NULL：JSON null 归一为 Java null 保留在镜像中")
    void flatMessageSqlNullNormalized() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"INSERT\","
                + "\"ts\":1700000000000,\"data\":[{\"id\":\"101\",\"remark\":null}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar).register(captor.capture());
        CdcRowChangeEvent event = captor.getValue();
        assertTrue(event.getAfterImage().containsKey("remark"));
        assertNull(event.getAfterImage().get("remark"));
    }

    @Test
    @DisplayName("FlatMessage 坐标：只有 database 与 ts，无 binlog 位点（水位不可用）")
    void flatMessageCoordinatesCarryNoBinlogOffset() {
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"INSERT\","
                + "\"ts\":1700000000000,\"data\":[{\"id\":\"101\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar).register(captor.capture());
        CdcRowChangeEvent event = captor.getValue();
        assertEquals("oms", event.getSourceCoordinates().getDatabase());
        assertEquals(1700000000000L, event.getSourceCoordinates().getTimestamp());
        // FlatMessage 不含位点：logfileName / logfileOffset 为空，toMessageKey 只含 database
        assertNull(event.getSourceCoordinates().getLogfileName());
        assertNull(event.getSourceCoordinates().getLogfileOffset());
        assertEquals("oms@", event.getSourceCoordinates().toMessageKey());
    }

    @Test
    @DisplayName("内部自定义单事件 JSON：兼容验证程序投递契约")
    void parsesCustomJson() {
        String json = "{\"type\":\"INSERT\","
                + "\"database\":\"oms_fulfillment\",\"schema\":\"oms_fulfillment\",\"table\":\"t_fulfillment\","
                + "\"beforeImage\":{},\"afterImage\":{\"tenant_id\":1,\"fulfillment_no\":\"FN001\",\"status\":1,"
                + "\"version\":1},"
                + "\"changedColumns\":[\"status\",\"version\"],"
                + "\"sourceCoordinates\":{\"database\":\"oms_fulfillment\","
                + "\"logfileName\":\"verify-binlog.000001\",\"logfileOffset\":123,\"timestamp\":1700000000000}}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.SUCCESS, result);
        ArgumentCaptor<CdcRowChangeEvent> captor = ArgumentCaptor.forClass(CdcRowChangeEvent.class);
        verify(registrar).register(captor.capture());
        CdcRowChangeEvent event = captor.getValue();
        assertEquals(ChangeType.INSERT, event.getChangeType());
        assertEquals("oms_fulfillment", event.getDatabase());
        assertEquals("t_fulfillment", event.getTable());
        assertEquals("FN001", event.getAfterImage().get("fulfillment_no"));
        assertEquals(1, ((Number) event.getAfterImage().get("status")).intValue());
        assertEquals(Set.of("status", "version"), event.getChangedColumns());
        assertEquals("oms_fulfillment@verify-binlog.000001:123", event.getSourceCoordinates().toMessageKey());
    }

    @Test
    @DisplayName("非法 JSON：按坏消息丢弃（SUCCESS），不重投")
    void invalidJsonDropped() {
        ConsumeResult result = listener.consumeMessage(message("{ this is not valid json"));

        assertEquals(ConsumeResult.SUCCESS, result);
        verify(metrics).dropped("parse-failure");
        verify(registrar, never()).register(any());
    }

    @Test
    @DisplayName("非 JSON 投递（疑似 canal.mq.flatMessage=false）：按坏消息丢弃，不重投")
    void nonJsonBodyDropped() {
        ConsumeResult result = listener.consumeMessage(message(new byte[]{1, 2, 3, 4, 5}));

        assertEquals(ConsumeResult.SUCCESS, result);
        verify(metrics).dropped("parse-failure");
        verify(registrar, never()).register(any());
    }

    @Test
    @DisplayName("null 消息防御：直接 ack，不抛异常")
    void nullMessageDropped() {
        assertEquals(ConsumeResult.SUCCESS, listener.consumeMessage(null));
        verify(registrar, never()).register(any());
    }

    @Test
    @DisplayName("空消息体：计数 parse-failure 并直接 ack")
    void emptyBodyDropped() {
        ConsumeResult result = listener.consumeMessage(message(new byte[0]));

        assertEquals(ConsumeResult.SUCCESS, result);
        verify(metrics).dropped("parse-failure");
        verify(registrar, never()).register(any());
    }

    @Test
    @DisplayName("登记失败：返回 FAILURE 交 MQ 重投")
    void registrarFailureReturnsFailure() {
        when(registrar.register(any())).thenThrow(new RuntimeException("store down"));
        String json = "{\"database\":\"oms\",\"table\":\"oms_order\",\"type\":\"INSERT\","
                + "\"ts\":1700000000000,\"data\":[{\"id\":\"101\"}]}";

        ConsumeResult result = listener.consumeMessage(message(json));

        assertEquals(ConsumeResult.FAILURE, result);
    }

    @Test
    @DisplayName("构造校验：registrar 为空抛 IllegalArgumentException")
    void constructorRejectsNullRegistrar() {
        assertThrows(IllegalArgumentException.class,
                () -> new CdcProjectionBaseMqListener(null, metrics));
    }
}
