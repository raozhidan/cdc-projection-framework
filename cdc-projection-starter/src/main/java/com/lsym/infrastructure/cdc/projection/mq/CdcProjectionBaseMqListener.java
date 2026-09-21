package com.lsym.infrastructure.cdc.projection.mq;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.SourceCoordinates;
import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * CDC 行变更消息消费者。
 *
 * <p>负责把 MQ 上的行变更消息解析为 {@link CdcRowChangeEvent} 并逐行交给
 * {@link ProjectionRegistrar} 合并登记任务。本类只依赖 {@link CdcMessageListener}
 * 这一与 MQ 客户端无关的契约，由 MQ 适配层（见 {@code mq.rocketmq} 包）绑定到具体消费者。</p>
 *
 * <p><b>消息格式（Canal FlatMessage JSON）</b>：Canal RocketMQ Connector 以 JSON 文本投递，
 * 单条消息为一个 FlatMessage，结构如下：</p>
 * <ul>
 *   <li>{@code database}/{@code table}：源库名与表名；</li>
 *   <li>{@code type}：{@code INSERT}/{@code UPDATE}/{@code DELETE}，DDL 语句
 *       （{@code CREATE}/{@code ALTER} 等）通过 {@code isDdl=true} 标识，直接跳过不登记；</li>
 *   <li>{@code data}：变更后行镜像数组。INSERT/UPDATE 时为新行全量列；
 *       DELETE 时为被删除行（作为变更前镜像）；列值统一为字符串，SQL NULL 为 JSON null；</li>
 *   <li>{@code old}：仅 UPDATE 存在，与 {@code data} 按下标对齐，每个元素只包含
 *       实际发生变更的列及其旧值，键集合即变更列集合；</li>
 *   <li>{@code ts}：Canal 投递时间戳（毫秒），用于事件坐标。</li>
 * </ul>
 * <p>镜像语义：UPDATE 的变更前镜像 = 变更后镜像用 {@code old} 同名列覆盖；
 * INSERT 无变更前镜像，DELETE 无变更后镜像。{@code data} 中每一行展开为一个事件。</p>
 *
 * <p>同时兼容内部自定义单事件 JSON（{@code beforeImage}/{@code afterImage}/
 * {@code changedColumns} 字段），不含 {@code data} 数组时按该格式解析。</p>
 *
 * <p><b>坏消息处理</b>：消息体为空、JSON 非法、变更类型未知等解析失败场景只记录
 * {@code parse-failure}/{@code unknown-change-type} 丢弃指标并直接 ack（{@code SUCCESS}），
 * 不进入 MQ 重投，避免坏消息无限重试拖死消费线程；登记失败由 {@link ProjectionRegistrar}
 * 内部重试，仅当注册深度失败（异常上抛）时才返回 FAILURE 交给 MQ 重投（至少一次投递，
 * 登记侧按源坐标幂等）。</p>
 *
 * <p>本类不记录行数据内容、镜像或凭据，日志只含消息长度、库表、事件类型与变更列名。
 *
 * @author lsym
 */
@Slf4j
public class CdcProjectionBaseMqListener implements CdcMessageListener {

    /**
     * 解析失败丢弃原因
     */
    private static final String REASON_PARSE_FAILURE = "parse-failure";

    /**
     * 变更类型未知丢弃原因
     */
    private static final String REASON_UNKNOWN_TYPE = "unknown-change-type";

    /**
     * 登记器
     */
    private final ProjectionRegistrar registrar;

    /**
     * 指标门面
     */
    private final CdcProjectionMetrics metrics;

    /**
     * 构造 CDC 行变更消息消费者。
     *
     * @param registrar 登记器，不允许为空
     * @param metrics   指标门面，不允许为空
     * @throws IllegalArgumentException 必填依赖为空时抛出
     */
    public CdcProjectionBaseMqListener(ProjectionRegistrar registrar, CdcProjectionMetrics metrics) {
        if (registrar == null) {
            throw new IllegalArgumentException("CDC 投影登记器不能为空");
        }
        this.registrar = registrar;
        this.metrics = metrics == null ? CdcProjectionMetrics.noop() : metrics;
    }

    /**
     * 消费一条行变更消息：解析并逐行登记，坏消息直接丢弃。
     *
     * @param message MQ 消息视图
     * @return 消费结果
     */
    @Override
    public ConsumeResult consumeMessage(CdcMessage message) {
        String body = message == null ? null : message.getMessageBodyStr();
        List<CdcRowChangeEvent> events;
        try {
            events = parseEvents(body);
        } catch (IllegalArgumentException exception) {
            metrics.dropped(REASON_PARSE_FAILURE);
            log.info( "CDC 行变更消息解析失败, 已按坏消息丢弃, len={}, 原因: {}",
                    body == null ? 0 : body.length(), exception.getMessage());
            return ConsumeResult.SUCCESS;
        }
        if (events.isEmpty()) {
            return ConsumeResult.SUCCESS;
        }
        for (CdcRowChangeEvent event : events) {
            log.debug( "CDC 行变更消息解析成功, event={}@{}.{}, changedColumns={}",
                    event.getChangeType(), event.getSchema(), event.getTable(),
                    event.getChangedColumns());
            try {
                registrar.register(event);
            } catch (RuntimeException e) {
                log.warn( "CDC 行变更消息登记失败, 交 MQ 重投, event={}@{}.{}, 异常类型: {}",
                        event.getChangeType(), event.getSchema(), event.getTable(),
                        e.getClass().getSimpleName());
                return ConsumeResult.FAILURE;
            }
        }
        return ConsumeResult.SUCCESS;
    }

    /**
     * 解析消息体为事件列表。
     *
     * <p>含 {@code data} 数组时按 Canal FlatMessage 解析（{@code isDdl} 或无行数据时返回空列表）；
     * 否则按内部自定义单事件 JSON 解析。未知变更类型返回空列表并计数丢弃。</p>
     *
     * @param body 消息文本
     * @return 事件列表，可能为空，不返回 null
     * @throws IllegalArgumentException 消息体为空或 JSON 非法
     */
    private List<CdcRowChangeEvent> parseEvents(String body) {
        if (body == null || body.trim().isEmpty()) {
            throw new IllegalArgumentException("CDC 行变更消息体为空");
        }
        JSONObject json;
        try {
            json = JSON.parseObject(body);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("CDC 行变更消息不是合法 JSON", e);
        }
        if (json == null || json.isEmpty()) {
            throw new IllegalArgumentException("CDC 行变更消息 JSON 为空");
        }
        if (json.containsKey("data")) {
            return parseFlatMessage(json);
        }
        CdcRowChangeEvent event = parseCustomEvent(json);
        return event == null ? Collections.emptyList() : Collections.singletonList(event);
    }

    /**
     * 解析 Canal FlatMessage JSON，按 {@code data} 数组逐行展开事件。
     *
     * @param json FlatMessage JSON
     * @return 事件列表；DDL、无行数据或未知类型时为空列表
     */
    private List<CdcRowChangeEvent> parseFlatMessage(JSONObject json) {
        if (json.getBooleanValue("isDdl", false)) {
            log.debug( "CDC DDL 消息跳过登记, database={}, table={}, type={}",
                    json.getString("database"), json.getString("table"), json.getString("type"));
            return Collections.emptyList();
        }
        ChangeType changeType = resolveChangeType(json);
        if (changeType == null) {
            metrics.dropped(REASON_UNKNOWN_TYPE);
            log.info( "CDC 行变更消息类型未知, 已丢弃, database={}, table={}, type={}",
                    json.getString("database"), json.getString("table"), json.getString("type"));
            return Collections.emptyList();
        }
        JSONArray data = json.getJSONArray("data");
        if (data == null || data.isEmpty()) {
            log.debug( "CDC 行变更消息无行数据, 跳过登记, type={}, database={}, table={}",
                    changeType, json.getString("database"), json.getString("table"));
            return Collections.emptyList();
        }
        JSONArray old = json.getJSONArray("old");
        String database = json.getString("database");
        String table = json.getString("table");
        SourceCoordinates coordinates = SourceCoordinates.builder()
                .database(database)
                .timestamp(json.getLong("ts"))
                .build();
        List<CdcRowChangeEvent> events = new ArrayList<>(data.size());
        for (int i = 0; i < data.size(); i++) {
            JSONObject afterRow = data.getJSONObject(i);
            if (afterRow == null) {
                continue;
            }
            Map<String, Object> afterImage = changeType == ChangeType.DELETE
                    ? Collections.emptyMap() : toImage(afterRow);
            Map<String, Object> beforeImage;
            Set<String> changedColumns;
            if (changeType == ChangeType.INSERT) {
                beforeImage = Collections.emptyMap();
                changedColumns = Collections.emptySet();
            } else if (changeType == ChangeType.DELETE) {
                beforeImage = toImage(afterRow);
                changedColumns = Collections.emptySet();
            } else {
                JSONObject oldRow = old != null && i < old.size() ? old.getJSONObject(i) : null;
                beforeImage = toBeforeImage(afterRow, oldRow);
                changedColumns = toColumnNames(oldRow);
            }
            events.add(CdcRowChangeEvent.builder()
                    .sourceCoordinates(coordinates)
                    .database(database)
                    .schema(database)
                    .table(table)
                    .changeType(changeType)
                    .beforeImage(beforeImage)
                    .afterImage(afterImage)
                    .changedColumns(changedColumns)
                    .build());
        }
        return Collections.unmodifiableList(events);
    }

    /**
     * 解析内部自定义单事件 JSON（{@code beforeImage}/{@code afterImage}/
     * {@code changedColumns}），兼容历史内部生产者。
     *
     * @param json 消息 JSON
     * @return 事件；未知类型时返回 null
     */
    private CdcRowChangeEvent parseCustomEvent(JSONObject json) {
        ChangeType changeType = resolveChangeType(json);
        if (changeType == null) {
            metrics.dropped(REASON_UNKNOWN_TYPE);
            return null;
        }
        JSONObject sourceJson = json.getJSONObject("sourceCoordinates");
        SourceCoordinates coordinates = sourceJson == null ? null : SourceCoordinates.builder()
                .database(sourceJson.getString("database"))
                .logfileName(sourceJson.getString("logfileName"))
                .logfileOffset(sourceJson.getLong("logfileOffset"))
                .timestamp(sourceJson.getLong("timestamp"))
                .build();
        return CdcRowChangeEvent.builder()
                .sourceCoordinates(coordinates)
                .database(json.getString("database"))
                .schema(json.getString("schema"))
                .table(json.getString("table"))
                .changeType(changeType)
                .beforeImage(toImage(json.getJSONObject("beforeImage")))
                .afterImage(toImage(json.getJSONObject("afterImage")))
                .changedColumns(toColumnNames(json.getJSONArray("changedColumns")))
                .build();
    }

    /**
     * 解析变更类型，兼容 {@code type} 与 {@code changeType} 两种字段写法。
     *
     * @param json 消息 JSON
     * @return 变更类型，未知或不合法为 null
     */
    private ChangeType resolveChangeType(JSONObject json) {
        String typeText = json.getString("type");
        if (typeText == null) {
            typeText = json.getString("changeType");
        }
        if (typeText == null || typeText.trim().isEmpty()) {
            return null;
        }
        try {
            return ChangeType.valueOf(typeText.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * 构造 UPDATE 变更前镜像：以变更后全量行为底，用 {@code old} 中变更列的旧值覆盖。
     *
     * @param afterRow 变更后全量行
     * @param oldRow   变更列旧值（仅含变更列），为空时返回变更后行副本
     * @return 不可变变更前镜像
     */
    private Map<String, Object> toBeforeImage(JSONObject afterRow, JSONObject oldRow) {
        Map<String, Object> before = new LinkedHashMap<>(toImage(afterRow));
        if (oldRow != null) {
            for (String column : oldRow.keySet()) {
                before.put(column, oldRow.get(column));
            }
        }
        return Collections.unmodifiableMap(before);
    }

    /**
     * JSON 行对象转不可变 Map。FlatMessage 列值均为字符串，SQL NULL 在 fastjson2 中即 Java null。
     *
     * @param row JSON 行对象
     * @return 行数据 Map，入参为空时返回空 Map
     */
    private Map<String, Object> toImage(JSONObject row) {
        if (row == null || row.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, Object> image = new LinkedHashMap<>(row.size());
        for (String column : row.keySet()) {
            image.put(column, row.get(column));
        }
        return Collections.unmodifiableMap(image);
    }

    /**
     * JSON 对象的键转不可变字符串集合（用于 Canal FlatMessage {@code old} 元素的变更列）。
     *
     * @param row JSON 行对象
     * @return 键名集合，入参为空时返回空集合
     */
    private Set<String> toColumnNames(JSONObject row) {
        if (row == null || row.isEmpty()) {
            return Collections.emptySet();
        }
        return Collections.unmodifiableSet(new LinkedHashSet<>(row.keySet()));
    }

    /**
     * JSON 数组（元素为列名）转不可变字符串集合（用于内部自定义 JSON 的 changedColumns）。
     *
     * @param array JSON 数组
     * @return 列名集合，入参为空时返回空集合
     */
    private Set<String> toColumnNames(JSONArray array) {
        if (array == null || array.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> result = new LinkedHashSet<>(array.size());
        for (Object item : array) {
            if (item != null) {
                result.add(String.valueOf(item));
            }
        }
        return Collections.unmodifiableSet(result);
    }
}
