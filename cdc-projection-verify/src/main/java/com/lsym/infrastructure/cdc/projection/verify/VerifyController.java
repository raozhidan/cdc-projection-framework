package com.lsym.infrastructure.cdc.projection.verify;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.model.SourceCoordinates;
import com.lsym.infrastructure.cdc.projection.jdbc.SnapshotNode;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.apis.ClientException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 验证触发接口。
 *
 * <p>提供源表写入、事件投递与读表查询三个入口，用于驱动并观测端到端链路。
 * 本控制器仅用于本地验证，不是生产接口。</p>
 *
 * @author lsym
 */
@Slf4j
@RestController
@RequestMapping("/verify")
public class VerifyController {

    /**
     * 事件投递器提供者（未配置 MQ 接入点时不装配）
     */
    private final ObjectProvider<CdcEventPublisher> publisherProvider;

    /**
     * 投影任务登记器，用于绕过 MQ 直接驱动登记链路
     */
    private final ProjectionRegistrar registrar;

    /**
     * 一致快照回读 SPI，用于 CAS 分支探针
     */
    private final ObjectProvider<SnapshotLoader<SnapshotNode>> snapshotLoaderProvider;

    /**
     * 读表写入 SPI，用于 CAS 分支探针
     */
    private final ObjectProvider<QueryWriter<SnapshotNode>> queryWriterProvider;

    /**
     * 源库 JdbcTemplate
     */
    private final JdbcTemplate sourceJdbcTemplate;

    /**
     * 读库 JdbcTemplate
     */
    private final JdbcTemplate queryJdbcTemplate;

    /**
     * 构造验证控制器。
     *
     * @param publisherProvider  事件投递器提供者
     * @param registrar          投影任务登记器
     * @param sourceJdbcTemplate 源库 JdbcTemplate
     * @param queryJdbcTemplate  读库 JdbcTemplate
     */
    public VerifyController(ObjectProvider<CdcEventPublisher> publisherProvider,
                            ProjectionRegistrar registrar,
                             ObjectProvider<SnapshotLoader<SnapshotNode>> snapshotLoaderProvider,
                             ObjectProvider<QueryWriter<SnapshotNode>> queryWriterProvider,
                            @Qualifier("sourceJdbcTemplate") JdbcTemplate sourceJdbcTemplate,
                            @Qualifier("queryJdbcTemplate") JdbcTemplate queryJdbcTemplate) {
        this.publisherProvider = publisherProvider;
        this.registrar = registrar;
        this.snapshotLoaderProvider = snapshotLoaderProvider;
        this.queryWriterProvider = queryWriterProvider;
        this.sourceJdbcTemplate = sourceJdbcTemplate;
        this.queryJdbcTemplate = queryJdbcTemplate;
    }

    /**
     * 直接调用 QueryWriter 写入指定水位，用于验证 CAS 的幂等与旧水位拒绝分支。
     *
     * <p>登记链路的 Task Revision 单调递增，CAS 永远通过，因此
     * {@code idempotent} 与 {@code staleRejected} 两条分支无法经由 Registrar 触发，
     * 只能由本探针显式传入陈旧或相等水位来验证。</p>
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param revision      候选 Task Revision
     * @param writerEpoch   候选 Writer Epoch
     * @return 写入判定结果
     */
    @PostMapping("/probe-cas")
    public Map<String, Object> probeCas(@RequestParam Long tenantId,
                                        @RequestParam String fulfillmentNo,
                                        @RequestParam Long revision,
                                        @RequestParam(defaultValue = "0") Integer writerEpoch) {
        SnapshotLoader<SnapshotNode> loader = resolveSnapshotLoader();
        SnapshotResult<SnapshotNode> snapshotResult =
                loader.load(tenantId, fulfillmentNo);
        if (snapshotResult.getOutcome() != SnapshotOutcome.READY) {
            Map<String, Object> failure = new LinkedHashMap<>();
            failure.put("snapshotOutcome", String.valueOf(snapshotResult.getOutcome()));
            return failure;
        }

        SnapshotNode snapshot = snapshotResult.getSnapshot();
        QueryWriter<SnapshotNode> writer = resolveQueryWriter();
        ProjectionWriteResult writeResult = writer.write(tenantId, fulfillmentNo, snapshot,
                snapshotResult.getOwnerVersion(), revision, writerEpoch);

        log.info( "CAS 探针写入完成, fulfillmentNo={}, revision={}, epoch={}, outcome={}",
                fulfillmentNo, revision, writerEpoch, writeResult.getOutcome());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("outcome", String.valueOf(writeResult.getOutcome()));
        result.put("applied", writeResult.isApplied());
        result.put("candidateRevision", revision);
        result.put("candidateWriterEpoch", writerEpoch);
        return result;
    }

    /**
     * 直接构造行变更事件并登记，绕过 MQ 消费入口。
     *
     * <p>用于在 MQ topic 尚未开通的环境下验证
     * 「路由 → 登记 → Redis 缓冲层 → Worker → 一致快照 → CAS 写读表」主链路。</p>
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param changeType    变更类型 INSERT/UPDATE/DELETE
     * @param status        状态码
     * @param version       Owner Version
     * @return 登记结果，含登记成功的投影任务条数
     */
    @PostMapping("/register-direct")
    public Map<String, Object> registerDirect(@RequestParam Long tenantId,
                                              @RequestParam String fulfillmentNo,
                                              @RequestParam(defaultValue = "UPDATE") String changeType,
                                              @RequestParam Integer status,
                                              @RequestParam Long version) {
        Map<String, Object> afterImage = new LinkedHashMap<>();
        afterImage.put("tenant_id", tenantId);
        afterImage.put("fulfillment_no", fulfillmentNo);
        afterImage.put("status", status);
        afterImage.put("version", version);

        Set<String> changedColumns = new LinkedHashSet<>(List.of("status", "version"));

        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .sourceCoordinates(SourceCoordinates.builder()
                        .database("oms_fulfillment")
                        .logfileName("verify-direct.000001")
                        .logfileOffset(System.nanoTime())
                        .timestamp(System.currentTimeMillis())
                        .build())
                .database("oms_fulfillment")
                .schema("oms_fulfillment")
                .table(FulfillmentProjectionDefinition.SOURCE_TABLE)
                .changeType(ChangeType.valueOf(changeType.trim().toUpperCase()))
                .afterImage(afterImage)
                .changedColumns(changedColumns)
                .build();

        int registered = registrar.register(event);
        log.info( "直接登记完成, fulfillmentNo={}, changeType={}, version={}, 登记条数={}",
                fulfillmentNo, changeType, version, registered);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("registered", registered);
        result.put("fulfillmentNo", fulfillmentNo);
        result.put("version", version);
        return result;
    }

    /**
     * 源表更新状态后直接登记，绕过 MQ 消费入口。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param newStatus     变更后状态码
     * @return 登记结果，含变更前后版本
     */
    @PostMapping("/update-and-register")
    public Map<String, Object> updateAndRegister(@RequestParam Long tenantId,
                                                 @RequestParam String fulfillmentNo,
                                                 @RequestParam Integer newStatus) {
        Map<String, Object> before = querySourceRow(tenantId, fulfillmentNo);
        if (before == null) {
            throw new IllegalStateException("源表聚合不存在: " + fulfillmentNo);
        }
        long beforeVersion = ((Number) before.get("version")).longValue();

        sourceJdbcTemplate.update(
                "UPDATE oms_fulfillment.oms_fulfillment_order "
                        + "SET status = ?, version = version + 1 "
                        + "WHERE tenant_id = ? AND fulfillment_no = ?",
                newStatus, tenantId, fulfillmentNo);

        Map<String, Object> after = querySourceRow(tenantId, fulfillmentNo);
        long afterVersion = ((Number) after.get("version")).longValue();

        Map<String, Object> registerResult =
                registerDirect(tenantId, fulfillmentNo, "UPDATE", newStatus, afterVersion);

        log.info( "源表已更新并直接登记, fulfillmentNo={}, version {}->{}",
                fulfillmentNo, beforeVersion, afterVersion);

        Map<String, Object> result = new LinkedHashMap<>();
        result.putAll(registerResult);
        result.put("beforeVersion", beforeVersion);
        result.put("afterVersion", afterVersion);
        return result;
    }

    /**
     * 投递 INSERT 行变更事件。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param status        状态码
     * @param version       Owner Version
     * @return 投递结果
     * @throws ClientException MQ 发送失败时抛出
     */
    @PostMapping("/publish-insert")
    public Map<String, Object> publishInsert(@RequestParam Long tenantId,
                                             @RequestParam String fulfillmentNo,
                                             @RequestParam Integer status,
                                             @RequestParam Long version) throws ClientException {
        String messageId = resolvePublisher().publishInsert(tenantId, fulfillmentNo, status, version);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("messageId", messageId);
        return result;
    }

    /**
     * 源表更新状态并投递 UPDATE 行变更事件。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @param newStatus     变更后状态码
     * @return 投递结果，含变更前后版本
     * @throws ClientException MQ 发送失败时抛出
     */
    @PostMapping("/update-and-publish")
    public Map<String, Object> updateAndPublish(@RequestParam Long tenantId,
                                                @RequestParam String fulfillmentNo,
                                                @RequestParam Integer newStatus) throws ClientException {
        Map<String, Object> before = querySourceRow(tenantId, fulfillmentNo);
        if (before == null) {
            throw new IllegalStateException("源表聚合不存在: " + fulfillmentNo);
        }
        int beforeStatus = ((Number) before.get("status")).intValue();
        long beforeVersion = ((Number) before.get("version")).longValue();

        sourceJdbcTemplate.update(
                "UPDATE oms_fulfillment.oms_fulfillment_order "
                        + "SET status = ?, version = version + 1 "
                        + "WHERE tenant_id = ? AND fulfillment_no = ?",
                newStatus, tenantId, fulfillmentNo);

        Map<String, Object> after = querySourceRow(tenantId, fulfillmentNo);
        long afterVersion = ((Number) after.get("version")).longValue();

        String messageId = resolvePublisher().publishUpdate(tenantId, fulfillmentNo,
                beforeStatus, beforeVersion, newStatus, afterVersion,
                List.of("status", "version"));

        log.info( "源表已更新并投递事件, fulfillmentNo={}, version {}->{}",
                fulfillmentNo, beforeVersion, afterVersion);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("messageId", messageId);
        result.put("beforeVersion", beforeVersion);
        result.put("afterVersion", afterVersion);
        return result;
    }

    /**
     * 查询读表投影结果。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @return 读表行数据
     */
    @PostMapping("/query-read-table")
    public List<Map<String, Object>> queryReadTable(@RequestParam Long tenantId,
                                                    @RequestParam String fulfillmentNo) {
        return queryJdbcTemplate.queryForList(
                "SELECT tenant_id, fulfillment_no, store_code, status, status_text, total_amount, "
                        + "applied_owner_version, applied_revision, applied_writer_epoch, projected_at "
                        + "FROM oms_fulfillment_query.oms_fulfillment_order_forward_query "
                        + "WHERE tenant_id = ? AND fulfillment_no = ?",
                tenantId, fulfillmentNo);
    }

    /**
     * 查询源表行。
     *
     * @param tenantId      租户
     * @param fulfillmentNo 叫货单号
     * @return 源表行数据，不存在返回 null
     */
    private Map<String, Object> querySourceRow(Long tenantId, String fulfillmentNo) {
        List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList(
                "SELECT status, version FROM oms_fulfillment.oms_fulfillment_order "
                        + "WHERE tenant_id = ? AND fulfillment_no = ?",
                tenantId, fulfillmentNo);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private SnapshotLoader<SnapshotNode> resolveSnapshotLoader() {
        SnapshotLoader<SnapshotNode> loader = snapshotLoaderProvider.getIfAvailable();
        if (loader == null) {
            throw new IllegalStateException("未找到 SnapshotLoader");
        }
        return loader;
    }

    private QueryWriter<SnapshotNode> resolveQueryWriter() {
        QueryWriter<SnapshotNode> writer = queryWriterProvider.getIfAvailable();
        if (writer == null) {
            throw new IllegalStateException("未找到 QueryWriter");
        }
        return writer;
    }

    /**
     * 解析事件投递器。未配置 MQ 接入点时给出明确的配置指引。
     *
     * @return 事件投递器
     */
    private CdcEventPublisher resolvePublisher() {
        CdcEventPublisher publisher = publisherProvider.getIfAvailable();
        if (publisher == null) {
            throw new IllegalStateException("未装配 CdcEventPublisher：请配置 "
                    + "lsym.cdc.projection.consumer.endpoints 指向可用的 RocketMQ 接入点");
        }
        return publisher;
    }
}
