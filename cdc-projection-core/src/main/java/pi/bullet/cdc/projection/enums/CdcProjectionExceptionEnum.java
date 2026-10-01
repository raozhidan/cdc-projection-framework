package pi.bullet.cdc.projection.enums;

/**
 * CDC 投影框架错误码枚举。
 *
 * <p>错误码前缀语义由枚举名承载（CDC_ 前缀），数字码沿用 {@link CdcErrorCode}
 * 的 Integer 契约。本枚举是错误码目录，供日志、指标与对账报告引用；
 * 需要中断流程时抛运行时异常，不向调用方暴露内部堆栈。</p>
 *
 * @author bullet
 */
public enum CdcProjectionExceptionEnum implements CdcErrorCode {
    /**
     * 配置非法
     */
    CDC_CONFIG_INVALID(2000, "CDC 投影配置非法: {}"), /**
     * 消息命中白名单但路由映射缺失（死信 + 告警 + 该聚合 ALL Scope 补登记）
     */
    CDC_ROUTE_NOT_FOUND(2001, "消息命中白名单但路由映射缺失, 表: {}, 消息坐标: {}"), /**
     * 行数据无法定位聚合根（死信 + 告警 + 触发该表 Reconcile）
     */
    CDC_AGGREGATE_RESOLVE_FAILED(2002, "行数据无法定位聚合根, 表: {}, 消息坐标: {}"), /**
     * 租约 CAS 领取冲突（被他人持有，结束本次扫描不重试）
     */
    CDC_TASK_CLAIM_CONFLICT(2003, "租约 CAS 领取冲突, projectionCode: {}, aggregateId: {}"), /**
     * 领取后租约已过期（放弃执行，等待重新领取）
     */
    CDC_TASK_LEASE_EXPIRED(2004, "领取后租约已过期, projectionCode: {}, aggregateId: {}"), /**
     * 完成时 Revision 已推进（保持待处理并再次追赶）
     */
    CDC_TASK_REVISION_STALE(2005, "完成时 Revision 已推进, projectionCode: {}, aggregateId: {}"), /**
     * 快照读取期间版本变化（丢弃候选，重新排队）
     */
    CDC_SNAPSHOT_DIRTY(2006, "快照读取期间版本变化, projectionCode: {}, aggregateId: {}"), /**
     * Writer Epoch 不匹配（不覆盖，结束旧执行）
     */
    CDC_WRITER_EPOCH_REJECT(2007, "Writer Epoch 不匹配, projectionCode: {}, aggregateId: {}"), /**
     * 旧 Watermark 写入被拒（幂等成功处理，不重试）
     */
    CDC_WRITER_WATERMARK_REJECT(2008, "旧 Watermark 写入被拒, projectionCode: {}, aggregateId: {}"), /**
     * 上游聚合未就绪 DependencyUnresolved（从 CLAIMED 退回 RETRY_WAIT，退避后重试）
     */
    CDC_SNAPSHOT_DEPENDENCY(2009, "上游聚合未就绪, projectionCode: {}, aggregateId: {}"), /**
     * 重试耗尽（标记 FAILED，人工介入）
     */
    CDC_RETRY_EXHAUSTED(2010, "重试耗尽, projectionCode: {}, aggregateId: {}"), /**
     * 投影描述符非法
     */
    CDC_DESCRIPTOR_INVALID(2011, "投影描述符非法, projectionCode: {}, 原因: {}"), /**
     * CDC 消费者初始化失败
     */
    CDC_CONSUMER_INIT_FAIL(2012, "CDC 消费者初始化失败: {}"), /**
     * 投影任务存储未就绪
     */
    CDC_TASK_STORE_NOT_READY(2013, "投影任务存储未就绪: {}"), /**
     * CDC 行变更消息非法
     */
    CDC_MESSAGE_INVALID(2014, "CDC 行变更消息非法: {}");
    /**
     * 错误码
     */
    private final Integer code;
    /**
     * 错误消息模板（{} 占位符）
     */
    private final String message;

    /**
     * 获取模型标识。
     *
     * @return {@link String} 固定返回 CDC
     */
    @Override
    public String getModel() {
        return "CDC";
    }

    /**
     * 错误码
     */
    public Integer getCode() {
        return this.code;
    }

    /**
     * 错误消息模板（{} 占位符）
     */
    public String getMessage() {
        return this.message;
    }

    /**
     * Creates a new {@code CdcProjectionExceptionEnum} instance.
     *
     * @param code 错误码
     * @param message 错误消息模板（{} 占位符）
     */
    CdcProjectionExceptionEnum(final Integer code, final String message) {
        this.code = code;
        this.message = message;
    }
}
