package com.lsym.infrastructure.cdc.projection.spi;

import java.util.Map;

/**
 * MIRROR 模式 Binlog 行镜像快照存储 SPI。
 *
 * <p>登记成功后把 afterImage 写入跨实例可见的存储，Worker 领取任务后优先从这里读取，
 * 避免回源。快照易失，未命中时 SnapshotLoader 必须降级为源库回读。</p>
 *
 * <p>语义约定（binlog row image=FULL）：同一 (projectionCode, tenantId, aggregateId)
 * 的 afterImage 以列为单位整体替换，后到的全列镜像覆盖先前镜像。</p>
 *
 * <p>上下文扩展：{@link #putContext} / {@link #getContext} 在 afterImage 之外额外携带
 * 变更表名与变更类型，供增量聚合加载器跨实例领取时还原 {@link CdcEventHolder.EventContext}。
 * 默认实现退化为只存 afterImage（表名/变更类型丢失，调用方需自行兜底），
 * Redis 等实现应覆盖以保留完整上下文。</p>
 *
 * @author lsym
 */
public interface SnapshotEventStore {

    /**
     * 空实现，不缓存任何快照。用于未开启跨实例通知时保持 SPI 非空。
     */
    SnapshotEventStore NOOP = new SnapshotEventStore() {
        @Override
        public void put(String projectionCode, Long tenantId, String aggregateId,
                        Map<String, Object> afterImage) {
        }

        @Override
        public Map<String, Object> get(String projectionCode, Long tenantId, String aggregateId) {
            return null;
        }

        @Override
        public void remove(String projectionCode, Long tenantId, String aggregateId) {
        }
    };

    /**
     * 写入/覆盖 afterImage。实现必须保证整体替换语义（不做列级 merge）。
     *
     * @param projectionCode 投影编码
     * @param tenantId       租户
     * @param aggregateId    聚合根
     * @param afterImage     Binlog 全列 afterImage，非空
     */
    void put(String projectionCode, Long tenantId, String aggregateId,
             Map<String, Object> afterImage);

    /**
     * 读取快照。不存在或已过期返回 null。
     */
    Map<String, Object> get(String projectionCode, Long tenantId, String aggregateId);

    /**
     * 任务完成后清理快照。
     */
    void remove(String projectionCode, Long tenantId, String aggregateId);

    /**
     * 写入携带变更表名与变更类型的完整事件上下文。
     *
     * <p>默认实现退化为只存 afterImage（表名与变更类型丢失），
     * 供未升级的实现保持后向兼容；跨实例增量场景应覆盖此方法保留完整上下文。</p>
     *
     * @param projectionCode 投影编码
     * @param tenantId       租户
     * @param aggregateId    聚合根
     * @param table          变更源表名
     * @param changeType     变更类型（INSERT/UPDATE/DELETE 等）
     * @param afterImage     Binlog 全列 afterImage，非空
     */
    default void putContext(String projectionCode, Long tenantId, String aggregateId,
                            String table, String changeType,
                            Map<String, Object> afterImage) {
        put(projectionCode, tenantId, aggregateId, afterImage);
    }

    /**
     * 读取完整事件上下文。不存在或已过期返回 null。
     *
     * <p>默认实现退化为只返回 afterImage（table 与 changeType 为 null），
     * 调用方需对 null table 做兜底（如从 afterImage 列名推断或退化全量）。</p>
     */
    default EventContextSnapshot getContext(String projectionCode, Long tenantId, String aggregateId) {
        Map<String, Object> afterImage = get(projectionCode, tenantId, aggregateId);
        return afterImage == null ? null
                : new EventContextSnapshot(null, null, afterImage);
    }

    /**
     * 跨实例快照上下文快照值：变更表名、变更类型、afterImage。
     */
    record EventContextSnapshot(String table, String changeType, Map<String, Object> afterImage) {
    }
}
