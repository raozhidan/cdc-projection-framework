package com.lsym.infrastructure.cdc.projection.redis;

/** CDC 投影缓冲层 Redis Key 拼装与命名空间。
 *
 * <p>所有 Key 统一前缀 {@code cdc:projection:}，按投影编码隔离命名空间。
 * 唯一键语义 {@code (tenant_id, projection_code, aggregate_id)} 直接编码进 Key 命名空间。</p>
 */
public final class RedisProjectionKeys {

    private final String namespace;

    public RedisProjectionKeys(String namespace) {
        if (!namespace.matches("^[a-zA-Z0-9:_]+$")) {
            throw new IllegalArgumentException("无效的 Redis namespace: " + namespace);
        }
        this.namespace = namespace;
    }

    /** 命名空间前缀 */
    public String getNamespace() {
        return namespace;
    }

    /** 任务 Hash: cdc:projection:task:{projection_code}:{tenant_id}:{aggregate_id} */
    public String taskKey(String projectionCode, Long tenantId, String aggregateId) {
        return String.format("%s:task:%s:%d:%s", namespace, projectionCode, tenantId, aggregateId);
    }

    /** 待领取队列 ZSet: cdc:projection:queue:{projection_code} */
    public String queueKey(String projectionCode) {
        return String.format("%s:queue:%s", namespace, projectionCode);
    }

    /** 已领取索引 Hash: cdc:projection:claimed:{projection_code} */
    public String claimedKey(String projectionCode) {
        return String.format("%s:claimed:%s", namespace, projectionCode);
    }

    /** 失败队列 ZSet: cdc:projection:failed:{projection_code} */
    public String failedKey(String projectionCode) {
        return String.format("%s:failed:%s", namespace, projectionCode);
    }

    /** 死信集合 Set: cdc:projection:dead:{projection_code} */
    public String deadKey(String projectionCode) {
        return String.format("%s:dead:%s", namespace, projectionCode);
    }

    /** 重建进行中集合 Set: cdc:projection:rebuild:inflight:{projection_code} */
    public String rebuildInflightKey(String projectionCode) {
        return String.format("%s:rebuild:inflight:%s", namespace, projectionCode);
    }

    /** 全局 taskId 序列: cdc:projection:idseq */
    public String idSeqKey() {
        return namespace + ":idseq";
    }

    /** taskId → member 反查 Hash: cdc:projection:idmap */
    public String idMapKey() {
        return namespace + ":idmap";
    }

    /** schema 指纹 Key: cdc:projection:schema:{projection_code} */
    public String schemaKey(String projectionCode) {
        return String.format("%s:schema:%s", namespace, projectionCode);
    }

    /** MIRROR 快照 Hash: cdc:projection:snapshot:{projection_code}:{tenant_id}:{aggregate_id} */
    public String snapshotKey(String projectionCode, Long tenantId, String aggregateId) {
        return String.format("%s:snapshot:%s:%d:%s", namespace, projectionCode, tenantId, aggregateId);
    }

    /** 任务事件序列 List: cdc:projection:task:{projection_code}:{tenant_id}:{aggregate_id}:events */
    public String eventsKey(String projectionCode, Long tenantId, String aggregateId) {
        return taskKey(projectionCode, tenantId, aggregateId) + ":events";
    }

    /** 跨实例通知 List（共享队列，BLPOP 竞争）: cdc:projection:notify:{projection_code} */
    public String notifyKey(String projectionCode) {
        return String.format("%s:notify:%s", namespace, projectionCode);
    }

    /** member 格式: {tenant_id}:{aggregate_id} */
    public static String member(Long tenantId, String aggregateId) {
        return tenantId + ":" + aggregateId;
    }
}
