package com.lsym.infrastructure.cdc.projection.redis;

import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore.EventContextSnapshot;
import org.springframework.data.redis.core.StringRedisTemplate;
import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 基于 Redis Hash 的 MIRROR 快照存储。
 *
 * <p>Key = snapshot:{projection}:{tenant}:{aggregateId}，字段为列名，值用
 * {@code String.valueOf} 字符串化（afterImage 中的值均来自 JSON 反序列化，
 * 基础类型/字符串/BigDecimal 均可稳定还原为字符串，Loader 再经目标列类型 coerce）。</p>
 *
 * <p>写入语义为整体替换：先 DEL 再 HSET，保证列删除能生效。设置 TTL 避免冷数据常驻。</p>
 *
 * @author lsym
 */
@Slf4j
public class RedisSnapshotEventStore implements SnapshotEventStore {

    private final StringRedisTemplate redis;
    private final RedisProjectionKeys keys;
    private final long ttlSeconds;

    /**
     * 上下文字段：变更源表名
     */
    static final String CONTEXT_TABLE_FIELD = "__cdc_table__";

    /**
     * 上下文字段：变更类型
     */
    static final String CONTEXT_CHANGE_TYPE_FIELD = "__cdc_change_type__";

    public RedisSnapshotEventStore(StringRedisTemplate redis, String namespace, long ttlSeconds) {
        if (redis == null) {
            throw new IllegalArgumentException("StringRedisTemplate 不能为空");
        }
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("ttlSeconds 必须大于 0");
        }
        this.redis = redis;
        this.keys = new RedisProjectionKeys(namespace);
        this.ttlSeconds = ttlSeconds;
    }

    @Override
    public void put(String projectionCode, Long tenantId, String aggregateId,
                    Map<String, Object> afterImage) {
        if (afterImage == null || afterImage.isEmpty()) {
            return;
        }
        String key = keys.snapshotKey(projectionCode, tenantId, aggregateId);
        try {
            Map<String, String> fieldValues = new LinkedHashMap<>(afterImage.size());
            for (Map.Entry<String, Object> e : afterImage.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    continue;
                }
                fieldValues.put(e.getKey(), String.valueOf(e.getValue()));
            }
            if (fieldValues.isEmpty()) {
                return;
            }
            redis.delete(key);
            redis.opsForHash().putAll(key, fieldValues);
            redis.expire(key, ttlSeconds, TimeUnit.SECONDS);
        } catch (RuntimeException e) {
            log.warn( "MIRROR 快照写入 Redis 失败将降级回源, projectionCode={}, tenantId={}, aggregateId={}, 异常={}",
                    projectionCode, tenantId, aggregateId, e.getMessage());
        }
    }

    @Override
    public Map<String, Object> get(String projectionCode, Long tenantId, String aggregateId) {
        String key = keys.snapshotKey(projectionCode, tenantId, aggregateId);
        try {
            Map<Object, Object> raw = redis.opsForHash().entries(key);
            if (raw == null || raw.isEmpty()) {
                return null;
            }
            Map<String, Object> result = new HashMap<>(raw.size());
            for (Map.Entry<Object, Object> e : raw.entrySet()) {
                result.put(String.valueOf(e.getKey()), e.getValue());
            }
            return result;
        } catch (RuntimeException e) {
            log.warn( "MIRROR 快照读取 Redis 失败将降级回源, projectionCode={}, tenantId={}, aggregateId={}, 异常={}",
                    projectionCode, tenantId, aggregateId, e.getMessage());
            return null;
        }
    }

    @Override
    public void remove(String projectionCode, Long tenantId, String aggregateId) {
        String key = keys.snapshotKey(projectionCode, tenantId, aggregateId);
        try {
            redis.delete(key);
        } catch (RuntimeException e) {
            log.warn( "MIRROR 快照清理 Redis 失败, key={}, 异常={}", key, e.getMessage());
        }
    }

    /**
     * 写入携带变更表名与变更类型的完整事件上下文。
     *
     * <p>表名与变更类型存入 Hash 的保留字段 {@code __cdc_table__} / {@code __cdc_change_type__}，
     * afterImage 列名若与保留字段冲突以保留字段为准（业务表不应使用该命名）。
     * 与 {@link #put} 共享同一 Key，整体替换语义一致。</p>
     */
    @Override
    public void putContext(String projectionCode, Long tenantId, String aggregateId,
                           String table, String changeType,
                           Map<String, Object> afterImage) {
        if (afterImage == null || afterImage.isEmpty()) {
            return;
        }
        String key = keys.snapshotKey(projectionCode, tenantId, aggregateId);
        try {
            Map<String, String> fieldValues = new LinkedHashMap<>(afterImage.size() + 2);
            for (Map.Entry<String, Object> e : afterImage.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    continue;
                }
                fieldValues.put(e.getKey(), String.valueOf(e.getValue()));
            }
            if (table != null) {
                fieldValues.put(CONTEXT_TABLE_FIELD, table);
            }
            if (changeType != null) {
                fieldValues.put(CONTEXT_CHANGE_TYPE_FIELD, changeType);
            }
            if (fieldValues.isEmpty()) {
                return;
            }
            redis.delete(key);
            redis.opsForHash().putAll(key, fieldValues);
            redis.expire(key, ttlSeconds, TimeUnit.SECONDS);
        } catch (RuntimeException e) {
            log.warn( "MIRROR 快照上下文写入 Redis 失败将降级回源, projectionCode={}, tenantId={}, aggregateId={}, 异常={}",
                    projectionCode, tenantId, aggregateId, e.getMessage());
        }
    }

    /**
     * 读取完整事件上下文，还原变更表名与变更类型。
     */
    @Override
    public EventContextSnapshot getContext(String projectionCode, Long tenantId, String aggregateId) {
        String key = keys.snapshotKey(projectionCode, tenantId, aggregateId);
        try {
            Map<Object, Object> raw = redis.opsForHash().entries(key);
            if (raw == null || raw.isEmpty()) {
                return null;
            }
            String table = null;
            String changeType = null;
            Map<String, Object> afterImage = new HashMap<>(raw.size());
            for (Map.Entry<Object, Object> e : raw.entrySet()) {
                String field = String.valueOf(e.getKey());
                if (CONTEXT_TABLE_FIELD.equals(field)) {
                    table = String.valueOf(e.getValue());
                } else if (CONTEXT_CHANGE_TYPE_FIELD.equals(field)) {
                    changeType = String.valueOf(e.getValue());
                } else {
                    afterImage.put(field, e.getValue());
                }
            }
            if (afterImage.isEmpty()) {
                return null;
            }
            return new EventContextSnapshot(table, changeType, afterImage);
        } catch (RuntimeException e) {
            log.warn( "MIRROR 快照上下文读取 Redis 失败将降级回源, projectionCode={}, tenantId={}, aggregateId={}, 异常={}",
                    projectionCode, tenantId, aggregateId, e.getMessage());
            return null;
        }
    }

    Set<String> scanKeysForTest(String pattern) {
        return redis.keys(pattern);
    }
}
