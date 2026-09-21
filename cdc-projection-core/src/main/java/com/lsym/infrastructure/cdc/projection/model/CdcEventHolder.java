package com.lsym.infrastructure.cdc.projection.model;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * CDC 行变更事件缓存，桥接登记端与 Worker 执行端。
 *
 * <p>登记时把事件上下文（表名、变更类型、afterImage）缓存起来，
 * Worker 领取后取出用于增量写入或全量回退。缓存为进程内易失存储，
 * 使用 Caffeine 自动过期机制，避免内存泄漏风险。</p>
 *
 * <p><b>容量保护</b>：最大容量 100,000 条，超出后按 LRU 淘汰。
 * TTL 5 分钟，高峰期每秒 1000 个事件约占用 50-100MB 内存。</p>
 *
 * @author lsym
 */
public final class CdcEventHolder {

    private static final long DEFAULT_TTL_MINUTES = 5L;
    private static final int MAX_CACHE_SIZE = 100_000;

    private static final Cache<String, EventContext> CACHE = Caffeine.newBuilder()
            .expireAfterWrite(DEFAULT_TTL_MINUTES, TimeUnit.MINUTES)
            .maximumSize(MAX_CACHE_SIZE)
            .recordStats()
            .build();

    private CdcEventHolder() {}

    /**
     * 缓存完整事件上下文。
     */
    public static void put(String projectionCode, Long tenantId, String aggregateId,
                           String table, String changeType, Map<String, Object> afterImage) {
        String key = key(projectionCode, tenantId, aggregateId);
        CACHE.put(key, new EventContext(table, changeType, afterImage));
    }

    /**
     * 获取缓存的事件上下文，不存在或已过期返回 null。
     */
    public static EventContext get(String projectionCode, Long tenantId, String aggregateId) {
        String key = key(projectionCode, tenantId, aggregateId);
        return CACHE.getIfPresent(key);
    }

    public static void remove(String projectionCode, Long tenantId, String aggregateId) {
        CACHE.invalidate(key(projectionCode, tenantId, aggregateId));
    }

    /**
     * 获取缓存统计信息（命中率、淘汰数等），用于监控。
     */
    public static CacheStats getStats() {
        com.github.benmanes.caffeine.cache.stats.CacheStats stats = CACHE.stats();
        return new CacheStats(
                CACHE.estimatedSize(),
                stats.hitRate(),
                stats.evictionCount(),
                stats.hitCount(),
                stats.missCount()
        );
    }

    /**
     * 清空所有缓存（仅用于测试）。
     */
    public static void clear() {
        CACHE.invalidateAll();
    }

    private static String key(String projectionCode, Long tenantId, String aggregateId) {
        return projectionCode + ":" + tenantId + ":" + aggregateId;
    }

    /**
     * 事件上下文：变更表名、变更类型、afterImage。
     */
    public record EventContext(
            String table,
            String changeType,
            Map<String, Object> afterImage
    ) {
        public boolean isDelete() {
            return "DELETE".equalsIgnoreCase(changeType);
        }
        public boolean isChildTable() {
            // 这里只保存原始变更表名，具体命中角色由 Loader 按 ProjectionGraph 源索引判断。
            return table != null;
        }
    }

    /**
     * 缓存统计信息。
     */
    public record CacheStats(
            long size,
            double hitRate,
            long evictionCount,
            long hitCount,
            long missCount
    ) {
    }
}
