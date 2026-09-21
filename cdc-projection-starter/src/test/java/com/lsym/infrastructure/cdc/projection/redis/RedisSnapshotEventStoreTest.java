package com.lsym.infrastructure.cdc.projection.redis;

import com.lsym.infrastructure.cdc.projection.spi.SnapshotEventStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link RedisSnapshotEventStore} 单元测试。
 *
 * <p>使用 mock 的 {@link StringRedisTemplate} 与 {@code HashOperations} 验证：
 * put 整体替换（DEL+HSET+EXPIRE）、get 反序列化、remove 清理、空 afterImage 短路、
 * null 值过滤、Redis 异常降级不抛。</p>
 *
 * @author lsym
 */
class RedisSnapshotEventStoreTest {

    private StringRedisTemplate redis;
    private HashOperations<String, Object, Object> hashOps;
    private RedisSnapshotEventStore store;

    private static final String NS = "cdc:projection";
    private static final String KEY = "cdc:projection:snapshot:order:42:ORD-1";

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        hashOps = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        store = new RedisSnapshotEventStore(redis, NS, 300L);
    }

    @Test
    @DisplayName("put：DEL + HSET + EXPIRE 三步写整体替换")
    void putWritesDeltaHashAndExpire() {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("order_id", 1L);
        after.put("status", "PAID");

        store.put("order", 42L, "ORD-1", after);

        verify(redis).delete(KEY);
        verify(hashOps).putAll(eq(KEY), anyMap());
        verify(redis).expire(KEY, 300L, TimeUnit.SECONDS);
    }

    @Test
    @DisplayName("put：null 值字段被过滤，不写入 Hash")
    void putSkipsNullValues() {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("order_id", 1L);
        after.put("nullable_col", null);

        store.put("order", 42L, "ORD-1", after);

        Map<String, String> expected = new HashMap<>();
        expected.put("order_id", "1");
        verify(hashOps).putAll(eq(KEY), eq(expected));
    }

    @Test
    @DisplayName("put：空 afterImage 短路，不触发任何 Redis 操作")
    void putEmptyAfterImageSkips() {
        store.put("order", 42L, "ORD-1", new HashMap<>());
        store.put("order", 42L, "ORD-1", null);

        verify(redis, never()).delete(anyString());
        verify(hashOps, never()).putAll(anyString(), anyMap());
    }

    @Test
    @DisplayName("put：所有值均为 null 时不写 Redis")
    void putAllNullValuesSkips() {
        Map<String, Object> after = new HashMap<>();
        after.put("a", null);
        after.put("b", null);

        store.put("order", 42L, "ORD-1", after);

        verify(redis, never()).delete(anyString());
        verify(hashOps, never()).putAll(anyString(), anyMap());
    }

    @Test
    @DisplayName("get：HGETALL 反序列化为 Map<String,Object>")
    void getReturnsAfterImage() {
        Map<Object, Object> raw = new HashMap<>();
        raw.put("order_id", "1");
        raw.put("status", "PAID");
        when(hashOps.entries(KEY)).thenReturn(raw);

        Map<String, Object> result = store.get("order", 42L, "ORD-1");

        assertEquals(2, result.size());
        assertEquals("1", result.get("order_id"));
        assertEquals("PAID", result.get("status"));
    }

    @Test
    @DisplayName("get：key 不存在返回 null")
    void getMissingReturnsNull() {
        when(hashOps.entries(KEY)).thenReturn(new HashMap<>());

        assertNull(store.get("order", 42L, "ORD-1"));
    }

    @Test
    @DisplayName("get：Redis 异常降级返回 null，不抛")
    void getRedisExceptionReturnsNull() {
        when(hashOps.entries(KEY)).thenThrow(new RuntimeException("connection refused"));

        assertNull(store.get("order", 42L, "ORD-1"));
    }

    @Test
    @DisplayName("remove：DEL key")
    void removeDeletesKey() {
        store.remove("order", 42L, "ORD-1");
        verify(redis).delete(KEY);
    }

    @Test
    @DisplayName("put：Redis 异常降级不抛，由调用方回源")
    void putRedisExceptionSwallowed() {
        doThrow(new RuntimeException("down")).when(redis).delete(anyString());

        Map<String, Object> after = new HashMap<>();
        after.put("order_id", 1L);
        store.put("order", 42L, "ORD-1", after);
        // 不抛即通过
    }

    @Test
    @DisplayName("构造校验：redis 为空或 ttl<=0 抛 IllegalArgumentException")
    void constructorValidates() {
        assertThrows(IllegalArgumentException.class,
                () -> new RedisSnapshotEventStore(null, NS, 300L));
        assertThrows(IllegalArgumentException.class,
                () -> new RedisSnapshotEventStore(redis, NS, 0L));
    }

    @Test
    @DisplayName("key 命名：包含 projection/tenant/aggregateId")
    void keyNaming() {
        RedisProjectionKeys keys = new RedisProjectionKeys(NS);
        assertEquals(KEY, keys.snapshotKey("order", 42L, "ORD-1"));
    }

    @Test
    @DisplayName("putContext：表名与变更类型存入保留字段，与 afterImage 列一同 HSET")
    void putContextStoresTableAndChangeType() {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("order_id", 1L);
        after.put("status", "PAID");

        store.putContext("order", 42L, "ORD-1", "oms.order_header", "UPDATE", after);

        org.mockito.ArgumentCaptor<Map<String, String>> captor =
                org.mockito.ArgumentCaptor.forClass(Map.class);
        verify(hashOps).putAll(eq(KEY), captor.capture());
        Map<String, String> written = captor.getValue();
        assertEquals("oms.order_header", written.get(RedisSnapshotEventStore.CONTEXT_TABLE_FIELD));
        assertEquals("UPDATE", written.get(RedisSnapshotEventStore.CONTEXT_CHANGE_TYPE_FIELD));
        assertEquals("1", written.get("order_id"));
        assertEquals("PAID", written.get("status"));
    }

    @Test
    @DisplayName("getContext：还原表名、变更类型与 afterImage")
    void getContextRestoresContext() {
        Map<Object, Object> raw = new HashMap<>();
        raw.put("order_id", "1");
        raw.put("status", "PAID");
        raw.put(RedisSnapshotEventStore.CONTEXT_TABLE_FIELD, "oms.order_header");
        raw.put(RedisSnapshotEventStore.CONTEXT_CHANGE_TYPE_FIELD, "UPDATE");
        when(hashOps.entries(KEY)).thenReturn(raw);

        SnapshotEventStore.EventContextSnapshot ctx = store.getContext("order", 42L, "ORD-1");

        assertEquals("oms.order_header", ctx.table());
        assertEquals("UPDATE", ctx.changeType());
        assertEquals(2, ctx.afterImage().size());
        assertEquals("1", ctx.afterImage().get("order_id"));
    }

    @Test
    @DisplayName("getContext：只存 afterImage 的旧数据 → table/changeType 为 null，afterImage 正常返回")
    void getContextLegacyDataDegradesTable() {
        Map<Object, Object> raw = new HashMap<>();
        raw.put("order_id", "1");
        when(hashOps.entries(KEY)).thenReturn(raw);

        SnapshotEventStore.EventContextSnapshot ctx = store.getContext("order", 42L, "ORD-1");

        assertNull(ctx.table(), "旧数据无 table 字段应为 null");
        assertNull(ctx.changeType(), "旧数据无 changeType 字段应为 null");
        assertEquals("1", ctx.afterImage().get("order_id"));
    }
}
