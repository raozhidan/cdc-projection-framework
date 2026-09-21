package com.lsym.infrastructure.cdc.projection.redis;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link RedisProjectionNotifier} 单元测试。
 *
 * <p>验证 LPUSH 通知 list 的 member 格式、null 入参短路、Redis 异常降级不抛。</p>
 *
 * @author lsym
 */
class RedisProjectionNotifierTest {

    private StringRedisTemplate redis;
    private ListOperations<String, String> listOps;
    private RedisProjectionNotifier notifier;

    private static final String NS = "cdc:projection";
    private static final String KEY = "cdc:projection:notify:order";

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        listOps = mock(ListOperations.class);
        when(redis.opsForList()).thenReturn(listOps);
        notifier = new RedisProjectionNotifier(redis, NS);
    }

    @Test
    @DisplayName("notifyReady：LPUSH member={tenant}:{aggregateId} 到 notify list")
    void pushesMemberToNotifyList() {
        notifier.notifyReady("order", 42L, "ORD-1");

        verify(listOps).leftPush(KEY, "42:ORD-1");
    }

    @Test
    @DisplayName("notifyReady：tenantId 为 0 也正常推送")
    void pushesWithZeroTenant() {
        notifier.notifyReady("order", 0L, "X");
        verify(listOps).leftPush("cdc:projection:notify:order", "0:X");
    }

    @Test
    @DisplayName("notifyReady：任一参数为 null 短路不推送")
    void nullArgsSkip() {
        notifier.notifyReady(null, 42L, "ORD-1");
        notifier.notifyReady("order", null, "ORD-1");
        notifier.notifyReady("order", 42L, null);

        verify(listOps, never()).leftPush(anyString(), anyString());
    }

    @Test
    @DisplayName("notifyReady：Redis 异常降级不抛，由周期扫描兜底")
    void redisExceptionSwallowed() {
        when(listOps.leftPush(eq(KEY), anyString())).thenThrow(new RuntimeException("down"));
        notifier.notifyReady("order", 42L, "ORD-1");
        // 不抛即通过
    }

    @Test
    @DisplayName("构造校验：redis 为空抛 IllegalArgumentException")
    void constructorValidates() {
        assertThrows(IllegalArgumentException.class,
                () -> new RedisProjectionNotifier(null, NS));
    }

    @Test
    @DisplayName("NOOP 实现：所有方法无副作用")
    void noopIsSafe() {
        // ProjectionNotifier.NOOP 不应抛异常
        com.lsym.infrastructure.cdc.projection.spi.ProjectionNotifier.NOOP
                .notifyReady("order", 42L, "ORD-1");
    }
}
