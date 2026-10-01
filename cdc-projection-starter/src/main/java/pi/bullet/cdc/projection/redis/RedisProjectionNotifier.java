package pi.bullet.cdc.projection.redis;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import pi.bullet.cdc.projection.spi.ProjectionNotifier;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * 基于 Redis List 的跨实例通知发布者。
 *
 * <p>LPUSH {@code notify:{projection}} 一条 {@code {tenantId}:{aggregateId}}，
 * {@code RedisNotifyListener} 在其他节点 BLPOP 该 list 后唤醒 Worker。
 * 同一任务短时间多次登记会在 list 中堆积重复 member，消费端通过
 * {@code taskStore.claim} 的状态 CAS 自然去重，不做额外 LREM 以避免 O(n)。</p>
 *
 * <p>发布失败仅告警，周期扫描作为兜底保证最终处理。</p>
 *
 * @author bullet
 */
public class RedisProjectionNotifier implements ProjectionNotifier {
    private static final Logger log = LoggerFactory.getLogger(RedisProjectionNotifier.class);
    private final StringRedisTemplate redis;
    private final RedisProjectionKeys keys;

    public RedisProjectionNotifier(StringRedisTemplate redis, String namespace) {
        if (redis == null) {
            throw new IllegalArgumentException("StringRedisTemplate 不能为空");
        }
        this.redis = redis;
        this.keys = new RedisProjectionKeys(namespace);
    }

    @Override
    public void notifyReady(String projectionCode, Long tenantId, String aggregateId) {
        if (projectionCode == null || tenantId == null || aggregateId == null) {
            return;
        }
        String key = keys.notifyKey(projectionCode);
        String member = RedisProjectionKeys.member(tenantId, aggregateId);
        try {
            redis.opsForList().leftPush(key, member);
        } catch (RuntimeException e) {
            log.warn("投影就绪通知发布失败将依赖周期扫描兜底, key={}, member={}, 异常={}", key, member, e.getMessage());
        }
    }
}
