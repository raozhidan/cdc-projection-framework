package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.observability.CdcProjectionHealthIndicator;
import com.lsym.infrastructure.cdc.projection.redis.CdcProjectionLuaScripts;
import com.lsym.infrastructure.cdc.projection.redis.RedisProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * CDC 投影框架 Redis 缓冲层自动装配。
 *
 * <p>当应用存在 {@link RedisConnectionFactory} Bean 时，提供基于 Redis 的
 * {@link ProjectionTaskStore}。优先复用容器中的 {@link StringRedisTemplate}，
 * 不存在时基于连接工厂创建 CDC 专用模板。Lua 脚本由 starter 自包含加载
 * （见 {@link CdcProjectionLuaScripts}），不依赖容器中的脚本 Bean，
 * 避免与其他模块注册的 {@code RedisScript} Bean 产生注入歧义。
 * 过期租约回收内建在每次领取之前
 * （由 {@code lsym.cdc.projection.redis.claimed-gc-enabled} 控制，默认开启），
 * 无需独立的回收调度器。消费方可通过自定义 {@code ProjectionTaskStore} Bean 覆盖默认存储。</p>
 *
 * <p>容器中无 {@link RedisConnectionFactory} Bean 时不注册本配置的任何组件，
 * 主配置在缺少任务存储时以明确报错失败（见 CdcProjectionAutoConfiguration）。</p>
 *
 * <p>健康探测默认开启时注册 {@link CdcProjectionHealthIndicator}，
 * 探测逻辑为对 Redis 执行 PING；由 {@code lsym.cdc.projection.observer.health-enabled}
 * 控制，默认 true。</p>
 *
 * @author lsym
 */
@AutoConfiguration(after = {RedisAutoConfiguration.class})
@EnableConfigurationProperties(CdcProjectionProperties.class)
@ConditionalOnClass(StringRedisTemplate.class)
@ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX, name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class CdcProjectionRedisAutoConfiguration {

    /**
     * 默认 Redis 任务存储。
     *
     * <p>Lua 脚本由 {@link CdcProjectionLuaScripts} 自包含提供，
     * 不从容器按类型注入，避免多脚本 Bean 歧义。</p>
     *
     * @param redisTemplate Redis 模板（由方法级条件保证存在）
     * @param properties    投影配置
     * @return 任务存储
     */
    @Bean
    @ConditionalOnMissingBean(ProjectionTaskStore.class)
    public RedisProjectionTaskStore cdcProjectionTaskStore(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            ObjectProvider<RedisConnectionFactory> connectionFactoryProvider,
            CdcProjectionProperties properties) {
        StringRedisTemplate redisTemplate = resolveStringRedisTemplate(
                redisTemplateProvider, connectionFactoryProvider);
        return createTaskStore(redisTemplate, properties);
    }

    private static RedisProjectionTaskStore createTaskStore(
            StringRedisTemplate redisTemplate,
            CdcProjectionProperties properties) {
        String namespace = properties.getRedis().getNamespace();
        RedisProjectionTaskStore store = new RedisProjectionTaskStore(
                redisTemplate, namespace,
                CdcProjectionLuaScripts.register(),
                CdcProjectionLuaScripts.claim(),
                CdcProjectionLuaScripts.reclaimExpiredLeases(),
                CdcProjectionLuaScripts.renewLease(),
                CdcProjectionLuaScripts.complete(),
                CdcProjectionLuaScripts.markRetry(),
                CdcProjectionLuaScripts.updateStatus());
        store.setDoneTtlSeconds(properties.getRedis().getDoneTtlSeconds());
        store.setClaimBatchSize(properties.getRedis().getClaimBatchSize());
        store.setClaimedGcEnabled(properties.getRedis().isClaimedGcEnabled());
        return store;
    }

    /**
     * 健康探测：对 Redis 执行 PING。
     *
     * <p>通过 {@code StringRedisTemplate} 执行 PING，使用 Spring Data Redis 稳定 API，
     * 不依赖 redis 模块的任何新增方法。</p>
     *
     * @param redisTemplate Redis 模板（由方法级条件保证存在）
     * @param properties    投影配置
     * @return 健康探测器
     */
    @Bean
    @ConditionalOnBean(RedisConnectionFactory.class)
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX + ".observer",
            name = "health-enabled", havingValue = "true", matchIfMissing = true)
    public CdcProjectionHealthIndicator cdcProjectionHealthIndicator(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            ObjectProvider<RedisConnectionFactory> connectionFactoryProvider,
            CdcProjectionProperties properties) {
        StringRedisTemplate redisTemplate = resolveStringRedisTemplate(
                redisTemplateProvider, connectionFactoryProvider);
        return CdcProjectionHealthIndicator.fromRunnable(
                "cdcProjectionRedis",
                () -> redisTemplate.execute((RedisCallback<Boolean>) connection -> {
                    connection.ping();
                    return Boolean.TRUE;
                }),
                properties.getObserver().isHealthEnabled());
    }

    private static StringRedisTemplate resolveStringRedisTemplate(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            ObjectProvider<RedisConnectionFactory> connectionFactoryProvider) {
        StringRedisTemplate redisTemplate = redisTemplateProvider.getIfAvailable();
        if (redisTemplate != null) {
            return redisTemplate;
        }
        RedisConnectionFactory connectionFactory = connectionFactoryProvider.getIfAvailable();
        if (connectionFactory == null) {
            throw new IllegalStateException("CDC 投影默认 Redis 任务存储创建失败："
                    + "容器缺少 StringRedisTemplate 和 RedisConnectionFactory Bean，"
                    + "请提供 Redis 连接（spring-boot-starter-data-redis），或自定义 ProjectionTaskStore Bean，"
                    + "或设置 lsym.cdc.projection.enabled=false 禁用");
        }
        StringRedisTemplate fallback = new StringRedisTemplate(connectionFactory);
        fallback.afterPropertiesSet();
        return fallback;
    }
}
