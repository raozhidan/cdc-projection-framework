package com.lsym.infrastructure.cdc.projection.redis;

import com.lsym.infrastructure.cdc.projection.autoconfigure.CdcProjectionProperties;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRouteRegistry;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorker;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.RebuildInflightProvider;
import com.lsym.infrastructure.cdc.projection.worker.CdcProjectionWorkerLifecycle;
import org.springframework.data.redis.core.StringRedisTemplate;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.SmartInitializingSingleton;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Redis 通知监听器生命周期。
 *
 * <p>Spring 单例初始化完成后（此时 {@link ProjectionRouteRegistry} 已收集到全部
 * 投影描述符）启动每投影一个 BLPOP 守护线程；容器关闭时停止。</p>
 *
 * @author lsym
 */
@Slf4j
public class RedisNotificationLifecycle implements SmartInitializingSingleton, AutoCloseable {

    private final StringRedisTemplate redis;
    private final CdcProjectionProperties properties;
    private final ProjectionTrigger trigger;
    private final ProjectionRouteRegistry registry;
    private final ProjectionTaskStore taskStore;
    private final CdcProjectionWorkerLifecycle workerLifecycle;
    private final String claimOwner;
    private final RebuildInflightProvider rebuildInflight;
    private volatile RedisNotifyListener listener;

    public RedisNotificationLifecycle(StringRedisTemplate redis,
                                       CdcProjectionProperties properties,
                                       ProjectionTrigger trigger,
                                       ProjectionRouteRegistry registry,
                                       ProjectionTaskStore taskStore,
                                       CdcProjectionWorkerLifecycle workerLifecycle,
                                       String claimOwner,
                                       RebuildInflightProvider rebuildInflight) {
        this.redis = redis;
        this.properties = properties;
        this.trigger = trigger;
        this.registry = registry;
        this.taskStore = taskStore;
        this.workerLifecycle = workerLifecycle;
        this.claimOwner = claimOwner;
        this.rebuildInflight = rebuildInflight;
    }

    @Override
    public void afterSingletonsInstantiated() {
        List<String> codes = new ArrayList<>(registry.projectionCodes());
        if (codes.isEmpty()) {
            log.info( "Redis 通知监听跳过：无已注册投影");
            return;
        }
        Map<String, ProjectionWorker> workers = workerLifecycle.getWorkerByProjectionCode();
        RedisNotifyListener l = new RedisNotifyListener(
                redis,
                properties.getRedis().getNamespace(),
                trigger,
                codes,
                properties.getNotify().getListenerRetryBackoffMillis(),
                taskStore,
                workers::get,
                claimOwner,
                properties.getWorker().getLeaseSeconds(),
                rebuildInflight);
        l.start();
        this.listener = l;
    }

    @Override
    public void close() {
        RedisNotifyListener l = this.listener;
        if (l != null) {
            l.stop();
        }
    }
}
