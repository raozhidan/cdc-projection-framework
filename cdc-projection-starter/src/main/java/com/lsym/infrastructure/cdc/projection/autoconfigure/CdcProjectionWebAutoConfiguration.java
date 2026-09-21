package com.lsym.infrastructure.cdc.projection.autoconfigure;

import com.lsym.infrastructure.cdc.projection.observability.CdcProjectionAdminEndpoint;
import com.lsym.infrastructure.cdc.projection.observability.CdcProjectionStatusEndpoint;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionTaskReplayer;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.web.bind.annotation.RestController;

/**
 * CDC 投影 Web 观测自动装配。
 *
 * <p>仅在应用具备 spring-web 能力时注册 {@code /actuator/cdc-projection/status}
 * 状态查询端点（{@code spring-web} 在本模块是 optional 依赖，
 * 端点必须被 {@code @ConditionalOnClass(RestController.class)} 守卫，
 * 否则无 Web 上下文时加载会失败）。</p>
 *
 * <p>状态查询端点只读不写，按状态统计任务条数并标记截断，不暴露业务数据。</p>
 *
 * <p>失败/死信任务列表与重放端点属于<b>写操作</b>，仅在
 * {@code lsym.cdc.projection.admin.enabled=true} 时装配，默认关闭。</p>
 *
 * @author lsym
 */
@AutoConfiguration(after = {
        CdcProjectionRedisAutoConfiguration.class,
        CdcProjectionReconcileAutoConfiguration.class
})
@ConditionalOnWebApplication
@ConditionalOnClass(RestController.class)
@ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX, name = "enabled",
        havingValue = "true", matchIfMissing = true)
@ConditionalOnBean(ProjectionTaskStore.class)
public class CdcProjectionWebAutoConfiguration {

    /**
     * 投影任务状态查询端点。
     *
     * <p>不独立注册扫描线程，跟随请求按需查询；端点自身不维护状态。</p>
     *
     * @param taskStore 任务存储
     * @return 状态查询端点
     */
    @Bean
    @ConditionalOnMissingBean
    public CdcProjectionStatusEndpoint cdcProjectionStatusEndpoint(ProjectionTaskStore taskStore) {
        return new CdcProjectionStatusEndpoint(taskStore);
    }

    /**
     * 运维管理端点：失败 / 死信任务列表与重放。
     *
     * <p>默认不装配。开启 {@code lsym.cdc.projection.admin.enabled=true} 后才注册，
     * 且要求容器已存在 {@link ProjectionTaskReplayer}（由对账自愈装配提供）。
     * 重放是写操作，应在网关或安全层限制访问来源。</p>
     *
     * @param replayer   任务重放器
     * @param properties 框架配置
     * @return 运维管理端点
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(ProjectionTaskReplayer.class)
    @ConditionalOnProperty(prefix = CdcProjectionProperties.PREFIX + ".admin",
            name = "enabled", havingValue = "true")
    public CdcProjectionAdminEndpoint cdcProjectionAdminEndpoint(ProjectionTaskReplayer replayer,
                                                                CdcProjectionProperties properties) {
        return new CdcProjectionAdminEndpoint(replayer, properties.getAdmin().getMaxLimit());
    }
}