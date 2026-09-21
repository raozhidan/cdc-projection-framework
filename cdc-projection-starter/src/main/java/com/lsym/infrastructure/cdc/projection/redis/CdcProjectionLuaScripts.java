package com.lsym.infrastructure.cdc.projection.redis;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scripting.support.ResourceScriptSource;

import java.util.List;

/**
 * CDC 投影框架内置 Lua 脚本持有器。
 *
 * <p>脚本资源随 {@code cdc-projection-starter} 自身的 jar 发布
 * （{@code META-INF/lsym/cdc-projection/scripts/cdc-projection-*.lua}），由本类静态加载，
 * <b>不再注册为容器 Bean</b>。</p>
 *
 * <p>设计原因：容器中可能存在任意来源的 {@code RedisScript<List>} Bean（分布式锁、
 * 雪花 ID、业务自定义等），若按裸类型注入脚本 Bean，既依赖参数名匹配（Spring Boot 3.2+
 * 编译未开启 {@code -parameters} 时失效），也会因候选 Bean 增多产生歧义。
 * 自包含加载后，脚本的可用性只取决于本 starter 自身，与 redis 模块版本解耦。</p>
 *
 * @author lsym
 */
public final class CdcProjectionLuaScripts {

    private static final RedisScript<List> REGISTER =
            listResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-register.lua");

    private static final RedisScript<List> CLAIM =
            listResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-claim.lua");

    private static final RedisScript<Long> RECLAIM_EXPIRED_LEASES =
            longResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-reclaim-expired-leases.lua");

    private static final RedisScript<Long> RENEW_LEASE =
            longResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-renew-lease.lua");

    private static final RedisScript<Long> COMPLETE =
            longResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-complete.lua");

    private static final RedisScript<Long> MARK_RETRY =
            longResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-mark-retry.lua");

    private static final RedisScript<Long> UPDATE_STATUS =
            longResult("META-INF/lsym/cdc-projection/scripts/cdc-projection-update-status.lua");

    private CdcProjectionLuaScripts() {
        throw new UnsupportedOperationException("工具类不可实例化，请使用静态方法获取脚本");
    }

    /**
     * 合并登记脚本：返回 [taskId, revision] 结构的列表结果。
     *
     * @return 登记脚本
     */
    public static RedisScript<List> register() {
        return REGISTER;
    }

    /**
     * CAS 领取脚本：批量领取 PENDING 任务并写入租约。
     *
     * @return 领取脚本
     */
    public static RedisScript<List> claim() {
        return CLAIM;
    }

    /**
     * 过期租约回收脚本：将 CLAIMED 且租约到期的任务翻回 PENDING。
     *
     * @return 回收脚本
     */
    public static RedisScript<Long> reclaimExpiredLeases() {
        return RECLAIM_EXPIRED_LEASES;
    }

    /**
     * 租约续期脚本。
     *
     * @return 续期脚本
     */
    public static RedisScript<Long> renewLease() {
        return RENEW_LEASE;
    }

    /**
     * Revision CAS 完成脚本。
     *
     * @return 完成脚本
     */
    public static RedisScript<Long> complete() {
        return COMPLETE;
    }

    /**
     * 失败退避与重试计数脚本。
     *
     * @return 标记重试脚本
     */
    public static RedisScript<Long> markRetry() {
        return MARK_RETRY;
    }

    /**
     * 任务状态更新脚本（含废弃、死信迁移）。
     *
     * @return 状态更新脚本
     */
    public static RedisScript<Long> updateStatus() {
        return UPDATE_STATUS;
    }

    /**
     * 构建列表结果脚本。
     *
     * @param classpathLocation 类路径脚本位置
     * @return 列表结果脚本
     */
    private static RedisScript<List> listResult(String classpathLocation) {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource(classpathLocation)));
        script.setResultType(List.class);
        return script;
    }

    /**
     * 构建 Long 结果脚本。
     *
     * @param classpathLocation 类路径脚本位置
     * @return Long 结果脚本
     */
    private static RedisScript<Long> longResult(String classpathLocation) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource(classpathLocation)));
        script.setResultType(Long.class);
        return script;
    }
}
