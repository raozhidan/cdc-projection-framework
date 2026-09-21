package com.lsym.infrastructure.cdc.projection.observability;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;

/**
 * CDC 投影健康检查探测器。
 *
 * <p><b>为什么本类不 implements {@code org.springframework.boot.actuate.health.HealthIndicator}</b>：
 * 本 starter 模块的编译期依赖闭包不含 {@code spring-boot-actuator} /
 * {@code spring-boot-starter-actuator}。本模块 pom 只声明了
 * {@code cdc-projection-core}、{@code spring-boot-autoconfigure}、
 * {@code spring-boot-starter-data-redis}、{@code spring-jdbc}、{@code rocketmq-client-java}、
 * {@code fastjson2}、{@code hutool-core} 与 optional 的 {@code spring-web}、{@code lombok}；
 * 父 pom 只通过导入 {@code spring-boot-dependencies} BOM 做版本管理，不引入 actuator 坐标。
 * 本组件刻意不为一个可选探测器引入 actuator 依赖，因此直接 implements
 * {@code HealthIndicator} 会导致编译失败。应用侧如需标准健康端点，见下方适配方式。</p>
 *
 * <p><b>如何接入 Actuator</b>：本类把健康语义收敛为不依赖 actuator 的
 * {@link CdcProjectionHealthStatus} 与 details 明细。应用侧（或引入了 actuator 的装配模块）
 * 只需一个极薄适配器即可暴露为标准健康端点：</p>
 * <pre>{@code
 * @Component("cdcProjection")
 * class CdcProjectionActuatorHealthIndicator implements HealthIndicator {
 *     private final CdcProjectionHealthIndicator probe;
 *     @Override
 *     public Health health() {
 *         CdcProjectionHealthIndicator.CdcProjectionHealthResult r = probe.check();
 *         Health.Builder b = r.getStatus() == CdcProjectionHealthStatus.UP ? Health.up() : Health.down();
 *         r.getDetails().forEach(b::withDetail);
 *         return b.build();
 *     }
 * }
 * }</pre>
 *
 * <p>探测逻辑由构造参数传入的 {@link BooleanSupplier} 提供，典型实现是对任务表做一次
 * 轻量可达性查询（例如 {@code SELECT 1} 或按状态限 1 条查询）。探测必须轻量且自带超时，
 * 不得在健康检查中执行全表扫描或投影业务逻辑。</p>
 *
 * <p>探测抛出异常时判定为 DOWN，异常仅记录脱敏摘要，不把异常消息放入 details，
 * 避免通过健康端点泄漏库表结构、连接串或凭据信息。</p>
 *
 * @author lsym
 */
public class CdcProjectionHealthIndicator {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(CdcProjectionHealthIndicator.class);

    /**
     * 组件标识，作为健康明细中的固定 key
     */
    public static final String COMPONENT = "cdcProjection";

    /**
     * 健康明细中探测名称的 key
     */
    private static final String DETAIL_PROBE = "probe";

    /**
     * 健康明细中启用状态的 key
     */
    private static final String DETAIL_ENABLED = "enabled";

    /**
     * 健康明细中失败原因的 key，取值为受控枚举化文案，不含异常原文
     */
    private static final String DETAIL_REASON = "reason";

    /**
     * 探测名称，用于健康明细展示
     */
    private final String probeName;

    /**
     * 轻量探测逻辑，返回 true 表示健康
     */
    private final BooleanSupplier probe;

    /**
     * 健康检查开关，关闭时恒返回 UP 且不执行探测
     */
    private final boolean healthEnabled;

    /**
     * 构造健康探测器。
     *
     * @param probeName     探测名称，为空时使用 {@value #COMPONENT}
     * @param probe         轻量探测逻辑，不允许为空
     * @param healthEnabled 是否启用健康检查，false 时恒返回 UP 且不执行探测
     * @throws IllegalArgumentException 探测逻辑为空时抛出
     */
    public CdcProjectionHealthIndicator(String probeName, BooleanSupplier probe, boolean healthEnabled) {
        if (probe == null) {
            throw new IllegalArgumentException("CDC 投影健康探测逻辑不能为空");
        }
        this.probeName = (probeName == null || probeName.trim().isEmpty()) ? COMPONENT : probeName.trim();
        this.probe = probe;
        this.healthEnabled = healthEnabled;
    }

    /**
     * 使用 {@link Runnable} 形式的探测逻辑构造健康探测器。
     *
     * <p>Runnable 正常返回视为健康，抛出任何异常视为不健康，
     * 适配“执行一次探测语句，失败即抛异常”的写法。</p>
     *
     * @param probeName     探测名称，可为空
     * @param probe         探测动作，不允许为空
     * @param healthEnabled 是否启用健康检查
     * @return 健康探测器
     * @throws IllegalArgumentException 探测动作为空时抛出
     */
    public static CdcProjectionHealthIndicator fromRunnable(String probeName, Runnable probe, boolean healthEnabled) {
        if (probe == null) {
            throw new IllegalArgumentException("CDC 投影健康探测动作不能为空");
        }
        return new CdcProjectionHealthIndicator(probeName, () -> {
            probe.run();
            return true;
        }, healthEnabled);
    }

    /**
     * 执行一次健康检查。
     *
     * <p>开关关闭时不执行探测，直接返回 UP 并在明细中标记 {@code enabled=false}。
     * 探测返回 false 或抛出异常时返回 DOWN。</p>
     *
     * @return 健康检查结果，不会为空
     */
    public CdcProjectionHealthResult check() {
        Map<String, Object> details = new LinkedHashMap<>(4);
        details.put(DETAIL_PROBE, probeName);
        details.put(DETAIL_ENABLED, healthEnabled);
        if (!healthEnabled) {
            return new CdcProjectionHealthResult(CdcProjectionHealthStatus.UP, details);
        }
        boolean healthy;
        try {
            healthy = probe.getAsBoolean();
        } catch (RuntimeException e) {
            log.warn( "CDC 投影健康探测执行异常, probe: {}, 异常类型: {}",
                    probeName, e.getClass().getSimpleName());
            details.put(DETAIL_REASON, "PROBE_EXCEPTION");
            return new CdcProjectionHealthResult(CdcProjectionHealthStatus.DOWN, details);
        }
        if (!healthy) {
            details.put(DETAIL_REASON, "PROBE_FAILED");
            return new CdcProjectionHealthResult(CdcProjectionHealthStatus.DOWN, details);
        }
        return new CdcProjectionHealthResult(CdcProjectionHealthStatus.UP, details);
    }

    /**
     * 健康状态，语义与 Actuator 的 UP/DOWN 一致，但不依赖 actuator 类型。
     */
    public enum CdcProjectionHealthStatus {

        /**
         * 健康
         */
        UP,
        /**
         * 不健康
         */
        DOWN
    }

    /**
     * 健康检查结果，承载状态与脱敏明细。
     */
    public static class CdcProjectionHealthResult {

        /**
         * 健康状态
         */
        private final CdcProjectionHealthStatus status;

        /**
         * 健康明细，均为脱敏后的受控字段
         */
        private final Map<String, Object> details;

        /**
         * 构造健康检查结果。
         *
         * @param status  健康状态
         * @param details 健康明细
         */
        CdcProjectionHealthResult(CdcProjectionHealthStatus status, Map<String, Object> details) {
            this.status = status;
            this.details = Collections.unmodifiableMap(details);
        }

        /**
         * 获取健康状态。
         *
         * @return 健康状态
         */
        public CdcProjectionHealthStatus getStatus() {
            return status;
        }

        /**
         * 获取健康明细。
         *
         * @return 不可变健康明细
         */
        public Map<String, Object> getDetails() {
            return details;
        }

        /**
         * 是否健康。
         *
         * @return true 表示 UP
         */
        public boolean isUp() {
            return status == CdcProjectionHealthStatus.UP;
        }
    }
}
