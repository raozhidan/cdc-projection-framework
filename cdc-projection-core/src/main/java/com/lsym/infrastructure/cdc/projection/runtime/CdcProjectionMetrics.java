package com.lsym.infrastructure.cdc.projection.runtime;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * CDC 投影指标埋点门面（注册器无关设计）。
 *
 * <p><b>为什么不直接依赖 Micrometer</b>：{@code io.micrometer:micrometer-core} 在本模块为
 * {@code optional} 依赖，编译期存在但运行期消费方应用可能未引入；装配层所在 starter 模块的
 * 编译闭包内不存在 micrometer（已对依赖闭包做递归解析验证）。为让 core 的引擎层与 starter 的
 * 装配层都能引用同一指标门面，本类采用注册器无关（registry-agnostic）设计：
 * 通过 {@link CounterRecorder} 函数式钩子上报，不感知具体指标后端。</p>
 *
 * <p><b>如何接入 Micrometer</b>：装配层在自身能看到 {@code MeterRegistry} 的模块内，
 * 用一个 lambda 把 {@link CounterRecorder} 适配到
 * {@code meterRegistry.counter(name, tags).increment(amount)} 即可。应用未提供记录器时
 * 所有方法退化为无副作用空操作（通过 {@link #noop()} 或 null 记录器）。</p>
 *
 * <p>指标清单（均为 Counter）：</p>
 * <ul>
 *     <li>{@code cdc.projection.registered.total}，tag {@code projectionCode}</li>
 *     <li>{@code cdc.projection.dropped.total}，tag {@code reason}</li>
 *     <li>{@code cdc.projection.claimed.total}，tag {@code projectionCode}</li>
 *     <li>{@code cdc.projection.failed.total}，tag {@code projectionCode}</li>
     *     <li>{@code cdc.projection.completed.total}，tag {@code projectionCode}</li>
     *     <li>{@code cdc.projection.reconciled.total}，tag {@code projectionCode}（对账差异登记）</li>
     * </ul>
 *
 * <p>本类不记录任何行数据、消息体、令牌或凭据；{@code reason} 标签必须使用受控枚举化取值
 * （例如标准错误码），不得传入原始异常消息，避免指标基数爆炸。</p>
 *
 * @author lsym
 */
public class CdcProjectionMetrics {

    /**
     * 登记成功计数指标名
     */
    public static final String METRIC_REGISTERED = "cdc.projection.registered.total";

    /**
     * 丢弃计数指标名
     */
    public static final String METRIC_DROPPED = "cdc.projection.dropped.total";

    /**
     * 任务领取计数指标名
     */
    public static final String METRIC_CLAIMED = "cdc.projection.claimed.total";

    /**
     * 任务失败计数指标名
     */
    public static final String METRIC_FAILED = "cdc.projection.failed.total";

    /**
     * 任务完成计数指标名
     */
    public static final String METRIC_COMPLETED = "cdc.projection.completed.total";

    /**
     * 对账差异登记计数指标名
     */
    public static final String METRIC_RECONCILED = "cdc.projection.reconciled.total";

    /**
     * 投影编码 tag 名
     */
    public static final String TAG_PROJECTION_CODE = "projectionCode";

    /**
     * 丢弃原因 tag 名
     */
    public static final String TAG_REASON = "reason";

    /**
     * tag 值缺失时的占位值（避免高基数 null 与空串）
     */
    private static final String UNKNOWN = "unknown";

    /**
     * 计数器记录钩子，为空表示未接入任何指标后端
     */
    private final CounterRecorder counterRecorder;

    /**
     * 是否启用埋点，false 时所有上报方法退化为空实现
     */
    private final boolean enabled;

    /**
     * 构造指标门面。
     *
     * @param counterRecorder 计数器记录钩子，可为 null；为 null 时自动退化为空实现
     * @param enabled         是否启用埋点，false 时退化为空实现
     */
    public CdcProjectionMetrics(CounterRecorder counterRecorder, boolean enabled) {
        this.counterRecorder = counterRecorder;
        this.enabled = enabled;
    }

    /**
     * 构造一个不做任何事的指标门面，用于未接入指标后端、单元测试或观测关闭场景。
     *
     * @return 空实现指标门面
     */
    public static CdcProjectionMetrics noop() {
        return new CdcProjectionMetrics(null, false);
    }

    /**
     * 指标上报是否真正生效。
     *
     * @return true 表示启用且已接入记录器
     */
    public boolean isActive() {
        return enabled && counterRecorder != null;
    }

    /**
     * 记录一次任务登记成功。
     *
     * @param projectionCode 投影编码，可空（记为 unknown）
     */
    public void registered(String projectionCode) {
        increment(METRIC_REGISTERED, tags(TAG_PROJECTION_CODE, projectionCode));
    }

    /**
     * 记录一次事件丢弃。
     *
     * @param reason 丢弃原因，必须是受控枚举化取值（如 blank-table、resolve-aggregate），可空
     */
    public void dropped(String reason) {
        increment(METRIC_DROPPED, tags(TAG_REASON, reason));
    }

    /**
     * 记录一次任务领取成功。
     *
     * @param projectionCode 投影编码，可空（记为 unknown）
     */
    public void claimed(String projectionCode) {
        increment(METRIC_CLAIMED, tags(TAG_PROJECTION_CODE, projectionCode));
    }

    /**
     * 记录一次任务处理失败。
     *
     * @param projectionCode 投影编码，可空（记为 unknown）
     */
    public void failed(String projectionCode) {
        increment(METRIC_FAILED, tags(TAG_PROJECTION_CODE, projectionCode));
    }

    /**
     * 记录一次任务处理完成。
     *
     * @param projectionCode 投影编码，可空（记为 unknown）
     */
    public void completed(String projectionCode) {
        increment(METRIC_COMPLETED, tags(TAG_PROJECTION_CODE, projectionCode));
    }

    /**
     * 记录一次对账差异登记（Owner 与 Query 不一致，已登记全量重算任务）。
     *
     * @param projectionCode 投影编码，可空（记为 unknown）
     */
    public void reconciled(String projectionCode) {
        increment(METRIC_RECONCILED, tags(TAG_PROJECTION_CODE, projectionCode));
    }

    /**
     * 统一计数入口：开关关闭或记录器缺失时直接返回，上报异常不影响调用方。
     *
     * @param metricName 指标名
     * @param tags       标签集合（不可变）
     */
    private void increment(String metricName, Map<String, String> tags) {
        CounterRecorder recorder = counterRecorder;
        if (!enabled || recorder == null) {
            return;
        }
        try {
            recorder.increment(metricName, tags, 1.0D);
        } catch (RuntimeException ignored) {
            // 指标链路异常绝不影响业务路径，且不打日志避免刷屏
        }
    }

    /**
     * 构造单标签的不可变标签集合。
     *
     * @param tagKey   标签名
     * @param tagValue 标签值，可空
     * @return 不可变标签集合
     */
    private static Map<String, String> tags(String tagKey, String tagValue) {
        Map<String, String> tags = new LinkedHashMap<>(2);
        tags.put(tagKey, normalizeTag(tagValue));
        return Collections.unmodifiableMap(tags);
    }

    /**
     * 归一化 tag 值，空或空白归一为 {@value #UNKNOWN}。
     *
     * @param value 原始值，可空
     * @return 非空 tag 值
     */
    private static String normalizeTag(String value) {
        if (value == null) {
            return UNKNOWN;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? UNKNOWN : trimmed;
    }

    /**
     * 计数器记录钩子 SPI，用于把指标上报适配到任意指标后端。
     *
     * <p>接入 Micrometer 的典型适配方式（在能看到 {@code MeterRegistry} 的模块内）：</p>
     * <pre>{@code
     * CdcProjectionMetrics.CounterRecorder recorder = (name, tags, amount) -> {
     *     List<Tag> meterTags = tags.entrySet().stream()
     *             .map(e -> Tag.of(e.getKey(), e.getValue()))
     *             .collect(Collectors.toList());
     *     meterRegistry.counter(name, meterTags).increment(amount);
     * };
     * }</pre>
     */
    @FunctionalInterface
    public interface CounterRecorder {

        /**
         * 累加一个计数器。
         *
         * @param name   指标名
         * @param tags   标签集合，只包含受控低基数取值，不可变
         * @param amount 累加值
         */
        void increment(String name, Map<String, String> tags, double amount);
    }
}
