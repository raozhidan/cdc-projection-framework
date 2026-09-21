package com.lsym.infrastructure.cdc.projection.observability;

import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * CDC 投影运行状态查询端点。
 *
 * <p><b>为什么使用 {@code @RestController} 而不是 Actuator 的 {@code @Endpoint}</b>：
 * 已对本 starter 模块的编译期依赖闭包做递归解析，{@code spring-boot-actuator} 不在闭包内
 * （依赖链上的 {@code spring-boot-starter-actuator} 全部标注 optional，不具备传递性），
 * 而 {@code org.springframework:spring-web} 由本模块 pom 直接声明（{@code optional=true}），
 * 对本模块自身编译可见。本轮不允许修改 pom，因此选择 spring-web 的
 * {@code @RestController} 实现，路径手工对齐 Actuator 习惯的
 * {@code /actuator/cdc-projection/status}。</p>
 *
 * <p>由于 {@code spring-web} 在本模块是 optional 依赖，下游应用未引入 Web 能力时
 * 本类不会被加载。装配层必须用 {@code @ConditionalOnClass(RestController.class)}
 * 或 {@code @ConditionalOnWebApplication} 守卫本 Bean 的注册。</p>
 *
 * <p>本端点只按状态统计任务条数，不返回任务的行数据、错误原文与聚合业务字段，
 * 避免运维端点泄漏业务数据。统计依赖
 * {@link ProjectionTaskStore#findByStatus(String, TaskStatus, int)}，
 * 该方法带 limit 上限，因此返回值是“不超过 limit 的观测计数”而非精确总量：
 * 当某状态计数等于 limit 时，说明实际条数可能更多，明细中会以
 * {@code truncated=true} 标记，运维应改用数据库聚合查询确认真实积压量。</p>
 *
 * <p>端点只做读取，不修改任何任务状态。应在网关或安全配置层限制访问来源。</p>
 *
 * @author lsym
 */
@RestController
@RequestMapping("/actuator/cdc-projection")
public class CdcProjectionStatusEndpoint {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(CdcProjectionStatusEndpoint.class);

    /**
     * 单状态统计的默认扫描上限
     */
    private static final int DEFAULT_COUNT_LIMIT = 1000;

    /**
     * 单状态统计允许的最大扫描上限，防止运维查询压垮数据库
     */
    private static final int MAX_COUNT_LIMIT = 10000;

    /**
     * 响应中投影编码字段
     */
    private static final String FIELD_PROJECTION_CODE = "projectionCode";

    /**
     * 响应中扫描上限字段
     */
    private static final String FIELD_LIMIT = "limit";

    /**
     * 响应中按状态计数字段
     */
    private static final String FIELD_COUNTS = "counts";

    /**
     * 响应中计数被截断标记字段
     */
    private static final String FIELD_TRUNCATED = "truncated";

    /**
     * 投影任务存储
     */
    private final ProjectionTaskStore projectionTaskStore;

    /**
     * 构造状态查询端点。
     *
     * @param projectionTaskStore 投影任务存储，不允许为空
     * @throws IllegalArgumentException 任务存储为空时抛出
     */
    public CdcProjectionStatusEndpoint(ProjectionTaskStore projectionTaskStore) {
        if (projectionTaskStore == null) {
            throw new IllegalArgumentException("CDC 投影状态端点的任务存储不能为空");
        }
        this.projectionTaskStore = projectionTaskStore;
    }

    /**
     * 查询指定投影各状态的任务计数。
     *
     * @param projectionCode 投影编码，为空时由底层存储决定是否跨投影统计
     * @param limit          单状态扫描上限，为空时取 {@value #DEFAULT_COUNT_LIMIT}，
     *                       上限被收敛到 {@value #MAX_COUNT_LIMIT}
     * @return 状态计数视图，包含投影编码、生效上限、各状态计数与截断标记
     */
    @GetMapping("/status")
    public Map<String, Object> status(@RequestParam(name = "projectionCode", required = false) String projectionCode,
                                      @RequestParam(name = "limit", required = false) Integer limit) {
        int effectiveLimit = normalizeLimit(limit);
        Map<String, Integer> counts = new LinkedHashMap<>();
        boolean truncated = false;
        for (TaskStatus status : TaskStatus.values()) {
            int count = countByStatus(projectionCode, status, effectiveLimit);
            counts.put(status.name(), count);
            if (count >= effectiveLimit) {
                truncated = true;
            }
        }
        Map<String, Object> view = new LinkedHashMap<>(8);
        view.put(FIELD_PROJECTION_CODE, projectionCode);
        view.put(FIELD_LIMIT, effectiveLimit);
        view.put(FIELD_COUNTS, Collections.unmodifiableMap(counts));
        view.put(FIELD_TRUNCATED, truncated);
        return Collections.unmodifiableMap(view);
    }

    /**
     * 统计单个状态的任务条数。
     *
     * <p>查询失败不让整个端点返回 5xx，而是把该状态计数记为 {@code -1} 并记录脱敏日志，
     * 保证运维仍能看到其余状态的观测值。</p>
     *
     * @param projectionCode 投影编码，可为空
     * @param status         任务状态
     * @param limit          扫描上限
     * @return 任务条数，查询失败时返回 -1
     */
    private int countByStatus(String projectionCode, TaskStatus status, int limit) {
        try {
            List<ProjectionTask> tasks = projectionTaskStore.findByStatus(projectionCode, status, limit);
            return tasks == null ? 0 : tasks.size();
        } catch (RuntimeException e) {
            log.warn( "CDC 投影状态统计失败, projectionCode: {}, status: {}, 异常类型: {}",
                    projectionCode, status, e.getClass().getSimpleName());
            return -1;
        }
    }

    /**
     * 归一化扫描上限，空值取默认值，非正值取默认值，超过最大值时收敛到最大值。
     *
     * @param limit 原始上限
     * @return 生效上限
     */
    private static int normalizeLimit(Integer limit) {
        if (limit == null || limit <= 0) {
            return DEFAULT_COUNT_LIMIT;
        }
        return Math.min(limit, MAX_COUNT_LIMIT);
    }
}
