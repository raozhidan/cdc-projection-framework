package com.lsym.infrastructure.cdc.projection.observability;

import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionTaskReplayer;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * CDC 投影运维管理端点：失败 / 死信任务列表与重放。
 *
 * <p><b>为什么默认关闭</b>：{@code /replay} 会重新登记任务并触发 Worker 执行，属于写操作。
 * 端点仅在 {@code lsym.cdc.projection.admin.enabled=true} 时装配，且必须由网关或安全层
 * 限制访问来源（路径对齐 Actuator 习惯的 {@code /actuator/cdc-projection/tasks}）。</p>
 *
 * <p><b>暴露边界</b>：返回聚合定位信息（tenantId / aggregateId）以便运维定位问题，
 * 但不返回错误原文与业务字段；错误信息只给标准错误码 {@code lastErrorCode}。</p>
 *
 * <p><b>为什么只按状态批量重放</b>：不接受调用方直接传入聚合标识，
 * 避免把端点变成「任意重算」的入口；可重放集合始终由任务存储的 FAILED/DEAD 索引决定。</p>
 *
 * @author lsym
 */
@RestController
@RequestMapping("/actuator/cdc-projection/tasks")
public class CdcProjectionAdminEndpoint {

    /**
     * 响应中的投影编码字段
     */
    private static final String FIELD_PROJECTION_CODE = "projectionCode";

    /**
     * 响应中的任务状态字段
     */
    private static final String FIELD_STATUS = "status";

    /**
     * 响应中的生效上限字段
     */
    private static final String FIELD_LIMIT = "limit";

    /**
     * 响应中的任务列表字段
     */
    private static final String FIELD_TASKS = "tasks";

    /**
     * 响应中的重放条数字段
     */
    private static final String FIELD_REPLAYED = "replayed";

    /**
     * 响应中的错误字段
     */
    private static final String FIELD_ERROR = "error";

    /**
     * 状态不合法时的错误码
     */
    private static final String ERROR_UNSUPPORTED_STATUS = "UNSUPPORTED_STATUS";

    /**
     * 任务重放器
     */
    private final ProjectionTaskReplayer replayer;

    /**
     * 单次操作最大条数（已按实现侧上限收敛）
     */
    private final int maxLimit;

    /**
     * 构造运维管理端点。
     *
     * @param replayer 任务重放器，不允许为空
     * @param maxLimit 单次操作最大条数，非正数取 {@value ProjectionTaskReplayer#DEFAULT_LIMIT}
     * @throws IllegalArgumentException 重放器为空时抛出
     */
    public CdcProjectionAdminEndpoint(ProjectionTaskReplayer replayer, int maxLimit) {
        if (replayer == null) {
            throw new IllegalArgumentException("CDC 投影运维端点的任务重放器不能为空");
        }
        this.replayer = replayer;
        this.maxLimit = maxLimit;
    }

    /**
     * 列出指定投影下处于失败 / 死信终态的任务。
     *
     * @param projectionCode 投影编码，必填
     * @param status         任务状态，默认 {@code DEAD}，只允许 {@code DEAD} / {@code FAILED}
     * @param limit          最大条数，为空时取配置上限
     * @return 任务列表视图；状态不合法时返回 400
     */
    @GetMapping
    public ResponseEntity<Map<String, Object>> list(
            @RequestParam(name = "projectionCode") String projectionCode,
            @RequestParam(name = "status", required = false, defaultValue = "DEAD") String status,
            @RequestParam(name = "limit", required = false) Integer limit) {

        TaskStatus target = parseStatus(status);
        if (target == null) {
            return ResponseEntity.badRequest().body(errorView(status));
        }
        int effectiveLimit = normalizeLimit(limit);
        List<ProjectionTask> tasks = replayer.list(projectionCode, target, effectiveLimit);

        List<Map<String, Object>> view = new ArrayList<>(tasks.size());
        for (ProjectionTask task : tasks) {
            view.add(toTaskView(task));
        }
        Map<String, Object> body = new LinkedHashMap<>(8);
        body.put(FIELD_PROJECTION_CODE, projectionCode);
        body.put(FIELD_STATUS, target.name());
        body.put(FIELD_LIMIT, effectiveLimit);
        body.put(FIELD_TASKS, Collections.unmodifiableList(view));
        return ResponseEntity.ok(Collections.unmodifiableMap(body));
    }

    /**
     * 批量重放指定投影下处于失败 / 死信终态的任务。
     *
     * <p>重放会把任务重新登记为 {@code PENDING} 并清空技术失败计数，
     * 由正常 Worker 路径回源重算；本接口不直接修改读表。</p>
     *
     * @param projectionCode 投影编码，必填
     * @param status         任务状态，默认 {@code DEAD}，只允许 {@code DEAD} / {@code FAILED}
     * @param limit          最大重放条数，为空时取配置上限
     * @return 重放结果视图；状态不合法时返回 400
     */
    @PostMapping("/replay")
    public ResponseEntity<Map<String, Object>> replay(
            @RequestParam(name = "projectionCode") String projectionCode,
            @RequestParam(name = "status", required = false, defaultValue = "DEAD") String status,
            @RequestParam(name = "limit", required = false) Integer limit) {

        TaskStatus target = parseStatus(status);
        if (target == null) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(errorView(status));
        }
        int effectiveLimit = normalizeLimit(limit);
        int replayed = replayer.replay(projectionCode, target, effectiveLimit);

        Map<String, Object> body = new LinkedHashMap<>(8);
        body.put(FIELD_PROJECTION_CODE, projectionCode);
        body.put(FIELD_STATUS, target.name());
        body.put(FIELD_LIMIT, effectiveLimit);
        body.put(FIELD_REPLAYED, replayed);
        return ResponseEntity.ok(Collections.unmodifiableMap(body));
    }

    /**
     * 解析可重放状态，非法返回 null。
     *
     * @param status 原始状态文本
     * @return 任务状态；非法时为 null
     */
    private static TaskStatus parseStatus(String status) {
        if (status == null) {
            return null;
        }
        String normalized = status.trim().toUpperCase();
        if (TaskStatus.DEAD.name().equals(normalized)) {
            return TaskStatus.DEAD;
        }
        if (TaskStatus.FAILED.name().equals(normalized)) {
            return TaskStatus.FAILED;
        }
        return null;
    }

    /**
     * 归一化批量上限。
     *
     * @param limit 原始上限，可为空
     * @return 生效上限
     */
    private int normalizeLimit(Integer limit) {
        int configured = maxLimit <= 0 ? ProjectionTaskReplayer.DEFAULT_LIMIT : maxLimit;
        int effective = limit == null || limit <= 0 ? configured : limit;
        return Math.min(effective, ProjectionTaskReplayer.MAX_LIMIT);
    }

    /**
     * 构造任务列表视图（脱敏字段子集）。
     *
     * @param task 任务
     * @return 任务视图
     */
    private static Map<String, Object> toTaskView(ProjectionTask task) {
        Map<String, Object> view = new LinkedHashMap<>(16);
        view.put("taskId", task.getId());
        view.put("tenantId", task.getTenantId());
        view.put("aggregateId", task.getAggregateId());
        view.put("taskStatus", task.getTaskStatus() == null ? null : task.getTaskStatus().name());
        view.put("sourceType", task.getSourceType() == null ? null : task.getSourceType().name());
        view.put("taskRevision", task.getTaskRevision());
        view.put("attemptCount", task.getAttemptCount());
        view.put("techAttempts", task.getTechAttempts());
        view.put("lastErrorCode", task.getLastErrorCode());
        return view;
    }

    /**
     * 构造状态非法时的错误视图。
     *
     * @param status 调用方传入的原始状态
     * @return 错误视图
     */
    private static Map<String, Object> errorView(String status) {
        Map<String, Object> body = new LinkedHashMap<>(4);
        body.put(FIELD_ERROR, ERROR_UNSUPPORTED_STATUS);
        body.put(FIELD_STATUS, status);
        return Collections.unmodifiableMap(body);
    }
}
