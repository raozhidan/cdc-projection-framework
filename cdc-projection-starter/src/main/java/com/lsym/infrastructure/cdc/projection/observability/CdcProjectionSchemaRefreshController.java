package com.lsym.infrastructure.cdc.projection.observability;

import com.lsym.infrastructure.cdc.projection.jdbc.DdlIntrospectionService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 投影计划查询端点。
 *
 * <p>默认禁用（{@code lsym.cdc.projection.schema-refresh-enabled=false}）。
 * 启用后，{@code POST /cdc/projection/refresh-schema?projectionCode=xxx} 返回当前计划元数据。</p>
 *
 * <p>安全说明：暴露此端点的消费方负责放网关认证后。</p>
 *
 * @author lsym
 */
@RestController
@RequestMapping("/cdc/projection")
public class CdcProjectionSchemaRefreshController {

    private final DdlIntrospectionService introspectionService;

    public CdcProjectionSchemaRefreshController(DdlIntrospectionService introspectionService) {
        this.introspectionService = introspectionService;
    }

    /**
     * 返回当前计划根节点信息。
     *
     * @param projectionCode 投影编码
     * @return 刷新结果
     */
    @PostMapping("/refresh-schema")
    public Map<String, Object> refreshSchema(@RequestParam String projectionCode) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("projectionCode", projectionCode);
        try {
            var plan = introspectionService.currentPlan(projectionCode);
            result.put("outcome", "CURRENT_PLAN");
            result.put("rootTarget", plan.root().target().qualifiedName());
            result.put("childCount", plan.root().children().size());
        } catch (IllegalStateException e) {
            result.put("outcome", "UNKNOWN_PROJECTION");
            result.put("message", e.getMessage());
        }
        return result;
    }

    /**
     * 查看当前计划 schema 信息。
     *
     * @param projectionCode 投影编码
     * @return 计划信息
     */
    @GetMapping("/schema")
    public Map<String, Object> describeSchema(@RequestParam String projectionCode) {
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            var plan = introspectionService.currentPlan(projectionCode);
            result.put("projectionCode", plan.projectionCode());
            result.put("rootTarget", plan.root().target().qualifiedName());
            result.put("targetColumnCount", plan.root().targetSchema().columns().size());
            result.put("childCount", plan.root().children().size());
        } catch (IllegalStateException e) {
            result.put("outcome", "UNKNOWN_PROJECTION");
            result.put("message", e.getMessage());
        }
        return result;
    }
}
