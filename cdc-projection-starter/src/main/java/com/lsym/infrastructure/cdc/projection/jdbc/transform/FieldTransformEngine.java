package com.lsym.infrastructure.cdc.projection.jdbc.transform;

import com.lsym.infrastructure.cdc.projection.mapping.transform.FieldMapping;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformContext;
import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 字段转换引擎：对一行源数据执行所有 FieldMapping，生成目标行数据。
 *
 * @author lsym
 */
@Slf4j
public class FieldTransformEngine {

    /**
     * 对一行源数据执行所有字段映射，返回目标行数据。
     *
     * @param mappings   字段映射清单
     * @param sourceRow  源行数据
     * @param tenantId   租户
     * @param aggregateId 聚合键
     * @return 目标行数据（键为目标列名）
     */
    public Map<String, Object> apply(List<FieldMapping> mappings,
                                      Map<String, Object> sourceRow,
                                      Long tenantId, String aggregateId) {
        Map<String, Object> result = new LinkedHashMap<>();
        TransformContext ctx = new DefaultTransformContext(sourceRow, tenantId, aggregateId);

        for (FieldMapping mapping : mappings) {
            try {
                Object sourceValue = mapping.getSourceColumn() != null
                        ? ctx.getValue(mapping.getSourceColumn()) : null;
                Object value;
                if (mapping.hasTransform()) {
                    value = mapping.apply(sourceValue, ctx);
                } else {
                    value = sourceValue;
                }
                result.put(mapping.getTargetColumn(), value);
            } catch (Exception e) {
                // 单字段异常降级为 null，不阻塞整行
                log.warn( "字段转换异常降级为 null, targetColumn={}, error={}",
                        mapping.getTargetColumn(), e.getMessage());
                result.put(mapping.getTargetColumn(), null);
            }
        }
        return result;
    }

    private record DefaultTransformContext(
            Map<String, Object> currentRow, Long tenantId, String aggregateId
    ) implements TransformContext {}
}
