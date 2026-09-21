package com.lsym.infrastructure.cdc.projection.mapping.transform;

import java.util.Map;

/**
 * 字段转换上下文，为转换器提供当前行数据和运行时信息。
 *
 * @author lsym
 */
public interface TransformContext {

    /** 当前正在处理的行数据（键为源列名，大小写不敏感）。 */
    Map<String, Object> currentRow();

    /** 租户标识。 */
    Long tenantId();

    /** 聚合根标识。 */
    String aggregateId();

    /** 按列名大小写不敏感读取当前行的值。 */
    default Object getValue(String columnName) {
        if (columnName == null || currentRow() == null) return null;
        for (Map.Entry<String, Object> entry : currentRow().entrySet()) {
            if (entry.getKey().equalsIgnoreCase(columnName)) {
                return entry.getValue();
            }
        }
        return null;
    }
}
