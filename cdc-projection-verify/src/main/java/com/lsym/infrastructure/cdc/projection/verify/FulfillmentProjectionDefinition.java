package com.lsym.infrastructure.cdc.projection.verify;

import com.lsym.infrastructure.cdc.projection.mapping.DiffMode;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;

import java.util.Map;

public final class FulfillmentProjectionDefinition {
    public static final String PROJECTION_CODE = "fulfillment-forward-query";
    public static final String SOURCE_SCHEMA = "oms_fulfillment";
    public static final String SOURCE_TABLE = "oms_fulfillment_order";
    public static final String QUERY_SCHEMA = "oms_order_query";
    public static final String QUERY_TABLE = "oms_fulfillment_forward_query";
    public static final String TENANT_COLUMN = "tenant_id";
    public static final String AGGREGATE_KEY_COLUMN = "fulfillment_no";

    private FulfillmentProjectionDefinition() {
    }

    public static ProjectionDefinition create() {
        return ProjectionDefinition.builder(PROJECTION_CODE)
                // 验证工程读表含 applied_* 水位列，显式启用强校验以覆盖 CAS 写入路径
                .watermark()
                .schema(DiffMode.OFF, true, true)
                .excludeTargetColumns("projected_at")
                .target(QUERY_SCHEMA, QUERY_TABLE, target -> target
                        .uniqueKeyColumns(AGGREGATE_KEY_COLUMN)
                        .versionColumn("version")
                        .base(SOURCE_SCHEMA, SOURCE_TABLE,
                                source -> source.key(AGGREGATE_KEY_COLUMN).tenantColumn(TENANT_COLUMN))
                              )
                .build();
    }
}
