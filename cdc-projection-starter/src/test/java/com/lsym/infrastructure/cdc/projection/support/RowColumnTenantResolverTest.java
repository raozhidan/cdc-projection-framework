package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@link RowColumnTenantResolver} 单元测试：覆盖无租户列豁免表场景。
 *
 * <p>验证：命中豁免表的事件直接落到默认租户（不读取租户列），
 * 非豁免表缺失租户列仍严格抛错，全名/裸名与大小写匹配均生效。</p>
 */
class RowColumnTenantResolverTest {

    private static CdcRowChangeEvent event(String schema, String table, Map<String, Object> afterImage) {
        return CdcRowChangeEvent.builder()
                .schema(schema)
                .table(table)
                .changeType(ChangeType.INSERT)
                .afterImage(afterImage)
                .build();
    }

    @Test
    @DisplayName("裸名豁免表：无租户列直接落到默认租户 0L")
    void bareExemptTableReturnsDefaultTenant() {
        Set<String> exempt = new HashSet<>(Collections.singletonList("oms_config"));
        RowColumnTenantResolver resolver = new RowColumnTenantResolver(null, exempt, null);

        CdcRowChangeEvent event = event(null, "oms_config", Map.of("config_key", "k1"));
        assertEquals(0L, resolver.resolveTenantId(event));
    }

    @Test
    @DisplayName("schema.table 全名豁免表：携带 schema 时命中")
    void qualifiedExemptTableReturnsDefaultTenant() {
        Set<String> exempt = new HashSet<>(Collections.singletonList("oms_business.oms_config"));
        RowColumnTenantResolver resolver = new RowColumnTenantResolver(null, exempt, null);

        CdcRowChangeEvent event = event("oms_business", "oms_config", Map.of("config_key", "k1"));
        assertEquals(0L, resolver.resolveTenantId(event));
    }

    @Test
    @DisplayName("自定义默认租户标识：豁免表落到指定租户而非 0L")
    void exemptTableUsesCustomDefaultTenant() {
        Set<String> exempt = new HashSet<>(Collections.singletonList("oms_config"));
        RowColumnTenantResolver resolver = new RowColumnTenantResolver(null, exempt, 100L);

        CdcRowChangeEvent event = event(null, "oms_config", Map.of("config_key", "k1"));
        assertEquals(100L, resolver.resolveTenantId(event));
    }

    @Test
    @DisplayName("豁免表匹配忽略大小写")
    void exemptTableMatchingCaseInsensitive() {
        Set<String> exempt = new HashSet<>(Collections.singletonList("OMS_CONFIG"));
        RowColumnTenantResolver resolver = new RowColumnTenantResolver(null, exempt, null);

        CdcRowChangeEvent event = event(null, "oms_config", Map.of("config_key", "k1"));
        assertEquals(0L, resolver.resolveTenantId(event));
    }

    @Test
    @DisplayName("非豁免表缺失租户列：严格抛 IllegalArgumentException")
    void nonExemptTableMissingColumnThrows() {
        Set<String> exempt = new HashSet<>(Collections.singletonList("oms_config"));
        RowColumnTenantResolver resolver = new RowColumnTenantResolver(null, exempt, null);

        CdcRowChangeEvent event = event(null, "oms_order", Map.of("order_id", 1L));
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> resolver.resolveTenantId(event));
        org.assertj.core.api.Assertions.assertThat(ex.getMessage()).contains("租户列缺失或为空");
    }

    @Test
    @DisplayName("非豁免表带租户列：正常解析")
    void nonExemptTableWithColumnResolves() {
        Set<String> exempt = new HashSet<>(Collections.singletonList("oms_config"));
        RowColumnTenantResolver resolver = new RowColumnTenantResolver(null, exempt, null);

        CdcRowChangeEvent event = event(null, "oms_order", Map.of("order_id", 1L, "tenant_id", 42L));
        assertEquals(42L, resolver.resolveTenantId(event));
    }

    @Test
    @DisplayName("无豁免表构造器：缺失租户列仍严格抛错")
    void noExemptConfigStillStrict() {
        RowColumnTenantResolver resolver = new RowColumnTenantResolver();
        CdcRowChangeEvent event = event(null, "oms_order", Map.of("order_id", 1L));
        assertThrows(IllegalArgumentException.class, () -> resolver.resolveTenantId(event));
    }
}
