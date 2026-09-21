package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.mapping.MappingProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.mapping.dsl.ProjectionDefinition;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.spi.AggregateIdResolver;
import com.lsym.infrastructure.cdc.projection.spi.DirtyScopeResolver;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.SupportForeignKeyResolver;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentHit;
import com.lsym.infrastructure.cdc.projection.spi.SupportParentLookup;
import com.lsym.infrastructure.cdc.projection.spi.TenantResolver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.*;

/**
 * {@link CdcRouteEngine} 路由引擎单元测试。
 *
 * <p>覆盖：订阅表命中、未订阅表静默、空事件/空表丢弃、列名兜底解析、
 * 全局 SPI 优先、DELETE 前镜像兜底、版本缺失、大小写归一化、多表 fan-out、
 * 租户解析器严格抛错时丢弃并告警、描述符声明源表无租户列时跳过校验落到 0L。</p>
 *
 * @author lsym
 */
class CdcRouteEngineTest {

    private ProjectionRouteRegistry registry;
    private CdcProjectionMetrics metrics;
    private CdcRouteEngine engine;

    /**
     * 测试用投影描述符：订阅 oms_order 与 oms_order_line，聚合键列 order_id。
     */
    private static ProjectionDescriptor orderSummaryDescriptor() {
        return new ProjectionDescriptor() {
            @Override
            public String projectionCode() {
                return "order-summary";
            }

            @Override
            public Set<String> sourceTables() {
                return Set.of("oms_business.oms_order", "oms_order", "oms_business.oms_order_line", "oms_order_line");
            }

            @Override
            public Set<String> qualifiedSourceTables() {
                return Set.of("oms_business.oms_order", "oms_business.oms_order_line");
            }

            @Override
            public String aggregateKeyColumn() {
                return "order_id";
            }

            @Override
            public String tenantColumn() {
                return "tenant_id";
            }

            @Override
            public String queryTable() {
                return "oms_order_summary";
            }

            @Override
            public Set<String> queryUniqueKeys() {
                return Set.of("order_id");
            }
        };
    }

    @BeforeEach
    void setUp() {
        registry = new ProjectionRouteRegistry(List.of(orderSummaryDescriptor()));
        metrics = mock(CdcProjectionMetrics.class);
        engine = new CdcRouteEngine(registry, null, null, null, metrics);
    }

    @AfterEach
    void tearDown() {
        reset(metrics);
    }

    @Test
    @DisplayName("订阅表命中：解析租户列、聚合键列、版本列与 CDC 来源")
    void routesSubscribedTable() {
        Map<String, Object> afterImage = new HashMap<>();
        afterImage.put("order_id", 1001L);
        afterImage.put("tenant_id", 42L);
        afterImage.put("version", 7L);

        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms_business")
                .table("oms_order")
                .changeType(ChangeType.UPDATE)
                .afterImage(afterImage)
                .changedColumns(Set.of("order_id"))
                .build();

        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(1, registers.size());
        ProjectionRegister register = registers.get(0);
        assertEquals(42L, register.getTenantId());
        assertEquals("order-summary", register.getProjectionCode());
        assertEquals("1001", register.getAggregateId());
        assertEquals(7L, register.getRequestedVersion());
        assertEquals(SourceType.CDC, register.getSourceType());
        assertEquals(DirtyScope.SCOPE_ALL, register.getDirtyScope());
    }

    @Test
    @DisplayName("schema.table 命中仅路由到匹配 schema 的投影")
    void qualifiedTableRoutesOnlyToMatchingDescriptor() {
        ProjectionDescriptor matching = new ProjectionDescriptor() {
            @Override
            public String projectionCode() {
                return "fulfillment-a";
            }

            @Override
            public Set<String> sourceTables() {
                return Set.of("oms_fulfillment.oms_order", "oms_order");
            }

            @Override
            public Set<String> qualifiedSourceTables() {
                return Set.of("oms_fulfillment.oms_order");
            }

            @Override
            public String aggregateKeyColumn() {
                return "order_no";
            }

            @Override
            public String tenantColumn() {
                return "tenant_id";
            }

            @Override
            public String queryTable() {
                return "order_query_a";
            }

            @Override
            public Set<String> queryUniqueKeys() {
                return Set.of("order_no");
            }
        };
        ProjectionDescriptor otherSchema = new ProjectionDescriptor() {
            @Override
            public String projectionCode() {
                return "fulfillment-b";
            }

            @Override
            public Set<String> sourceTables() {
                return Set.of("wms_fulfillment.oms_order", "oms_order");
            }

            @Override
            public Set<String> qualifiedSourceTables() {
                return Set.of("wms_fulfillment.oms_order");
            }

            @Override
            public String aggregateKeyColumn() {
                return "order_no";
            }

            @Override
            public String tenantColumn() {
                return "tenant_id";
            }

            @Override
            public String queryTable() {
                return "order_query_b";
            }

            @Override
            public Set<String> queryUniqueKeys() {
                return Set.of("order_no");
            }
        };

        CdcRouteEngine qualifiedEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(matching, otherSchema)), null, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms_fulfillment")
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_no", "F1001", "tenant_id", 1L))
                .build();

        List<ProjectionRegister> registers = qualifiedEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("fulfillment-a", registers.get(0).getProjectionCode());
        assertEquals("F1001", registers.get(0).getAggregateId());
    }

    @Test
    @DisplayName("schema 为空时回退 bare 路由")
    void blankSchemaFallsBackToBareRoute() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 11L))
                .build();

        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(1, registers.size());
        assertEquals("order-summary", registers.get(0).getProjectionCode());
    }

    @Test
    @DisplayName("未订阅表：静默返回空列表，不产生丢弃计数")
    void unsubscribedTableReturnsEmpty() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_unsupported")
                .changeType(ChangeType.INSERT)
                .afterImage(new HashMap<>())
                .build();
        assertTrue(engine.route(event).isEmpty());
        verify(metrics, never()).dropped(anyString());
    }

    @Test
    @DisplayName("空表名：计数 blank-table 丢弃并返回空列表")
    void blankTableDrops() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("  ")
                .changeType(ChangeType.INSERT)
                .build();
        assertTrue(engine.route(event).isEmpty());
        verify(metrics).dropped("blank-table");
    }

    @Test
    @DisplayName("null 事件：计数 blank-table 丢弃并返回空列表")
    void nullEventDrops() {
        assertTrue(engine.route(null).isEmpty());
        verify(metrics).dropped("blank-table");
    }

    @Test
    @DisplayName("空索引：所有事件静默丢弃")
    void emptyRegistryDropsAll() {
        CdcRouteEngine emptyEngine = new CdcRouteEngine(ProjectionRouteRegistry.empty(), null, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();
        assertTrue(emptyEngine.route(event).isEmpty());
    }

    @Test
    @DisplayName("聚合根解析失败：计数 resolve-aggregate 并跳过该投影")
    void missingAggregateColumnDrops() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("other_col", 1L))
                .build();
        assertTrue(engine.route(event).isEmpty());
        verify(metrics).dropped("resolve-aggregate");
    }

    @Test
    @DisplayName("租户列缺失：兜底 0L（单租户语义）")
    void missingTenantColumnFallsBackToZero() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();
        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(1, registers.size());
        assertEquals(0L, registers.get(0).getTenantId());
        assertEquals("1", registers.get(0).getAggregateId());
    }

    @Test
    @DisplayName("版本列缺失：兜底 0L")
    void missingVersionColumnFallsBackToZero() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();
        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(0L, registers.get(0).getRequestedVersion());
    }

    @Test
    @DisplayName("DELETE：使用 beforeImage 提取聚合键与版本")
    void deleteUsesBeforeImage() {
        Map<String, Object> beforeImage = new HashMap<>();
        beforeImage.put("order_id", 2001L);
        beforeImage.put("version", 9L);

        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.DELETE)
                .beforeImage(beforeImage)
                .build();

        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(1, registers.size());
        assertEquals("2001", registers.get(0).getAggregateId());
        assertEquals(9L, registers.get(0).getRequestedVersion());
    }

    @Test
    @DisplayName("全局 SPI 优先于列名兜底")
    void globalResolversTakePrecedence() {
        TenantResolver tenantResolver = mock(TenantResolver.class);
        AggregateIdResolver aggregateIdResolver = mock(AggregateIdResolver.class);
        DirtyScopeResolver dirtyScopeResolver = mock(DirtyScopeResolver.class);
        when(tenantResolver.resolveTenantId(any())).thenReturn(999L);
        when(aggregateIdResolver.resolveAggregateId(any())).thenReturn("agg-888");
        when(dirtyScopeResolver.resolveDirtyScope(any(), any())).thenReturn(DirtyScope.SCOPE_CHILD);

        CdcRouteEngine spiEngine = new CdcRouteEngine(registry, tenantResolver, aggregateIdResolver,
                dirtyScopeResolver, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.UPDATE)
                .afterImage(Map.of("order_id", 1L))
                .changedColumns(Set.of("order_id"))
                .build();

        List<ProjectionRegister> registers = spiEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals(999L, registers.get(0).getTenantId());
        assertEquals("agg-888", registers.get(0).getAggregateId());
        assertEquals(DirtyScope.SCOPE_CHILD, registers.get(0).getDirtyScope());
    }

    @Test
    @DisplayName("SPI 返回空值时回退列名兜底")
    void nullSpiResultFallsBackToColumn() {
        TenantResolver tenantResolver = mock(TenantResolver.class);
        AggregateIdResolver aggregateIdResolver = mock(AggregateIdResolver.class);
        when(tenantResolver.resolveTenantId(any())).thenReturn(null);
        when(aggregateIdResolver.resolveAggregateId(any())).thenReturn(null);

        CdcRouteEngine spiEngine = new CdcRouteEngine(registry, tenantResolver, aggregateIdResolver,
                null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", "  ", "tenant_id", 5L))
                .build();

        List<ProjectionRegister> registers = spiEngine.route(event);
        assertTrue(registers.isEmpty());
        verify(metrics).dropped("resolve-aggregate");
    }

    @Test
    @DisplayName("租户列大小写不敏感匹配")
    void tenantColumnCaseInsensitive() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L, "TENANT_ID", 77L))
                .build();
        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(1, registers.size());
        assertEquals(77L, registers.get(0).getTenantId());
    }

    @Test
    @DisplayName("租户解析器严格抛错：计数 resolve-tenant 并跳过该投影登记")
    void tenantResolverThrowsDropsWithAlert() {
        TenantResolver tenantResolver = mock(TenantResolver.class);
        when(tenantResolver.resolveTenantId(any())).thenThrow(
                new IllegalArgumentException("行变更事件租户列缺失或为空, 租户列: tenant_id, 表: oms_order"));

        CdcRouteEngine throwingEngine = new CdcRouteEngine(registry, tenantResolver, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();

        assertTrue(throwingEngine.route(event).isEmpty());
        verify(metrics).dropped("resolve-tenant");
    }

    @Test
    @DisplayName("源表名大小写差异不影响路由")
    void tableNameNormalizedForRouting() {
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("OMS_ORDER")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();
        List<ProjectionRegister> registers = engine.route(event);
        assertEquals(1, registers.size());
    }

    @Test
    @DisplayName("多表 fan-out：同一投影订阅的表各自生成登记")
    void fanOutAcrossTables() {
        CdcRowChangeEvent headerEvent = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();
        List<ProjectionRegister> headerRegisters = engine.route(headerEvent);
        assertEquals(1, headerRegisters.size());
        assertEquals("order-summary", headerRegisters.get(0).getProjectionCode());

        CdcRowChangeEvent lineEvent = CdcRowChangeEvent.builder()
                .table("oms_order_line")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", 1L))
                .build();
        List<ProjectionRegister> lineRegisters = engine.route(lineEvent);
        assertEquals(1, lineRegisters.size());
    }

    private static ProjectionDescriptor aggregateDescriptor() {
        return new ProjectionDescriptor() {
            @Override
            public String projectionCode() { return "agg-order"; }
            @Override
            public Set<String> sourceTables() {
                return Set.of("oms_order", "oms_order_line", "oms_order_ext");
            }
            @Override
            public String aggregateKeyColumn() { return "order_no"; }
            @Override
            public String aggregateKeyColumnFor(String sourceTable) {
                if ("oms_order_line".equals(sourceTable)) return "order_id";
                if ("oms_order_ext".equals(sourceTable)) return "bill_no";
                return "order_no";
            }
            @Override
            public String versionColumnFor(String sourceTable) {
                if ("oms_order_line".equals(sourceTable) || "oms_order_ext".equals(sourceTable)) {
                    return null;
                }
                return "version";
            }
            @Override
            public String tenantColumn() { return "tenant_id"; }
            @Override
            public String queryTable() { return "oms_order_q"; }
            @Override
            public Set<String> queryUniqueKeys() { return Set.of("order_no"); }
        };
    }

    @Test
    @DisplayName("aggregate: 头表事件用头表聚合键列")
    void aggregateHeaderUsesHeaderKey() {
        CdcRouteEngine aggEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(aggregateDescriptor())),
                null, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.UPDATE)
                .afterImage(Map.of("order_no", "ORD001", "version", 5L))
                .build();
        List<ProjectionRegister> registers = aggEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("ORD001", registers.get(0).getAggregateId());
        assertEquals(5L, registers.get(0).getRequestedVersion());
    }

    @Test
    @DisplayName("aggregate: 行表事件用外键列而非头表聚合键列")
    void aggregateLineUsesForeignKey() {
        CdcRouteEngine aggEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(aggregateDescriptor())),
                null, null, null, metrics);
        Map<String, Object> after = new HashMap<>();
        after.put("line_id", 10L);
        after.put("order_id", "ORD002");
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order_line")
                .changeType(ChangeType.INSERT)
                .afterImage(after)
                .build();
        List<ProjectionRegister> registers = aggEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("ORD002", registers.get(0).getAggregateId());
    }

    @Test
    @DisplayName("aggregate: 行表无 version 列时 requestedVersion 兜底 0")
    void aggregateLineVersionZero() {
        CdcRouteEngine aggEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(aggregateDescriptor())),
                null, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order_line")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("order_id", "ORD003"))
                .build();
        List<ProjectionRegister> registers = aggEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals(0L, registers.get(0).getRequestedVersion());
    }

    @Test
    @DisplayName("aggregate: 扩展表事件用其独立外键列")
    void aggregateExtraUsesForeignKey() {
        CdcRouteEngine aggEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(aggregateDescriptor())),
                null, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order_ext")
                .changeType(ChangeType.UPDATE)
                .afterImage(Map.of("bill_no", "ORD004"))
                .build();
        List<ProjectionRegister> registers = aggEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("ORD004", registers.get(0).getAggregateId());
    }

    @Test
    @DisplayName("投影定义声明源表无租户列：跳过校验落到 0L，不触发严格解析器与丢弃")
    void declaredTenantlessSourceTableSkipsValidation() {
        ProjectionDefinition definition = ProjectionDefinition.builder("CONFIG_READ_MODEL")
                .target("query", "cfg_query", root -> root
                        .uniqueKeyColumns("id")
                        .base("oms_business", "oms_order", b -> b.key("id"))
                        .support("shared", "oms_config", s -> s
                                .key("id")
                                .noTenantColumn()))
                .build();
        MappingProjectionDescriptor descriptor = new MappingProjectionDescriptor(definition.toGraph());

        // 严格解析器：任何租户校验都抛异常（模拟非豁免表缺失租户列）
        TenantResolver strictResolver = mock(TenantResolver.class);
        when(strictResolver.resolveTenantId(any())).thenThrow(
                new IllegalArgumentException("行变更事件租户列缺失或为空"));

        CdcRouteEngine engine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(descriptor)), strictResolver, null, null, metrics);

        // 无租户列的 support 源表事件：声明跳过校验，解析器不被调用，落到 0L
        CdcRowChangeEvent configEvent = CdcRowChangeEvent.builder()
                .schema("shared")
                .table("oms_config")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("id", 9001L))
                .build();
        List<ProjectionRegister> configRegisters = engine.route(configEvent);
        assertEquals(1, configRegisters.size());
        assertEquals(0L, configRegisters.get(0).getTenantId());
        verify(strictResolver, never()).resolveTenantId(any());
        verify(metrics, never()).dropped(anyString());

        // 有租户列的基础表事件但行内缺失租户列：仍走严格解析器，抛错丢弃并告警
        CdcRowChangeEvent orderEvent = CdcRowChangeEvent.builder()
                .schema("oms_business")
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of("id", 9002L))
                .build();
        assertTrue(engine.route(orderEvent).isEmpty());
        verify(metrics).dropped("resolve-tenant");
    }

    // ─── SUPPORT 外键 → 根聚合键反查（Phase 2 路由层） ───

    /**
     * 发货单读模型：根聚合键 delivery_order_no；根级 SUPPORT store_ext
     * 按 fulfillment_no 关联并声明 parentKey（父表关联列 ≠ 聚合键），
     * 描述符应为 store_ext 生成反查元数据。
     */
    private static ProjectionDescriptor deliveryOrderDescriptor() {
        ProjectionDefinition definition = ProjectionDefinition.builder("DELIVERY_QUERY")
                .target("query", "delivery_order_query", root -> root
                        .uniqueKeyColumns("delivery_order_no")
                        .base("oms", "delivery_order",
                                source -> source.key("delivery_order_no"))
                        .support("oms", "store_ext", source -> source
                                .key("fulfillment_no")
                                .noTenantColumn()
                                .parentKey("fulfillment_no")))
                .build();
        return new MappingProjectionDescriptor(definition.toGraph());
    }

    @Test
    @DisplayName("SUPPORT 反查：外键值经反查器翻译成根聚合键值后登记")
    void supportEventReverseLookedUpToRootAggregateKey() {
        SupportForeignKeyResolver resolver = mock(SupportForeignKeyResolver.class);
        // fulfillment_no='F1' → delivery_order_no='D1'（store_ext 无租户列，tenantId 为 null）
        when(resolver.resolveParents(eq("DELIVERY_QUERY"), any(), eq("F1")))
                .thenReturn(List.of(new SupportParentHit("D1", null)));

        CdcRouteEngine lookupEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, resolver, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("store_ext").changeType(ChangeType.UPDATE)
                .afterImage(Map.of("fulfillment_no", "F1", "store_name", "门店"))
                .build();

        List<ProjectionRegister> registers = lookupEngine.route(event);
        assertEquals(1, registers.size());
        // 登记的是根聚合键值，不是外键值
        assertEquals("D1", registers.get(0).getAggregateId());
        assertEquals(0L, registers.get(0).getTenantId()); // store_ext 无租户列声明
        verify(resolver).resolveParents(eq("DELIVERY_QUERY"),
                any(SupportParentLookup.class), eq("F1"));
    }

    @Test
    @DisplayName("tenant-less SUPPORT：经父表反查得到根 BASE 真实租户，不再落到默认 0L")
    void tenantlessSupportResolvesTenantFromParentRow() {
        SupportForeignKeyResolver resolver = mock(SupportForeignKeyResolver.class);
        // 反查一次取回根聚合键 + 父行真实租户（88）：租户解析不再落到默认 0L
        when(resolver.resolveParents(eq("DELIVERY_QUERY"), any(), eq("F1")))
                .thenReturn(List.of(new SupportParentHit("D1", 88L)));

        CdcRouteEngine lookupEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, resolver, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("store_ext").changeType(ChangeType.UPDATE)
                .afterImage(Map.of("fulfillment_no", "F1", "store_name", "门店"))
                .build();

        List<ProjectionRegister> registers = lookupEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("D1", registers.get(0).getAggregateId());
        assertEquals(88L, registers.get(0).getTenantId()); // 真实租户，不再 0L
        verify(resolver).resolveParents(eq("DELIVERY_QUERY"),
                any(SupportParentLookup.class), eq("F1"));
    }

    @Test
    @DisplayName("tenant-less SUPPORT：父表反查不到租户时退化为默认 0L（兼容旧行为）")
    void tenantlessSupportFallsBackToZeroWhenParentTenantUnresolved() {
        SupportForeignKeyResolver resolver = mock(SupportForeignKeyResolver.class);
        // 父行存在但反查未带回租户（tenantId=null）：应退化到默认 0L，而非抛错阻断
        when(resolver.resolveParents(eq("DELIVERY_QUERY"), any(), eq("F1")))
                .thenReturn(List.of(new SupportParentHit("D1", null)));

        CdcRouteEngine lookupEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, resolver, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("store_ext").changeType(ChangeType.UPDATE)
                .afterImage(Map.of("fulfillment_no", "F1"))
                .build();

        List<ProjectionRegister> registers = lookupEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals(0L, registers.get(0).getTenantId());
    }

    @Test
    @DisplayName("SUPPORT 反查快路径：事件行自带根聚合键列时免回源")
    void supportEventCarriesRootKeySkipsResolver() {
        SupportForeignKeyResolver resolver = mock(SupportForeignKeyResolver.class);
        CdcRouteEngine lookupEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, resolver, metrics);

        Map<String, Object> after = new HashMap<>();
        after.put("fulfillment_no", "F1");
        after.put("delivery_order_no", "D9"); // 事件行冗余了根聚合键列
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("store_ext").changeType(ChangeType.UPDATE)
                .afterImage(after).build();

        List<ProjectionRegister> registers = lookupEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("D9", registers.get(0).getAggregateId());
        verify(resolver, never()).resolveParents(anyString(), any(), anyString());
    }

    @Test
    @DisplayName("SUPPORT 反查未命中：计数 resolve-aggregate 丢弃，交由对账兜底")
    void supportReverseLookupMissDrops() {
        SupportForeignKeyResolver resolver = mock(SupportForeignKeyResolver.class);
        when(resolver.resolveParents(anyString(), any(), anyString())).thenReturn(List.of());

        CdcRouteEngine lookupEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, resolver, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("store_ext").changeType(ChangeType.UPDATE)
                .afterImage(Map.of("fulfillment_no", "F404"))
                .build();

        assertTrue(lookupEngine.route(event).isEmpty());
        verify(metrics).dropped("resolve-aggregate");
    }

    @Test
    @DisplayName("未装配反查器：SUPPORT 事件维持外键值登记（向后兼容，不阻断）")
    void supportEventWithoutResolverKeepsForeignKey() {
        CdcRouteEngine noResolverEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("store_ext").changeType(ChangeType.UPDATE)
                .afterImage(Map.of("fulfillment_no", "F1"))
                .build();

        List<ProjectionRegister> registers = noResolverEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("F1", registers.get(0).getAggregateId());
    }

    @Test
    @DisplayName("基表事件不触发反查：只有声明反查元数据的 SUPPORT 表才走反查")
    void baseTableEventNeverTriggersReverseLookup() {
        SupportForeignKeyResolver resolver = mock(SupportForeignKeyResolver.class);
        CdcRouteEngine lookupEngine = new CdcRouteEngine(
                new ProjectionRouteRegistry(List.of(deliveryOrderDescriptor())),
                null, null, null, resolver, metrics);
        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .schema("oms").table("delivery_order").changeType(ChangeType.INSERT)
                .afterImage(Map.of("delivery_order_no", "D1", "tenant_id", 1L))
                .build();

        List<ProjectionRegister> registers = lookupEngine.route(event);
        assertEquals(1, registers.size());
        assertEquals("D1", registers.get(0).getAggregateId());
        verify(resolver, never()).resolveParents(anyString(), any(), anyString());
    }
}
