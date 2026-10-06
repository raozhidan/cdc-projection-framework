# CDC Projection 接入指南

> 本文面向需要把源库数据持续投影到查询库读模型的消费方。标准投影只通过 Java DSL 注册
> `ProjectionDefinition`，不提供投影 YAML 配置入口。架构原理请参阅 [architecture.md](./architecture.md)，
> API 速查请参阅 [api-reference.md](./api-reference.md)。

## 1. 接入前提

### 1.1 环境要求

- JDK 17+、Spring Boot 3.3.x
- Redis：任务存储与跨实例通知
- 源库与查询库：MySQL / PostgreSQL
- 消息队列：内置 RocketMQ 5.x 适配；其他 MQ 可通过开放契约自行接入

### 1.2 源库前提

| 前提 | 要求 |
| --- | --- |
| binlog 模式 | `ROW`，且 `binlog_row_image=FULL` |
| 行结构 | 源表具备租户列、聚合键列，以及用于版本复核的版本列 |
| 订阅范围 | Canal 只订阅参与投影的业务表白名单，排除查询库表、控制表与 Outbox/Inbox 表 |

### 1.3 语义说明

| 路径 | 数据来源 | 说明 |
| --- | --- | --- |
| 全量回溯 | 源库一致读 | `AggregateJdbcSnapshotLoader` 在只读 `REPEATABLE_READ` 事务中加载整棵目标树，是正确性基准 |
| 增量优先 | binlog 快照 | `IncrementalAggregateJdbcLoader` 依次读取进程内上下文与 Redis 快照，命中时构建增量；未命中自动回退全量 |

## 2. Maven 依赖

```xml
<dependency>
    <groupId>org.cdcproj</groupId>
    <artifactId>cdc-projection-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

starter 传递引入 `cdc-projection-core`，并自带 Spring Data Redis 与 RocketMQ 5.x gRPC 客户端适配，
不依赖任何内部私有模块。

## 3. 最小接入步骤

### 3.1 配置数据源解析

源侧通过 `DataSourceResolver` 解析，默认实现要求容器中只有一个候选 `DataSource`。
查询侧通过 `QueryDataSourceResolver` 解析，默认委派给源侧解析器。

读写分离时，注册自定义 `QueryDataSourceResolver`：

```java
@Bean
public QueryDataSourceResolver fulfillmentQueryDataSourceResolver(
        @Qualifier("queryDataSource") DataSource queryDataSource) {
    return projectionCode -> queryDataSource;
}
```

Loader 使用源数据源与只读 `REPEATABLE_READ` 事务，Writer 使用查询数据源与写事务；
schema 内省同样按这两个解析器分别读取。

### 3.2 注册标准投影

投影结构在 Java Bean 中声明。下例根目标由一个 BASE 源驱动，带一个 childTarget 子目标，并演示枚举转换：

```java
@Configuration
public class FulfillmentProjectionConfig {

    @Bean
    public ProjectionDefinition fulfillmentProjectionDefinition() {
        return ProjectionDefinition.builder("fulfillment-forward-query")
                .schema(DiffMode.VALIDATE, true, true)
                .excludeTargetColumns("projected_at")
                .target("oms_fulfillment_query", "oms_fulfillment_order_forward_query", root -> root
                        .uniqueKeyColumns("fulfillment_no")
                        .versionColumn("version")
                        .base("oms_fulfillment", "oms_fulfillment_order",
                                source -> source.key("fulfillment_no").tenantColumn("tenant_id"))
                        .column("status_text", column -> column.from("status")
                                .enumTransform(Map.of("1", "WAIT_SHIP", "2", "SHIPPED"), "UNKNOWN"))
                        .childTarget("oms_fulfillment_query", "oms_fulfillment_order_item_query", child -> child
                                .foreignKeyColumn("fulfillment_no")
                                .uniqueKeyColumns("item_no")
                                .base("oms_fulfillment", "oms_fulfillment_order_item",
                                        source -> source.key("fulfillment_no").tenantColumn("tenant_id"))
                                .column("item_no", column -> column.from("item_no"))))
                .build();
    }
}
```

应用配置只保留 Worker、Redis、消费者、通知等运行参数：

```yaml
cdc-projection:
  enabled: true
  consumer:
    mq-enabled: true
    topic: cdc-row-change
  notify:
    enabled: true
```

> 不要在配置文件中声明投影映射。投影编码、目标树与列规则全部来自 `ProjectionDefinition` Bean。

### 3.3 MQ 与 Redis

`consumer.mq-enabled=true`（默认）时，框架注册监听器消费 CDC 行变更消息。不开启 MQ 时，
显式关闭该开关并由业务代码调用 `ProjectionRegistrar.register(...)`。

配置 `consumer.endpoints` 后内置 RocketMQ 5.x 适配自动创建 PushConsumer：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `consumer.topic` | `cdc-row-change` | 行变更消息 topic |
| `consumer.consumer-group` | `cdc-projection-group` | 多实例共享消费组，负载均摊 |
| `consumer.tags` | `*` | Canal 投递的 tag 通常为 `CANAL_CDC` |
| `consumer.endpoints` | 空 | gRPC 接入点，形如 `127.0.0.1:8080`；留空不启动内置消费者 |
| `consumer.access-key` / `secret-key` | 空 | ACL 凭据 |

消费契约与客户端解耦：其他 MQ（Kafka、Pulsar 等）场景下把 `consumer.mq-enabled=false`，
自行订阅并转换为 `CdcMessage`，再调用容器中的 `CdcMessageListener` Bean；返回
`ConsumeResult.SUCCESS` 确认，`FAILURE` 交 MQ 重投。

Redis 任务存储由 `StringRedisTemplate` 自动装配，也可自行提供 `ProjectionTaskStore`。

### 3.4 消息格式（Canal FlatMessage JSON）

**前置条件**：Canal 投递端必须配置 `canal.mq.flatMessage=true`。消费者只解析 JSON 对象文本；
非 JSON 投递按坏消息丢弃并打印 warn，不进入重投。

Canal FlatMessage 按 `data` 数组逐行展开为 `CdcRowChangeEvent`：

- `database` / `table`：源库名与表名，用于应用层 `schema.table` 路由；
- `type`：`INSERT` / `UPDATE` / `DELETE`；`isDdl=true` 的 DDL 直接跳过不登记；
- `data`：变更后行镜像数组。INSERT/UPDATE 为新行全量列，DELETE 为被删除行；列值统一为字符串，SQL NULL 为 JSON null；
- `old`：仅 UPDATE 存在，按下标对齐，只含实际变更的列及旧值；
- `ts`：Canal 投递时间戳（毫秒）。

镜像语义：UPDATE 的变更前镜像 = 变更后全量行用同下标 `old` 覆盖；INSERT 无前镜像，DELETE 无后镜像。

> **坐标与水位限制**：FlatMessage 不含 binlog 位点，事件坐标只有 `database` 与 `ts`。
> 因此基于位点的水位短路在 flatMessage 投递下不可用；需要该能力时须改用携带 binlog 坐标的投递格式（需自行扩展解析器）。

坏消息处理：空体、非法 JSON、未知 `type` 等解析失败只记丢弃指标并直接 ack，避免坏消息无限重试；
登记失败返回 FAILURE 交 MQ 重投（登记侧幂等）。

## 4. Java DSL 详解

### 4.1 图级 DSL

入口为 `ProjectionDefinition.builder(projectionCode)`：

| 方法 | 默认值 | 作用 |
| --- | --- | --- |
| `driver(String)` | `CDC` | 标识变更驱动 |
| `watermark(ownerVersion, revision, writerEpoch)` | `applied_owner_version`、`applied_revision`、`applied_writer_epoch` | 指定读表水位列 |
| `schema(DiffMode, fingerprintEnabled, refreshEndpointEnabled)` | `VALIDATE`、`true`、`false` | 启动期 schema 校验与端点能力 |
| `runtime(enableIncremental, enableRebuild)` | `true`、`true` | 增量与重建能力 |
| `excludeTargetColumns(String...)` | 空 | 排除框架不应写入的读表列 |
| `target(schema, table, customizer)` | 无 | 声明唯一根目标 |
| `build()` | 无 | 校验并编译为 `ProjectionGraph` |

一个定义只能调用一次 `target(...)`，第二次调用抛异常。多个独立读模型注册多个 Bean，
各自使用全局唯一的 `projectionCode`，拥有独立路由、Worker 与 Redis 任务维度。

### 4.2 BASE、SUPPORT 与 childTarget

| 角色 | 位置 | 语义 |
| --- | --- | --- |
| `BASE` | 根目标与每个 childTarget | 读表行主数据来源，1:1；删除时删除读表行 |
| `SUPPORT` | 根目标与每个 childTarget | 补充字段来源，1:1，可多个；删除时退化全量重算 |

根目标与每个 childTarget 必须恰好一个 `.base(...)`；父到子的 1:N 由 `childTarget(...)` 树表达。
源绑定构建器支持：

```java
source.key("fulfillment_no")            // 必填：本源表侧关联列，回读按此定位
        .parentKey("fulfillment_no")    // 可选：父表侧关联列，声明后支持 1:N 扇出
        .tenantColumn("tenant_id")      // 可选：不声明则继承目标节点租户列（默认 tenant_id）
        .priority(10)                   // 多 SUPPORT 写同列时的合并优先级，数值小者先合并
        .excludeColumns("id");          // 合并时排除的源列
```

无租户列的共享表/配置表用 `.noTenantColumn()` 显式声明，此时业务键必须全局唯一。

关联配置决策：

1. `.key(...)` 必填；
2. 父表关联列与聚合键不同名时必须声明 `.parentKey(...)`；同名可省略，走聚合键值透传；
3. 无租户列的源表必须声明 `.noTenantColumn()`。

1:N 扇出：根级 SUPPORT 声明 `parentKey` 后，SUPPORT 自身变更经外键反查父表并按全部命中行扇出登记；
子级 SUPPORT 扇出暂不启用，依赖定时对账兜底。装配期 `ProjectionJoinSelfCheck` 会对疑似缺失
`parentKey` 的配置输出 WARN。

### 4.3 列规则

```java
.column("status_text", column -> column
        .from("status")
        .enumTransform(Map.of("1", "WAIT_SHIP"), "UNKNOWN")
        .nullPolicy(NullPolicy.KEEP)
        .writePolicy(WritePolicy.WRITE)
        .precedence(100))
.column("display_name", column -> column.coalesce("nickname", "name"))
.column("amount_text", column -> column.spel("#currentRow['amount'].toString()"))
.column("item_count", column -> column.aggregate("COUNT(*)", "oms_fulfillment_order_item", "fulfillment_no"))
.column("normalized_status", column -> column.transform("custom", Map.of("rule", "status-normalize")))
.column("source_version", column -> column.readOnly());
```

目标节点还可设置 `.mergePolicy(MergePolicy)`（默认 `PRIMARY_WINS`）与
`.incrementalPolicy(IncrementalPolicy)`（默认 `UPSERT_ROW`）。BASE 删除固定删行，
SUPPORT 删除固定退化全量，不提供可覆盖的删除策略。

标准实现示例见 verify 模块的 `FulfillmentProjectionDefinition`。

## 5. 自定义 SPI 模式

复杂 join、远程富化或非标准快照语义，可手写并注册 `ProjectionDescriptor`、
`SnapshotLoader<T>`、`QueryWriter<T>` Bean。多投影并存时实现 `ProjectionBound` 返回所属编码：

```java
@Bean
public ProjectionDescriptor orderSummaryDescriptor() {
    return new OrderSummaryDescriptor();
}

@Bean
public SnapshotLoader<OrderSummary> orderSummaryLoader() {
    return new OrderSummaryLoader();
}

@Bean
public QueryWriter<OrderSummary> orderSummaryWriter() {
    return new OrderSummaryWriter();
}
```

自定义 Writer 仍应在查询库事务中按 `(writerEpoch, revision)` 执行 CAS；自定义 Loader 不自动获得
增量快照路径，按需自行处理事件上下文，否则按全量回溯实现即可。

## 6. 读表结构要求

读表根目标与每张子目标表都应具备与 `uniqueKeyColumns(...)` 对应的唯一约束：

| 列 | 要求 |
| --- | --- |
| `tenant_id` 与业务唯一键 | 建议组成 PRIMARY KEY 或 UNIQUE 索引 |
| 业务列 | 与源绑定和列规则匹配 |
| `applied_owner_version` | 保存源版本 |
| `applied_revision` | 保存任务 revision |
| `applied_writer_epoch` | 保存 Writer epoch |

## 7. SPI 扩展点

所有扩展点都是普通 Spring Bean。返回具体 `projectionCode()` 的 Bean 只服务该投影；
返回 `null` 的 Bean 作为全局默认实现。

| SPI | 用途 |
| --- | --- |
| `MergeResolver` | SUPPORT 与 BASE 写同一目标列时的冲突处理 |
| `IncrementalRouter` | 按源角色、目标层级与事件类型决定增量动作 |
| `DirtyScopeResolver` | 将源表变更归类为脏范围 |
| `DataSourceResolver` / `QueryDataSourceResolver` | 解析源侧 / 查询侧数据源 |
| `ProjectionTaskStore` | 替换 Redis 任务存储 |
| `SnapshotEventStore` | 替换跨实例快照存储 |
| `RebuildInflightProvider` | 重建期间排除不应领取的任务 |
| `ReconcileCandidateProvider` | 游标式提供待对账聚合候选 |
| `ReconcileChecker` | 比对源库与读表，返回差异描述 |

多投影并存时，同类 SPI 的多个实现应通过 `ProjectionBound` 绑定到具体投影；多于一个未绑定实现视为配置错误。

## 8. 对账与死信运营

### 8.1 接入对账

```java
@Bean
public ReconcileCandidateProvider fulfillmentReconcileProvider() {
    return (projectionCode, cursor, limit) -> {
        List<AggregateRef> refs = loadCandidates(cursor, limit);
        return new ReconcileBatch(refs, nextCursor(refs));
    };
}

@Bean
public ReconcileChecker fulfillmentReconcileChecker() {
    return (tenantId, aggregateId) -> hasDiff(tenantId, aggregateId) ? "query 缺少根行" : null;
}
```

候选提供者与检查器必须同时存在，扫描器才会启动。差异登记计数为
`cdc.projection.reconciled.total`（tag `projectionCode`）。

### 8.2 失败 / 死信重放

先开启管理端点：

```yaml
cdc-projection:
  admin:
    enabled: true
```

```text
GET  /actuator/cdc-projection/tasks?projectionCode=xxx&status=DEAD&limit=100
POST /actuator/cdc-projection/tasks/replay?projectionCode=xxx&status=DEAD&limit=100
```

只允许重放 `FAILED` / `DEAD`；端点不接受直接传入聚合标识，列表只返回定位信息与标准错误码。

## 9. 配置参考

下表仅包含运行框架的配置，不包含投影结构（投影结构一律由 Java DSL 声明）。

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `cdc-projection.enabled` | true | 总开关 |
| `...redis.namespace` | `cdc:projection` | Redis Key 命名空间 |
| `...redis.done-ttl-seconds` | 86400 | 完成任务保留时长 |
| `...redis.claim-batch-size` | 10 | 单次领取批量 |
| `...redis.claimed-gc-enabled` | true | 领取前回收过期租约 |
| `...worker.lease-seconds` | 60 | 任务租约时长 |
| `...worker.poll-interval-millis` | 200 | 无任务时轮询间隔 |
| `...worker.retry-max-attempts` | 3 | 最大重试次数 |
| `...worker.retry-backoff-seconds` | 5 | 普通失败退避 |
| `...worker.dependency-backoff-seconds` | 30 | 依赖未就绪退避 |
| `...worker.scan-interval-millis` | 1000 | 保底扫描间隔 |
| `...worker.scan-limit` | 100 | 单次扫描上限 |
| `...worker.dead-letter-threshold` | 10 | 技术失败死信阈值 |
| `...worker.threads` | CPU 核数 | Worker 线程数 |
| `...worker.claim-owner` | 自动生成 | 领取者标识 |
| `...worker.writer-epoch` | 0 | Writer epoch |
| `...consumer.mq-enabled` | true | MQ 消费入口开关 |
| `...consumer.topic` | `cdc-row-change` | 行变更 topic |
| `...consumer.consumer-group` | `cdc-projection-group` | 消费组 |
| `...consumer.tags` | `*` | 订阅 tag |
| `...consumer.endpoints` | 空 | RocketMQ gRPC 接入点；留空不启动内置消费者 |
| `...consumer.access-key` / `secret-key` | 空 | ACL 凭据 |
| `...consumer.consumption-thread-count` | 20 | 消费并发线程数 |
| `...consumer.max-cache-message-count` | 1024 | 单次最大缓存消息数 |
| `...observer.metrics-enabled` | true | 指标开关 |
| `...observer.health-enabled` | true | 健康检查开关 |
| `...notify.enabled` | false | 跨实例通知与快照共享开关 |
| `...notify.snapshot-ttl-seconds` | 300 | 快照 TTL |
| `...notify.listener-retry-backoff-millis` | 1000 | 监听重试间隔 |
| `...reconcile.enabled` | true | 对账装配开关（还需候选提供者与检查器才真正启动） |
| `...reconcile.initial-delay-millis` | 60000 | 首次扫描延迟 |
| `...reconcile.scan-interval-millis` | 30000 | 扫描周期 |
| `...reconcile.batch-size` | 200 | 单批候选数 |
| `...reconcile.max-registrations-per-round` | 500 | 单轮最多登记任务数 |
| `...admin.enabled` | false | 管理端点（写操作）开关 |
| `...admin.max-limit` | 100 | 单次列表/重放最大条数（实现侧上限 500） |

## 10. 接入验证清单

1. 启动日志包含投影合成成功记录与对应 `projectionCode`。
2. 写入一条源表变更，任务完成日志显示增量快照命中或全量回溯回退。
3. 核对根目标与全部子目标数据，水位三元组非空且单调。
4. 多实例部署开启 `notify.enabled=true`，确认非登记实例可恢复跨实例快照，缺失时可回退全量。
5. 检查 `/actuator/health` 中的投影健康信息，按需访问 schema 查询或刷新端点。
6. 启用对账时，确认启动日志出现对账装配完成；人为制造一处读表差异，观察对账指标增长并被 Worker 修正。
7. 开启管理端点时，先 GET 核对死信清单，再 POST 重放，确认任务回到 PENDING 并完成。

## 11. 常见问题

| 现象 | 处理方式 |
| --- | --- |
| 启动报缺少任务存储 | 提供 `StringRedisTemplate`，或注册自定义 `ProjectionTaskStore` |
| 多数据源下读表写到源库 | 注册 `QueryDataSourceResolver`，为该投影返回查询库数据源 |
| 第二个根 `target(...)` 报错 | 拆为另一个 `ProjectionDefinition` Bean 并使用新的 `projectionCode` |
| 增量总是回退全量 | 检查通知开关、快照 TTL、事件上下文与 Redis 可达性；回退是正确性保护，不是失败 |
| 写入结果为 STALE | 更高水位已先完成写入；持续发生时检查 `writer-epoch` 发布策略 |
| 配了对账 SPI 但日志显示未启用 | 候选提供者与检查器必须同时存在，且 `reconcile.enabled` 未被关闭 |
| 对账链路报「无法唯一路由」启动失败 | 多个未绑定同类型 SPI；让实现类实现 `ProjectionBound` |
| 死信重放后立刻再次 DEAD | 根因未消除（源库不可达、映射列缺失等）；先看错误码修复后再重放 |
