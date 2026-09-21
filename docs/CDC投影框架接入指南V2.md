# CDC 投影框架接入指南 V2

> 本文面向需要把源库数据持续投影到查询库读模型的消费方。标准投影只通过 Java DSL 注册 `ProjectionDefinition`，不提供投影 YAML 配置入口。

## 1. 目标与语义

框架把源库中的聚合数据同步到查询库读表，并以水位三元组保证幂等和旧写拒绝。

| 路径 | 数据来源 | 说明 |
| --- | --- | --- |
| 全量回溯 | 源库一致读 | `AggregateJdbcSnapshotLoader` 在只读 `REPEATABLE_READ` 事务中加载根目标和子目标树，是正确性基准。 |
| 增量优先 | binlog 快照 | `IncrementalAggregateJdbcLoader` 依次读取 `CdcEventHolder`、`SnapshotEventStore`，命中时构建增量快照；未命中时回退为全量回溯。 |

全量路径以源库回溯结果为准。增量路径优先使用 CDC 事件快照，快照缺失、过期或不完整时自动回退到全量查询。

## 2. 数据流

```text
binlog 行变更 (CdcRowChangeEvent)
    |
    v
CdcRouteEngine -> ProjectionRegistrar -> RedisProjectionTaskStore
    |                                      |
    |                                      v
    |                              ProjectionWorker
    |                                      |
    |                                      +-> IncrementalAggregateJdbcLoader
    |                                      |      1. CdcEventHolder
    |                                      |      2. SnapshotEventStore
    |                                      |      3. AggregateJdbcSnapshotLoader 回退
    |                                      |
    +-> RedisSnapshotEventStore / RedisNotifier
                                           |
                                           v
                               AggregateJdbcQueryWriter
```

`ProjectionDefinition` 在启动时编译为 `ProjectionGraph`。`DdlIntrospectionService` 分别读取源库和查询库 schema，`JdbcProjectionPlanCompiler` 将图编译为 `JdbcProjectionPlan`。`ProjectionDefinitionAutoConfiguration` 为每个定义注册 `MappingProjectionDescriptor`、`IncrementalAggregateJdbcLoader` 与 `AggregateJdbcQueryWriter`。

### 2.1 事件处理时序

```mermaid
sequenceDiagram
    participant S as 源库
    participant M as MQ
    participant R as CdcRouteEngine
    participant G as ProjectionRegistrar
    participant T as RedisProjectionTaskStore
    participant W as ProjectionWorker
    participant Q as 查询库

    S->>M: binlog 行变更
    M->>R: CdcRowChangeEvent
    R->>G: ProjectionRegister
    G->>T: registerOrUpdate
    G->>G: 保存本地和跨实例快照上下文
    W->>T: claim
    W->>W: 增量快照命中，或回退全量回溯
    W->>Q: 根目标和子目标在同一写事务提交
    W->>T: complete 或 markRetry
```

### 2.2 任务、快照与通知

| 组件 | 职责 |
| --- | --- |
| `RedisProjectionTaskStore` | 保存任务事实、版本、脏范围、领取租约和完成状态。 |
| `RedisSnapshotEventStore` | 保存跨实例可恢复的 `afterImage` 与变更上下文。 |
| `RedisProjectionNotifier` / `RedisNotifyListener` | 发送和接收即时唤醒信号。通知丢失由周期扫描补偿。 |

通知不是任务真相源，快照也不是任务状态。任务登记成功后，即使通知或快照不可用，Worker 仍可通过扫描和全量回溯完成投影。

### 2.3 统一 Topic 的 schema.table 路由

多个源库向同一个 CDC RocketMQ Topic 发布事件时，`CdcRouteEngine` 以
`schema.table` 作为主路由键。事件携带非空 schema 时，框架先精确匹配对应的
`schema.table`，命中后不会合并裸表路由，因此不同 schema 下的同名表不会串路由。

标准 `ProjectionDefinition` 的 `base(schema, table, ...)` 和 `support(schema, table, ...)`
会同时暴露 `schema.table` 与裸表名：前者用于精确路由，后者用于 schema 缺失事件的
兼容查找。手写旧式 `ProjectionDescriptor` 且只声明裸表名时，在事件 schema 非空但没有
精确匹配时仍可作为兼容回退；带 schema 的描述符不会通过该回退匹配其他 schema 的同名表。
自定义 descriptor 需要 schema 精确路由时，应覆盖 `qualifiedSourceTables()` 并继续在
`sourceTables()` 中提供对应裸表名。

框架不使用 RocketMQ Tag 进行表过滤，表路由完全由应用层事件中的 schema 和 table 完成。

### 2.4 独立读模型与 childTarget 子表

一个 `ProjectionDefinition` 只定义一个独立读模型，且只能调用一次根 `target(...)`。第二次调用会抛出异常。

多个独立读模型应注册多个 `ProjectionDefinition` Bean，每个 Bean 使用全局唯一的 `projectionCode`。每个编码都有独立的路由、Worker 和 Redis 任务维度。

`childTarget(...)` 是同一读模型内部的子目标树，不产生独立 Worker 或 Redis 任务。根目标和全部子目标共用一次任务领取、一个 `SnapshotLoader` 和一个查询库写事务。每个 childTarget 自身也是一张读表，必须声明自己的 `base(...)`，也可以继续声明 `support(...)` 和递归 `childTarget(...)`。

## 3. Maven 依赖

```xml
<dependency>
    <groupId>com.lsym</groupId>
    <artifactId>cdc-projection-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

starter 会传递引入 `cdc-projection-core`，并自带 Spring Data Redis 与 RocketMQ 5.x gRPC 客户端适配。框架自身不依赖任何内部私有模块。

## 4. 最小接入步骤

### 4.1 配置数据源解析

源侧通过 `DataSourceResolver` 解析。默认实现要求容器中只有一个候选 `DataSource`。查询侧通过 `QueryDataSourceResolver` 解析，默认 `SameAsBusinessQueryDataSourceResolver` 委派给源侧解析器。

读写分离时，注册自定义 `QueryDataSourceResolver`。Loader 使用源数据源的 `JdbcTemplate` 与只读 `REPEATABLE_READ` 事务，Writer 使用查询数据源的 `JdbcTemplate` 与写事务，`DdlIntrospectionService` 也按这两个解析器分别读取 source 和 target schema。

```java
@Bean
public QueryDataSourceResolver fulfillmentQueryDataSourceResolver(
        @Qualifier("queryDataSource") DataSource queryDataSource) {
    return projectionCode -> queryDataSource;
}
```

### 4.2 注册标准投影

投影结构在 Java Bean 中声明。下面的根目标由一个 BASE 源驱动，带一个 childTarget 子目标，并演示枚举转换。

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

应用配置只保留 Worker、Redis、消费者、通知和观察器等运行参数。例如：

```yaml
lsym:
  cdc:
    projection:
      enabled: true
      consumer:
        mq-enabled: true
        topic: cdc-row-change
      notify:
        enabled: true
```

不要在配置文件中声明投影映射。投影编码、目标树和列规则全部来自 `ProjectionDefinition` Bean。

### 4.3 Redis 与 MQ

默认 `consumer.mq-enabled=true` 时，框架注册 `CdcProjectionBaseMqListener` 消费 CDC 行变更消息。不开启 MQ 时，应显式关闭该开关并由业务代码调用 `ProjectionRegistrar.register(...)`。

框架内置 RocketMQ 5.x 适配层：当配置了 `consumer.endpoints` 时，`RocketMqCdcConsumerBootstrap` 会创建 PushConsumer，按 `consumer.topic` / `consumer.consumer-group` / `consumer.tags` 订阅，并把消息交给 `CdcMessageListener`：

- `consumer.topic`：`cdc-row-change`
- `consumer.consumer-group`：`cdc-projection-group`（多实例共享同一消费组实现负载均摊）
- `consumer.tags`：默认 `*` 订阅全部；Canal 投递的 tag 通常为 `CANAL_CDC`
- `consumer.endpoints`：RocketMQ 5.x gRPC 接入点，形如 `127.0.0.1:8080`；留空则**不启动内置消费者**
- `consumer.access-key` / `consumer.secret-key`：ACL 凭据，未开启 ACL 时留空

消费契约与 MQ 客户端解耦：`CdcMessageListener#consumeMessage(CdcMessage)` 只接收归一化后的消息视图（消息体 / 消息标识 / topic），返回值语义为 `ConsumeResult.SUCCESS`（确认）或 `FAILURE`（交 MQ 重投）。使用 Kafka、Pulsar 等其他 MQ 时，把 `consumer.mq-enabled` 置为 `false`，自行订阅并把消息转换为 `CdcMessage` 后调用容器中的 `CdcMessageListener` Bean 即可。

#### 4.3.1 消息格式（Canal FlatMessage JSON）

**前置条件**：Canal 投递端必须配置 `canal.mq.flatMessage=true`。消费者只解析 JSON 对象文本（首字节为 `{`）；非 JSON 投递（如 `flatMessage=false` 的 protobuf 字节流）按坏消息丢弃并打印 warn，不进入重投。

**① Canal FlatMessage JSON（`canal.mq.flatMessage=true`）**

Canal RocketMQ Connector 以 JSON 文本投递 FlatMessage，消费者按 `data` 数组逐行展开为 `CdcRowChangeEvent`：

- `database` / `table`：源库名与表名，用于应用层 `schema.table` 路由；
- `type`：`INSERT` / `UPDATE` / `DELETE`；`isDdl=true` 的 DDL 语句（CREATE/ALTER 等）直接跳过不登记；
- `data`：变更后行镜像数组。INSERT/UPDATE 为新行全量列，DELETE 为被删除行（作变更前镜像）；列值统一为字符串，SQL NULL 为 JSON null；
- `old`：仅 UPDATE 存在，与 `data` 按下标对齐，每个元素只含实际变更的列及其旧值，其键集合即变更列集合；
- `ts`：Canal 投递时间戳（毫秒），入事件坐标。

镜像语义：UPDATE 的变更前镜像 = 变更后全量行用同下标 `old` 的旧值覆盖；INSERT 无变更前镜像，DELETE 无变更后镜像。未变更列的前镜像值来自变更后行，依赖前镜像做差异判断时应以 `changedColumns` 为准。

> **坐标与水位限制（重要）**：FlatMessage 不含 binlog 位点，事件坐标只有 `database` 与 `ts`，`logfileName`/`logfileOffset` 为空。因此**水位能力（`watermark()`）在 flatMessage 投递下不可用**：位点缺失无法做幂等短路与乱序保护。需要水位的场景必须改用携带 binlog 坐标的投递格式（当前组件未内置，需另行扩展解析器）。

**② 内部自定义单事件 JSON（仅用于无 Canal 环境的验证）**

`beforeImage` / `afterImage` / `changedColumns` / `sourceCoordinates` 结构，由 verify 模块 `CdcEventPublisher` 投递，用于主链路端到端验证，不用于生产 Canal 接入。

**坏消息处理**：空体、非 JSON 投递、非法 JSON、未知 `type` 等解析失败场景只记 `parse-failure`/`unknown-change-type` 丢弃指标并直接 ack（SUCCESS），不进入 MQ 重投，避免坏消息无限重试拖死消费线程——非 JSON 投递重投也永远解析不了，故以 warn 暴露 Canal 配置问题而非静默丢弃；登记失败返回 FAILURE 交 MQ 重投（至少一次投递，登记侧幂等）。框架不使用 RocketMQ Tag 做表过滤，表路由完全由事件中的 schema 和 table 完成。

Redis 任务存储可由 `StringRedisTemplate` 自动装配，也可自行提供 `ProjectionTaskStore`。启用 `notify.enabled=true` 后，框架会保存跨实例快照并发送唤醒信号。

## 5. 代码 DSL 详解

### 5.1 图级 DSL

入口是 `ProjectionDefinition.builder(projectionCode)`：

| 方法 | 默认值 | 作用 |
| --- | --- | --- |
| `driver(String)` | `CDC` | 标识变更驱动。 |
| `watermark(ownerVersion, revision, writerEpoch)` | `applied_owner_version`、`applied_revision`、`applied_writer_epoch` | 指定读表水位列。 |
| `schema(DiffMode, fingerprintEnabled, refreshEndpointEnabled)` | `VALIDATE`、`true`、`false` | 设置启动期 schema 校验与端点能力。 |
| `runtime(enableIncremental, enableRebuild)` | `true`、`true` | 设置增量和重建能力。 |
| `excludeTargetColumns(String...)` | 空 | 排除框架不应写入的读表列。 |
| `target(schema, table, customizer)` | 无 | 声明唯一根目标。 |
| `build()` | 无 | 校验并编译为 `ProjectionGraph`。 |

### 5.2 BASE、SUPPORT 与 childTarget

`SourceRole` 只有两个取值：

| 角色 | 可用位置 | 语义 |
| --- | --- | --- |
| `BASE` | 根目标和每个 childTarget | 当前读表行的主数据来源，与读表行始终 1:1。BASE 行删除会删除对应读表行。 |
| `SUPPORT` | 根目标和每个 childTarget | 当前读表行的补充字段来源，与读表行始终 1:1，可声明多个。SUPPORT 行新增或更新会合并到当前读表行；SUPPORT 行删除会触发全量回溯，缺失列自然置空。 |

根目标和 childTarget 都必须恰好声明一个 `.base(...)`。需要补充列时声明一个或多个 `.support(...)`。父目标到 childTarget 的 1:N 关系由 `childTarget(...)` 树结构表达，不再通过源角色或基数枚举表达。`SourceBindingBuilder` 支持：

```java
source.key("fulfillment_no")            // 本源表侧关联列（必填）：回读按 WHERE <key> = <关联值> 定位本源表行
        .parentKey("fulfillment_no")    // 父表侧关联列（可选）：声明后按父行在该列上的值回读，支持 1:N 扇出
        .tenantColumn("tenant_id")      // 本源表租户列（可选）：不声明则继承目标节点 tenantColumn（默认 tenant_id）
        .priority(10)                   // 多 SUPPORT 写同一列时的合并优先级，数值小者先合并
        .excludeColumns("id");          // 合并时排除的源列（如技术主键、软删标记）
```

无租户列的共享表/配置表/参照表用 `.noTenantColumn()` 显式声明：源库回读不拼接租户谓词，路由落默认租户 0L，此时业务键必须全局唯一。

每个目标节点只有一个 BASE；SUPPORT 按 `priority(...)` 顺序合并，未显式设置时按声明顺序递增。

**关联配置决策树**：

1. `.key(<本源表侧关联列>)` —— 必填。
2. 父表关联列与聚合键不同名（如履约扩展表按 `fulfillment_no` 关联、根聚合键是 `delivery_order_no`）→ 必须声明 `.parentKey(<父表侧关联列>)`；同名（含全部 BASE）可省略，沿用「聚合键值透传」。
3. 租户列：源表有租户列 → `.tenantColumn("tenant_id")` 或省略（继承目标节点）；无租户列 → `.noTenantColumn()`。

**1:N 扇出**：根级 SUPPORT 声明 `parentKey` 后，一个父关联列值可命中多个父行；SUPPORT 源表自身变更经 `SupportForeignKeyResolver` 反查父表（根 BASE 源表），按全部命中行扇出登记，并以命中父行的真实租户落读表。子级 SUPPORT 的扇出暂不启用（1:N 歧义），依赖定时对账兑底。

**启动自检**：装配期执行 `ProjectionJoinSelfCheck`——根级 SUPPORT 未声明 `parentKey` 且其关联列≠根聚合键时输出 WARN 告警（透传模型无法正确定位父行，扇出与乱序场景会丢失或错归并行），提示补 `.parentKey(...)`。

### 5.3 列规则、合并和增量策略

`column(targetColumn, customizer)` 声明目标列规则。`.from(sourceColumn)` 缺省时使用同名列，`.binding(sourceTable)` 可指定来源绑定。可组合使用：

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

目标节点还可设置 `.mergePolicy(MergePolicy)`，默认 `PRIMARY_WINS`，以及 `.incrementalPolicy(IncrementalPolicy)`，默认 `UPSERT_ROW`。BASE 删除固定删除目标行；SUPPORT 删除固定退化全量重算，不提供可覆盖删除策略。

### 5.4 当前验证示例

verify 模块的 `FulfillmentProjectionDefinition.create()` 是当前标准实现示例。它注册一个 `ProjectionDefinition` Bean，声明 `fulfillment-forward-query` 的根目标、BASE 源、版本列、排除列与 `status_text` 枚举转换。`VerifySpiConfig` 同时注册返回查询数据源的 `QueryDataSourceResolver`。verify 的 `application.yml` 不包含投影映射块。

## 6. 自定义 SPI 模式

复杂 join、远程富化或非标准快照语义可以手写并注册 `ProjectionDescriptor`、`SnapshotLoader<T>`、`QueryWriter<T>` Bean。多个投影并存时，Loader 和 Writer 实现 `ProjectionBound` 并返回所属 `projectionCode`。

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

自定义 Writer 仍应在查询库事务中按 `(writerEpoch, revision)` 执行 CAS 判定，避免旧任务覆盖新结果。自定义 Loader 不会获得标准投影自动提供的增量快照路径，需要时自行处理 `CdcEventHolder` 和 `SnapshotEventStore`，否则按全量回溯实现即可。

## 7. 表结构要求

源表应具备租户列、聚合键列和用于版本复核的版本列。读表的根目标与每张子目标表应具备与 `uniqueKeyColumns(...)` 对应的唯一约束。

| 列 | 要求 |
| --- | --- |
| `tenant_id` 与业务唯一键 | 建议组成 PRIMARY KEY 或 UNIQUE 索引。 |
| 业务列 | 与目标节点源绑定和列规则相匹配。 |
| `applied_owner_version` | 保存源版本。 |
| `applied_revision` | 保存任务 revision。 |
| `applied_writer_epoch` | 保存 Writer epoch。 |

写入按 `(writer_epoch, revision)` 字典序比较。相同水位为幂等，较旧水位被拒绝。

## 8. SPI 扩展点

所有扩展点都是普通 Spring Bean。返回具体 `projectionCode()` 的 Bean 只服务该投影，返回 `null` 的 Bean 作为全局默认实现。

| SPI | 用途 |
| --- | --- |
| `MergeResolver` | 处理 `SUPPORT` 与 BASE 写入同一目标列时的冲突。 |
| `IncrementalRouter` | 按 `BASE`、`SUPPORT`、目标层级及事件类型决定增量动作。 |
| `DirtyScopeResolver` | 将源表变更归类为脏范围。 |
| `DataSourceResolver` | 解析源侧数据源。 |
| `QueryDataSourceResolver` | 解析查询侧数据源。 |
| `ProjectionTaskStore` | 替换 Redis 任务存储。 |
| `SnapshotEventStore` | 替换跨实例快照存储。 |
| `RebuildInflightProvider` | 重建期间排除不应领取的任务。 |
| `ReconcileCandidateProvider` | 游标式提供待对账聚合候选，驱动对账扫描。 |
| `ReconcileChecker` | 比对 Owner 与 Query，返回差异描述。 |

## 9. 对账自愈与死信运营

事件丢失、多事件退化、SUPPORT 补列在根/子行未建时被静默丢弃等场景不会自动重投，需要一条兜底自愈路径：**对账扫描 → 差异登记 → 走正常 Worker 重算**。框架只提供扫描与登记骨架，候选来源与差异判定由消费方实现。

### 9.1 两条 SPI

| SPI | 职责 |
| --- | --- |
| `ReconcileCandidateProvider` | 游标式产出待对账聚合：`fetch(projectionCode, cursor, limit)`。候选来源自定，例如主键区间分页、近期活跃聚合、按比例抽样。`cursor=null` 表示从头开始，返回 `nextCursor=null` 表示本轮遍历结束。 |
| `ReconcileChecker` | 比对 Owner 与 Query，返回差异描述；无差异返回 `null` 或空串。 |

`ReconcileScanner` 按投影周期（默认 30s，首次延迟 60s）拉取候选，`checkDiff` 非空即按 `SCOPE_ALL` + `sourceType=RECONCILE` 合并登记任务并唤醒 Worker。**扫描器绝不直接改读表**，差异修复一律走正常 Worker 的 CAS 写入路径。

```java
@Bean
public ReconcileCandidateProvider fulfillmentReconcileProvider() {
    return (projectionCode, cursor, limit) -> {
        List<AggregateRef> refs = loadCandidates(cursor, limit); // (tenantId, aggregateId)
        return new ReconcileBatch(refs, nextCursor(refs));
    };
}

@Bean
public ReconcileChecker fulfillmentReconcileChecker() {
    return (tenantId, aggregateId) -> hasDiff(tenantId, aggregateId) ? "query 缺少根行" : null;
}
```

多投影并存时，SPI 实现类应同时实现 `ProjectionBound` 声明所属投影编码；只有一个未绑定实现时作为全部投影的默认实现，多于一个未绑定实现视为配置错误并启动失败。

### 9.2 进度、限流与容错

- 游标只保存在进程内，重启后从头遍历。这是刻意取舍：对账是兜底路径，重复对账只增加读取成本，不值得引入持久化游标的复杂度。
- 单轮登记达到 `reconcile.max-registrations-per-round`（默认 500）时提前结束且**不推进游标**，剩余候选下一轮继续，不会因限流跳过候选。
- 单个候选的检查或登记异常只跳过该候选并告警；候选拉取异常则本轮跳过、游标保持不动。
- 对账差异登记计数为 `cdc.projection.reconciled.total`（tag `projectionCode`）。

### 9.3 失败 / 死信重放

`FAILED`（重试耗尽）与 `DEAD`（技术失败超过 `worker.dead-letter-threshold`）是终态，没有自动出口。`ProjectionTaskReplayer` 提供运营闭环：把终态任务按 `sourceType=REPAIR`、`SCOPE_ALL` 重新合并登记。register 脚本在任务非在途时会把状态置回 `PENDING`、清空 `attemptCount`/`techAttempts` 并从 failed/dead 索引移除，`taskRevision` 继续单调递增，因此不会因 revision 回退导致后续写入被 `staleRejected`。

**只允许重放 `FAILED`/`DEAD`**：禁止对 `PENDING`/`CLAIMED` 等活跃状态重放，否则会把在途任务打回待处理，造成重复执行与惊群。

重放端点默认关闭，开启 `...admin.enabled=true` 后可用：

```
GET  /actuator/cdc-projection/tasks?projectionCode=xxx&status=DEAD&limit=100
POST /actuator/cdc-projection/tasks/replay?projectionCode=xxx&status=DEAD&limit=100
```

端点不接受调用方直接传入聚合标识，可重放集合始终由任务的 FAILED/DEAD 索引决定；列表返回聚合定位信息但不返回错误原文，只给标准错误码。

## 10. 配置参考

下表仅包含运行框架的配置，不包含投影结构配置。

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `lsym.cdc.projection.enabled` | true | 总开关。 |
| `...redis.namespace` | `cdc:projection` | Redis Key 命名空间。 |
| `...redis.done-ttl-seconds` | 86400 | 完成任务保留时长。 |
| `...redis.claim-batch-size` | 10 | 单次领取批量。 |
| `...redis.claimed-gc-enabled` | true | 领取前回收过期租约。 |
| `...worker.lease-seconds` | 60 | 任务租约时长。 |
| `...worker.poll-interval-millis` | 200 | 无任务时轮询间隔。 |
| `...worker.retry-max-attempts` | 3 | 最大重试次数。 |
| `...worker.retry-backoff-seconds` | 5 | 普通失败退避。 |
| `...worker.dependency-backoff-seconds` | 30 | 依赖未就绪退避。 |
| `...worker.scan-interval-millis` | 1000 | 保底扫描间隔。 |
| `...worker.scan-limit` | 100 | 单次扫描上限。 |
| `...worker.dead-letter-threshold` | 10 | 技术失败死信阈值。 |
| `...worker.threads` | CPU 核数 | Worker 线程数。 |
| `...worker.claim-owner` | 自动生成 | 领取者标识。 |
| `...worker.writer-epoch` | 0 | Writer epoch。 |
| `...consumer.mq-enabled` | true | MQ 消费入口开关。 |
| `...consumer.topic` | `cdc-row-change` | 行变更消息 topic（订阅与投递共用）。 |
| `...consumer.consumer-group` | `cdc-projection-group` | 消费组，多实例共享实现负载均摊。 |
| `...consumer.tags` | `*` | 订阅 tag，含 `*` 时订阅全部。 |
| `...consumer.endpoints` | 空 | RocketMQ 5.x gRPC 接入点；留空则不启动内置消费者，由消费方自行接入 MQ。 |
| `...consumer.access-key` | 空 | RocketMQ 访问密钥，未开启 ACL 时留空。 |
| `...consumer.secret-key` | 空 | RocketMQ 访问密钥 Secret，未开启 ACL 时留空。 |
| `...consumer.consumption-thread-count` | 20 | 消费者并发线程数。 |
| `...consumer.max-cache-message-count` | 1024 | 消费者单次最大缓存消息数。 |
| `...observer.metrics-enabled` | true | 指标开关。 |
| `...observer.health-enabled` | true | 健康检查开关。 |
| `...notify.enabled` | false | 跨实例通知与快照共享开关。 |
| `...notify.snapshot-ttl-seconds` | 300 | 快照 TTL。 |
| `...notify.listener-retry-backoff-millis` | 1000 | 通知监听重试间隔。 |
| `...reconcile.enabled` | true | 对账扫描装配开关（还需容器存在候选提供者与检查器才真正启动）。 |
| `...reconcile.initial-delay-millis` | 60000 | 首次对账扫描延迟。 |
| `...reconcile.scan-interval-millis` | 30000 | 对账扫描周期。 |
| `...reconcile.batch-size` | 200 | 单批拉取候选数。 |
| `...reconcile.max-registrations-per-round` | 500 | 单轮最多登记的全量重算任务数。 |
| `...admin.enabled` | false | 运维管理端点（失败/死信列表与重放）开关，写操作，默认关闭。 |
| `...admin.max-limit` | 100 | 单次列表 / 重放最大条数（实现侧上限 500）。 |

## 11. 验证清单

1. 启动日志包含 `ProjectionDefinition 投影已合成` 与对应 `projectionCode`。
2. 写入一条源表变更，确认任务完成日志显示增量快照命中或全量回溯回退。
3. 核对根目标与全部子目标数据，水位三元组非空且单调。
4. 多实例部署时开启 `notify.enabled=true`，确认非登记实例可恢复跨实例快照，快照缺失时可回退全量。
5. 检查 `/actuator/health` 中的投影健康信息，并按需访问 schema 查询或刷新端点。
6. 启用对账时，确认启动日志出现 `CDC 投影对账装配完成` 且「启用投影数」符合预期；人为制造一处读表差异，观察 `cdc.projection.reconciled.total` 增长并被 Worker 重算修正。
7. 开启运维端点时，先 `GET /actuator/cdc-projection/tasks?status=DEAD` 核对死信清单，再 `POST /actuator/cdc-projection/tasks/replay` 重放，确认任务回到 `PENDING` 并完成。

## 12. 常见问题

| 现象 | 处理方式 |
| --- | --- |
| 启动报缺少任务存储 | 提供 `StringRedisTemplate`，或注册自定义 `ProjectionTaskStore`。 |
| 多数据源下读表写到源库 | 注册 `QueryDataSourceResolver`，让其为该投影返回查询库数据源。 |
| 第二个根 `target(...)` 报错 | 将其拆为另一个 `ProjectionDefinition` Bean，并使用新的 `projectionCode`。 |
| 增量总是回退全量 | 检查通知开关、快照 TTL、事件上下文和跨实例 Redis 可达性。回退是正确性保护，不是任务失败。 |
| 写入结果为 STALE | 表示更高水位已先完成写入。持续发生时检查 `writer-epoch` 发布策略。 |
| 配了对账 SPI 但启动日志显示「对账未启用」 | `ReconcileCandidateProvider` 与 `ReconcileChecker` 必须同时存在；检查是否被 `...reconcile.enabled=false` 关闭。 |
| 对账链路报「无法唯一路由」启动失败 | 多投影并存时有多个未绑定同类型 SPI。让实现类实现 `ProjectionBound` 并返回所属 `projectionCode`。 |
| 死信任务重放后立刻再次 DEAD | 说明根因未消除（源库不可达、映射列缺失等）。先看 `lastErrorCode`，修复后再重放。 |
