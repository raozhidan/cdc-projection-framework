# CDC Projection API 参考

> 本文是对外 API 速查。接入步骤与配置项详解见 [接入指南](./integration-guide.md)，
> 设计原理见 [架构设计](./architecture.md)。包名前缀均为 `pi.bullet.cdc.projection`。

## 1. API 分层

| 层 | 包 | 对外稳定性 | 说明 |
| --- | --- | --- | --- |
| 投影 DSL | `mapping.dsl` | **稳定** | 声明式配置入口，编译为 IR |
| SPI 契约 | `spi` | **稳定** | 扩展点接口，替换实现即插即用 |
| 内核模型 | `model` | **稳定** | 任务、快照、写入结果等跨层数据结构 |
| 运行引擎 | `runtime` | 稳定（偏内部） | 路由 / 登记 / Worker / 对账调度 |
| IR / 内部计划 | `mapping.ir`、`jdbc` | 内部 | 编译产物与 JDBC 默认实现，不承诺兼容 |

接入方常规只需接触 **DSL + SPI + model** 三层。

## 2. 投影 DSL

### 2.1 入口：`ProjectionDefinition`

```java
ProjectionDefinition definition = ProjectionDefinition.builder(String projectionCode)
        // 图级策略
        .driver("CDC")                                       // 可选，默认 CDC
        .watermark()                                         // 启用水位强校验（默认列名）
        .watermark("owner_version", "projection_revision", "writer_epoch") // 自定义列名
        .schema(DiffMode.VALIDATE, true, false)              // schema 校验策略
        .runtime(true, true)                                 // 增量 / 重建开关
        .excludeTargetColumns("projected_at")                // 不参与写入的读表列
        .target(schema, table, root -> { ... })              // 唯一根目标
        .build();                                            // 校验并编译

ProjectionGraph graph = definition.toGraph();
```

| 方法 | 默认 | 说明 |
| --- | --- | --- |
| `builder(projectionCode)` | 无 | 投影编码全局唯一，同时是 Redis 任务维度 |
| `driver(String)` | `CDC` | 变更驱动标识 |
| `watermark()` / `watermark(ov, rev, epoch)` | 关闭 | 启用水位 CAS；可部分配置（传 `null` 的维度不校验、不写入） |
| `schema(DiffMode, fingerprint, refreshEndpoint)` | `VALIDATE, true, false` | 启动期列差异校验 |
| `runtime(enableIncremental, enableRebuild)` | `true, true` | 增量与重建能力开关 |
| `excludeTargetColumns(String...)` | 空 | 仅根目标有效 |
| `target(schema, table, customizer)` | 无 | 只能声明一次，第二次抛 `IllegalStateException` |
| `build()` | 无 | 校验失败聚合抛出全部错误 |

`DiffMode.OFF` 不读取数据库元数据（仅测试用）；`VALIDATE` 执行 R1-R14 schema 规则，
FATAL 时启动失败。

### 2.2 目标节点：`TargetBuilder`

```java
.target(schema, table, t -> t
        .uniqueKeyColumns("order_no")        // 必填：CAS 与 diff 定位行
        .primaryKey("id")                    // 可选，缺省取 uniqueKeyColumns 首列
        .foreignKeyColumn("order_no")        // 子目标必填：关联父读表的列
        .tenantColumn("tenant_id")           // 默认 tenant_id
        .versionColumn("version")            // 源版本列
        .mergePolicy(MergePolicy.PRIMARY_WINS)
        .incrementalPolicy(IncrementalPolicy.UPSERT_ROW)
        .base(...)                           // 恰好一个
        .support(...)                        // 0..N
        .column(...)                         // 列规则，未声明的同名列直通
        .childTarget(...))                   // 0..N，递归同构
```

约束（装配期强制）：

- 每个节点（含 childTarget）**恰好一个 `base`**；SUPPORT 数量不限
- `uniqueKeyColumns` 不能为空——缺失会使 DELETE/UPDATE 退化为按外键全删/全改
- 子目标必须声明 `foreignKeyColumn`
- 同一图内目标读表不可重复

### 2.3 源绑定：`SourceBindingBuilder`

```java
source.key("order_no")            // 必填：本源表侧关联列
      .parentKey("fulfillment_no") // 可选：父表侧关联列（不同名时必须声明）
      .tenantColumn("tenant_id")   // 可选：不声明则继承目标节点租户列
      .noTenantColumn()            // 显式无租户（业务键须全局唯一）
      .priority(10)                // 多 SUPPORT 写同列时的合并优先级，小者先合并
      .excludeColumns("id")        // 合并时排除的源列
```

角色语义：

| 角色 | 行关系 | 删除语义 |
| --- | --- | --- |
| `BASE` | 与读表行 1:1 | 删除即删读表行（根删除级联清子行） |
| `SUPPORT` | 与读表行 1:1 | 删除不删行，退化全量重算 |

### 2.4 列规则：`ColumnBuilder`

```java
.column("status_text", c -> c
        .from("status")                       // 源列，缺省同名
        .binding("oms_order_ext")             // 取值来源绑定表，缺省主源
        .enumTransform(Map.of("1", "WAIT"), "UNKNOWN")
        .coalesce("nickname", "name")         // 与 enumTransform 同链时顺序生效
        .spel("#currentRow['amount'].toString()")
        .aggregate("COUNT(*)", "oms_order_line", "order_no")
        .transform("custom", Map.of("rule", "x"))  // 自定义 TransformRegistry
        .nullPolicy(NullPolicy.KEEP)
        .writePolicy(WritePolicy.WRITE)       // 或 .readOnly()
        .precedence(100))
```

内置转换：

| 类型 | 构建方法 | 参数 |
| --- | --- | --- |
| `enum` | `enumTransform(mapping[, default])` | `mapping`、可选 `default` |
| `coalesce` | `coalesce(sources...)` | `sources` 列名数组 |
| `spel` | `spel(expression)` | SpEL 表达式，`#currentRow` 为当前行 |
| `aggregate` | `aggregate(function, table, fkColumn[, tenantColumn])` | SQL 聚合函数白名单校验 |
| 自定义 | `transform(type, params)` | 需预先注册到 `TransformRegistry` |

未声明 `column(...)` 的目标列按同名直通；显式列规则覆盖直通值。

## 3. SPI 扩展点

全部是普通 Spring Bean。实现 `ProjectionBound.getProjectionCode()` 可绑定到具体投影；
返回 `null` 表示全局默认。多于一个未绑定的同类 Bean 视为配置错误。

### 3.1 自定义投影三件套（`CUSTOM` 场景）

| 接口 | 职责 |
| --- | --- |
| `ProjectionDescriptor` | 投影编码、源表清单、聚合键列、读表唯一键 |
| `SnapshotLoader<T>` | 按 `(tenantId, aggregateId)` 产出快照 `SnapshotResult<T>` |
| `QueryWriter<T>` | 在查询库事务中写读表，返回 `ProjectionWriteResult` |

```java
@Bean
public ProjectionDescriptor orderSummaryDescriptor() { return new OrderSummaryDescriptor(); }

@Bean
public SnapshotLoader<OrderSummary> orderSummaryLoader() { return new OrderSummaryLoader(); }

@Bean
public QueryWriter<OrderSummary> orderSummaryWriter() { return new OrderSummaryWriter(); }
```

自定义 Writer 仍应执行 CAS：候选水位 `(writerEpoch, revision, ownerVersion)` 不大于已应用值时
返回 `staleRejected()` / `idempotent()`，不得覆盖新数据。

### 3.2 基础设施扩展点

| 接口 | 职责 | 默认实现 |
| --- | --- | --- |
| `ProjectionTaskStore` | 任务登记 / 领取 / 租约 / 完成 / 重试 | `RedisProjectionTaskStore` |
| `SnapshotEventStore` | 跨实例 CDC 快照缓存 | `RedisSnapshotEventStore` |
| `ProjectionNotifier` | 跨实例唤醒信号 | `RedisProjectionNotifier` |
| `DataSourceResolver` / `QueryDataSourceResolver` | 源侧 / 查询侧数据源 | 单数据源 |
| `TenantResolver` | 从事件解析租户 | `RowColumnTenantResolver` |
| `AggregateIdResolver` | 从事件解析聚合键 | 默认按 `aggregateKeyColumn` |
| `IncrementalRouter` | 事件 → 增量动作路由 | `DefaultIncrementalRouter` |
| `MergeResolver` | 多源同名列冲突裁决 | 按 `MergePolicy` |
| `DirtyScopeResolver` | 变更归类为脏范围 | — |
| `ProjectionShardStrategy` | 任务分片 | `NoShardProjectionShardStrategy` |
| `RebuildInflightProvider` / `RebuildStrategy` | 重建期任务排除 / 重建策略 | — |
| `ReconcileCandidateProvider` / `ReconcileChecker` | 对账候选游标 / 差异检查 | 需同时提供才启动 |
| `SupportForeignKeyResolver` | SUPPORT 表变更反查父聚合（1:N 扇出） | `JdbcSupportForeignKeyResolver` |
| `ProjectionTrigger` | 外部触发投影执行 | `ScheduledProjectionTrigger` |

## 4. 核心模型

### 4.1 写入结果 `ProjectionWriteResult`

| 工厂方法 / 枚举 | 含义 | Worker 行为 |
| --- | --- | --- |
| `applied()` → `APPLIED` | 写入成功 | 完成任务 |
| `idempotent()` → `IDEMPOTENT` | 水位相等 / 无事可做 | 完成任务 |
| `staleRejected()` → `STALE_REJECTED` | 旧水位被拒 | 完成旧执行，不覆盖 |
| `technicalFailure(code)` → `TECHNICAL_FAILURE` | 技术失败 | 退避重试 / 转死信 |

判断应用成功请用 `isApplied()`（`APPLIED` 或 `IDEMPOTENT` 均为 true）。

### 4.2 快照结果 `SnapshotResult<T>` / `SnapshotOutcome`

| 枚举 | 含义 | Worker 行为 |
| --- | --- | --- |
| `READY` | 快照就绪 | 写读表 |
| `DEPENDENCY_UNRESOLVED` | 依赖未就绪 | 依赖退避重试 |
| `NOT_FOUND` | 聚合不存在 | 依赖退避重试 |

### 4.3 任务状态 `TaskStatus`

`PENDING` → `CLAIMED` → `DONE`；失败路径 `FAILED` →（重试）→ `PENDING` 或（超过阈值）`DEAD`。
只允许重放 `FAILED` / `DEAD`。

### 4.4 写入语义（JDBC 默认实现）

- **CAS 水位**：`SELECT FOR UPDATE` + Java 侧三元组比较，不用 affected-rows（规避 MySQL `CLIENT_FOUND_ROWS` 陷阱）
- **子表三路合并**：按 `uniqueKeyColumns` diff 出新增 / 更新 / 删除最小变更集；快照指纹一致时跳过
- **行级 delta**：`__delta__` 单行 upsert、`__delete__` 按唯一键删单行，不触发兄弟行删除
- **根删除**：`__root_delete__` 显式标记，删头行并按外键级联清子/孙行；重放幂等
- **SUPPORT 补列**：只 UPDATE 已存在行，不 INSERT 建行；未携带唯一键时按租户+外键定位
- **显式 0 行**：全量快照中子目标 key 存在但行数为 0 → 按外键清理残留子行
- **写序**：子表先于头表，保证汇总字段按最新行数据重算

## 5. HTTP 端点

### 5.1 状态与 schema

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/actuator/cdc-projection/status` | 投影运行状态 |
| GET | `/cdc/projection/schema` | 读表 schema 快照 |
| POST | `/cdc/projection/refresh-schema` | 刷新 schema 指纹 |

### 5.2 任务管理（需 `cdc-projection.admin.enabled=true`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/actuator/cdc-projection/tasks?projectionCode=&status=&limit=` | 列出 FAILED/DEAD 任务 |
| POST | `/actuator/cdc-projection/tasks/replay?projectionCode=&status=&limit=` | 重放 FAILED/DEAD |

`limit` 实现侧上限 500。端点不接受直接传入聚合标识，列表只返回定位信息与标准错误码。

## 6. 指标

通过 `CdcProjectionMetrics.CounterRecorder` 函数式钩子上报，可适配任意指标后端：

```java
CdcProjectionMetrics.CounterRecorder recorder = (name, tags, amount) ->
        meterRegistry.counter(name, tags).increment(amount);
```

| 指标 | Tag | 含义 |
| --- | --- | --- |
| `cdc.projection.registered.total` | `projectionCode` | 登记任务数 |
| `cdc.projection.dropped.total` | `reason` | 丢弃的坏消息数 |
| `cdc.projection.claimed.total` | `projectionCode` | 领取任务数 |
| `cdc.projection.completed.total` | `projectionCode` | 完成任务数 |
| `cdc.projection.failed.total` | `projectionCode` | 失败任务数 |
| `cdc.projection.reconciled.total` | `projectionCode` | 对账差异登记数 |

## 7. 消息契约

`CdcMessageListener` 是 MQ 无关入口。内置 RocketMQ 适配；其他 MQ 只需把消息转成 `CdcMessage`：

```java
ConsumeResult result = cdcMessageListener.consumeMessage(cdcMessage);
// SUCCESS → ack；FAILURE → MQ 重投
```

Canal FlatMessage JSON 为内置解析格式（需 `canal.mq.flatMessage=true`）：

- `database` / `table`：`schema.table` 路由
- `type`：`INSERT` / `UPDATE` / `DELETE`（`isDdl=true` 跳过）
- `data`：行镜像数组；DELETE 为被删行，INSERT/UPDATE 为新行
- `old`：仅 UPDATE，按下标对齐的变更前列
- `ts`：投递时间戳（毫秒）

坏消息（空体 / 非法 JSON / 未知类型）直接 ack 丢弃；登记失败返回 `FAILURE` 交 MQ 重投。

## 8. 配置入口

全部运行参数绑定在 `cdc-projection.*`（`CdcProjectionProperties`），
含 Worker 租约 / 重试、Redis 命名空间、RocketMQ 消费者、通知、对账、管理端点等。
完整默认值见 [接入指南 §9 配置参考](./integration-guide.md)。

投影结构 **不在配置文件声明**，一律由 `ProjectionDefinition` Bean 提供。

## 9. 典型扩展示例

### 读写分离数据源

```java
@Bean
public QueryDataSourceResolver queryDataSourceResolver(
        @Qualifier("queryDataSource") DataSource queryDataSource) {
    return projectionCode -> queryDataSource;
}
```

### 对账自愈

```java
@Bean
public ReconcileCandidateProvider candidateProvider() {
    return (projectionCode, cursor, limit) ->
            new ReconcileBatch(loadRefs(cursor, limit), nextCursor());
}

@Bean
public ReconcileChecker checker() {
    return (tenantId, aggregateId) -> hasDiff(tenantId, aggregateId) ? "缺少根行" : null;
}
```

候选提供者与检查器必须同时存在，扫描器才会启动；差异自动登记重建任务由 Worker 修正。

### 跨实例通知

```yaml
cdc-projection:
  notify:
    enabled: true
    snapshot-ttl-seconds: 300
```

开启后登记实例写入 Redis 快照并广播唤醒；非登记实例可恢复快照增量写入，缺失时回退全量。
