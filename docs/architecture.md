# CDC Projection 架构设计

> 本文描述 CDC Projection 当前已落地实现的架构、核心模型、运行时语义与正确性边界，
> 面向框架使用者、二次开发者与设计评审人。接入操作请参阅 [integration-guide.md](./integration-guide.md)。

## 1. 背景与目标

在 CQRS 架构中，查询侧读模型需要随源库（写侧）数据变化持续更新。CDC Projection
通过订阅 Canal 解析出的 binlog 行变更事件，把源库增量变更实时投影到查询库读表，
让业务服务只写源库、不感知投影链路。

框架要解决的核心问题：

1. **幂等与乱序安全**：消息至少一次投递、可能重复或乱序，投影结果必须始终正确。
2. **削峰合并**：同一聚合短时间内的多次变更应被合并，洪峰时积压的是「脏聚合」而非「消息」。
3. **声明式投影**：目标读表、列映射、源表角色通过 Java DSL 声明，启动期编译校验，不依赖运行时按命名猜测。
4. **失败可恢复**：通知、快照等加速件全部允许丢失，最坏结果是多做一次回源，而不是数据错误。

## 2. 设计原则

| 原则 | 说明 |
| --- | --- |
| 目标表优先 | 先声明要写入的读表、唯一键、水位列与列规则，再声明哪些源表参与构建。 |
| 源角色显式化 | 源表以 `BASE` / `SUPPORT` 表达职责；1:N 明细关系由 `childTarget` 树结构表达，不做基数枚举。 |
| 语义进入图模型 | 关联键、优先级、合并策略、增量策略、转换链、子目标拓扑都由 `ProjectionGraph` 显式承载，运行时不从表名推断。 |
| 正确性不依赖时序 | 所有环节均可乱序、重复、重放；重复与错序只增加空计算，不产生错误结果。 |
| 加速件可丢失 | 通知、进程内/Redis 快照上下文都不是真相源，丢失时由周期扫描与源库回溯补偿。 |
| 单一修复路径 | 对账、人工修复、死信重放产生的任务都走同一条 Worker + CAS 写入路径，禁止旁路写读表。 |

## 3. 总体架构

整条流水线按三层解耦，各层独立扩缩、独立失败、独立恢复：

```mermaid
flowchart LR
    subgraph DISCOVER["发现层"]
        A["源库 binlog<br/>ROW + binlog_row_image=FULL"] --> B["Canal Server<br/>订阅白名单 / 事务边界 / 攒批"]
        B --> C["MQ: CdcRowChangeEvent"]
    end
    subgraph BUFFER["缓冲层"]
        C --> D["CdcProjectionMqListener"]
        D --> E["CdcRouteEngine<br/>schema.table 路由 fan-out"]
        E --> F["ProjectionRegistrar<br/>合并登记"]
        F --> G[("Redis 任务存储<br/>Hash + ZSet + Lua")]
    end
    subgraph EXECUTE["执行层"]
        G --> H["ProjectionWorker<br/>租约领取"]
        H --> I["IncrementalAggregateJdbcLoader<br/>三级快照查找"]
        I --> J["AggregateJdbcQueryWriter<br/>CAS 写读表"]
        J --> K[("查询库读模型")]
    end
```

| 层 | 职责 | 关键组件 |
| --- | --- | --- |
| 发现层 | 回答「哪个聚合脏了」，以至少一次的行变更流投递 | 源库、Canal、MQ |
| 缓冲层 | 消费、路由、聚合定位、脏范围判定、合并登记 | `CdcRouteEngine`、`ProjectionRegistrar`、`RedisProjectionTaskStore` |
| 执行层 | 领取、快照回读、CAS 写入、水位推进 | `ProjectionWorker`、Loader、`AggregateJdbcQueryWriter` |

### 3.1 模块划分

| 模块 | 职责 |
| --- | --- |
| `cdc-projection-core` | SPI 定义、CAS 协议、图模型与 DSL、路由/登记/执行引擎、对账框架、可观测骨架。包名 `pi.bullet.cdc.projection`。 |
| `cdc-projection-starter` | Spring Boot 自动配置、Redis 实现（任务存储/快照/通知）、JDBC 读写器、RocketMQ 5.x 适配。 |
| `cdc-projection-verify` | 端到端验证应用与标准投影示例，不作为生产依赖。 |

### 3.2 编译期：从 DSL 到执行计划

标准投影在启动期完成编译，运行时只消费编译产物：

```text
ProjectionDefinition (Java DSL)
    -> IrValidator            图结构静态校验
    -> ProjectionGraph        不可变中间表示
    -> DdlIntrospectionService / JdbcTableSchemaReader   源表与读表 schema 内省
    -> JdbcProjectionPlanCompiler
    -> JdbcProjectionPlan      JDBC 运行时计划（含每个 TargetNode 的 JdbcNodePlan）
```

`ProjectionDefinitionAutoConfiguration` 扫描所有 `ProjectionDefinition` Bean，为每个定义
注册 `MappingProjectionDescriptor`、增量优先 Loader 和查询库 Writer。

`DataSourceResolver` 提供源侧数据源，`QueryDataSourceResolver` 提供查询侧数据源；默认两者相同，
读写分离场景通过自定义查询侧解析器拆开。`DdlIntrospectionService` 按同一规则分别读取源 schema 与目标 schema。

## 4. 核心模型

### 4.1 ProjectionGraph

一份不可变投影图，包含投影编码、驱动、水位策略、schema 策略、运行策略与唯一根目标。
一个图只包含一个根 `TargetNode`；多个独立读模型通过多个 `ProjectionDefinition` Bean 表达。

### 4.2 TargetNode

表示一张读表，包含：

- `schema` / `table`、唯一键列、外键列、租户列、版本列；
- 源绑定 `SourceBinding` 集合、列规则 `ColumnRule` 集合；
- 子目标 `children`（同一读模型内部的目标树，不是独立任务）；
- 合并策略 `MergePolicy` 与增量策略 `IncrementalPolicy`。

### 4.3 SourceBinding 与源角色

| 角色 | 语义 | 删除时行为 |
| --- | --- | --- |
| `BASE` | 当前读表行的主数据来源，与读表行固定 1:1；根目标与每个 childTarget 必须恰好一个 | 删除对应读表行 |
| `SUPPORT` | 当前读表行的补充字段来源，与读表行固定 1:1，可声明多个 | 退化全量重算，缺失列自然置空 |

父目标与 childTarget 之间固定 1:N，由 `childTarget(...)` 树结构表达；子目标同样必须有一个 BASE，
并可拥有多个 SUPPORT 与递归 childTarget。

### 4.4 ColumnRule

描述目标列如何由源列与转换链生成，携带空值策略 `NullPolicy`、写入策略 `WritePolicy`、
来源绑定与优先级。支持的派生方式包括：直接映射、`coalesce`、枚举转换、SpEL、聚合表达式与命名自定义转换。

### 4.5 投影模式 ProjectionMode

| 模式 | 快照回读与写入 | 适用场景 |
| --- | --- | --- |
| `GENERIC` | 框架按配置 + DDL 内省合成（单源表 → 单读表） | 简单 1:1 字段映射 |
| `AGGREGATE_GENERIC` | 配置驱动多表联合，头表 + 行表 + 派生字段 | 宽表/聚合读模型（默认主路径） |
| `MIRROR` | binlog afterImage 直接写读表，不回源 | 无 join、无汇总的 1:1 镜像；一致性弱于重建，由对账兜底 |
| `CUSTOM` | 消费方手写 `SnapshotLoader` / `QueryWriter` | 复杂 join、远程富化、非标准语义 |

> **v0.1 实现范围**：当前开源版本对外提供的是目标树 DSL（等价于上表默认主路径：
> 单源 / 头 + 子树 / SUPPORT 补列均可表达）与 `CUSTOM` 手写 SPI 两条路径。
> `MIRROR` 仅作为演进方向记录在案，尚未随 0.1 发布。

## 5. 端到端数据流

```text
源库事务提交
  → binlog 行变更 (MQ: CdcRowChangeEvent)
  → CdcProjectionBaseMqListener.consumeMessage
        ├─ CdcRouteEngine.route
        │     └─ ProjectionGraph.sourceIndex() 按"变更源表"命中 SourceHit(目标节点, 源绑定)
        └─ ProjectionRegistrar.registerOrUpdate
              ├─ DirtyScopeResolver.resolveDirtyScope → SCOPE_BASE / SCOPE_CHILD / SCOPE_SUPPORT
              ├─ RedisProjectionTaskStore.registerOrUpdate
              │     版本取大 · 脏范围按位或 · revision 自增 · 状态置 PENDING
              ├─ CdcEventHolder.put            ← 进程内零延迟增量上下文
              ├─ SnapshotEventStore.putContext ← notify.enabled=true 时写 Redis
              └─ ProjectionNotifier.notifyReady + triggerScan（即时唤醒，允许丢失）

ProjectionWorker.processOnce
      ├─ claim：PENDING / 到期 RETRY_WAIT → CLAIMED + leaseToken + claimUntil
      ├─ IncrementalAggregateJdbcLoader.load
      │     ├─ ① CdcEventHolder.get                 进程内命中
      │     ├─ ② SnapshotEventStore.getContext      跨实例 Redis 命中
      │     └─ ③ AggregateJdbcSnapshotLoader        全量回溯（REPEATABLE_READ + version 复核）
      ├─ AggregateJdbcQueryWriter.write             查询库单事务提交整树 + 推进水位三元组
      └─ complete / markRetry / markTechnicalRetry / markDead，清理两级事件上下文
```

### 5.1 登记合并语义

同一聚合的多次变更在领取前只保留一个任务事实：

| 维度 | 合并规则 | 目的 |
| --- | --- | --- |
| `requestedVersion` | 取大 | 只关心最新数据形态 |
| `dirtyScope` | 按位或（BASE / CHILD / SUPPORT） | 记录影响面，供监控与合并判断 |
| `taskRevision` | 自增 | 让旧 Worker 的完成写入失效 |
| `taskStatus` | 置 PENDING | 重新进入可领取状态 |

登记成功不依赖通知与快照：通知只提速，快照只提供增量上下文，两者丢失都不影响任务事实。

### 5.2 schema.table 路由

多个源库向同一 Topic 投递时，路由以 `schema.table` 为主键：事件携带非空 schema 时先精确匹配
`schema.table`，命中后不合并裸表路由，不同 schema 下的同名表不会串路由。

`base(schema, table, ...)` / `support(schema, table, ...)` 同时暴露限定名与裸表名：
前者用于精确路由，后者用于 schema 缺失事件的兼容查找。框架不使用 MQ Tag 做表过滤。

## 6. 任务状态机与 Redis 缓冲层

```mermaid
stateDiagram-v2
    [*] --> PENDING: registerOrUpdate
    PENDING --> CLAIMED: claim 成功
    RETRY_WAIT --> CLAIMED: nextRetryAt <= now
    CLAIMED --> DONE: complete
    CLAIMED --> RETRY_WAIT: 依赖未就绪 / 技术失败
    CLAIMED --> FAILED: 技术失败达重试上限
    CLAIMED --> DEAD: 技术失败超死信阈值
    CLAIMED --> PENDING: lease 到期后回收
    RETRY_WAIT --> PENDING: 新事件登记
    DONE --> PENDING: 新事件登记
```

Redis 承担全部在途语义（PENDING / CLAIMED / RETRY_WAIT），**缓冲层不落任何 MySQL 表**。
DONE / FAILED / DEAD 为短 TTL 记录，用于运维查询。

### 6.1 Redis Key 结构

命名空间默认 `cdc:projection`，由 `cdc-projection.redis.namespace` 控制；Key 按投影编码物理隔离。

| Key | 类型 | 用途 |
| --- | --- | --- |
| `{ns}:task:{projection}:{tenant}:{aggregateId}` | Hash | 单聚合单投影任务记录（状态、版本、租约） |
| `{ns}:queue:{projection}` | ZSet | 待领取队列，score=下次可领取时间戳，member=`{tenant}:{aggregateId}` |
| `{ns}:claimed:{projection}` | Hash | 已领取索引与租约信息 |
| `{ns}:failed:{projection}` | ZSet | 失败任务索引 |
| `{ns}:dead:{projection}` | Set | 死信任务集合 |
| `{ns}:rebuild:inflight:{projection}` | Set | 代次重建中聚合（claim 时排除） |
| `{ns}:idseq` / `{ns}:idmap` | String / Hash | 全局 taskId 序列与 taskId 反查 |

所有状态变更通过 `CdcProjectionLuaScripts` 自包含加载的 Lua 脚本原子完成，单次 Lua 调用即实现
「版本取大 + scope 按位或 + revision+1 + 入队」，不存在跨存储半成功状态。

### 6.2 租约与回收

- claim 成功写入 `leaseToken`（每次唯一）、`claimOwner`、`claimUntil` 与 `claimedRevision`；
  Worker 按 `leaseSeconds/2` 节奏续期。
- Worker 崩溃后不依赖心跳：保底扫描发现 `claimUntil ≤ now` 的任务，清租约、退回 PENDING 重新入队。
- `complete` 必须同时校验 `leaseToken` 与 `claimedRevision == 当前 revision`，防止旧 Worker 覆盖新登记。
  领取后又有新登记时，complete 返回 revision stale，任务自动重新入队追赶。

## 7. CAS 水位协议

正确性的持久基准在读表侧水位，由 `AggregateJdbcQueryWriter` 在查询库本地事务中推进。

### 7.1 水位三元组

读表为每个投影维护三列（默认列名可由 DSL `watermark(...)` 覆盖）：

| 列 | 语义 |
| --- | --- |
| `applied_owner_version` | 已应用的源表版本 |
| `applied_revision` | 已应用的任务 revision |
| `applied_writer_epoch` | 已应用的 Writer epoch |

写入按 `(writer_epoch, revision)` 字典序比较：

| 比较结果 | 分支 | 处理 |
| --- | --- | --- |
| 候选与已应用相等 | `IDEMPOTENT` | 按成功收口，不重复生效 |
| 候选更旧（epoch 更低，或 epoch 相同 revision 更低） | `STALE_REJECTED` | 拒绝写入；epoch 优先级高于 revision |
| 候选更新 | `APPLIED` | 写入并推进三元组；候选 owner version 不得低于已记录值 |

判定使用 `SELECT ... FOR UPDATE` 锁行 + Java 层字典序比较，不依赖 affected rows，
因此 MySQL `CLIENT_FOUND_ROWS` 一类陷阱在结构上不可复现。

### 7.2 并发协议五维度

| 维度 | 作用域 | 说明 |
| --- | --- | --- |
| Owner Version | 源表版本 | 同聚合源库唯一，用于候选版本复核 |
| Task Revision | **每投影独立单调序列** | 非全局序列；不同投影同聚合的 revision 互不比较 |
| Watermark | **每投影独立** | A 投影推进水位不影响 B 投影 |
| Lease Token | **每投影任务独立** | 同聚合多投影任务可被不同 Worker 同时领取，互不冲突 |
| Writer Epoch | **每投影独立** | 防旧版本程序写入新库；发版只影响对应投影 |

五维度全部投影内自洽，因此一表多投影（fan-out）天然成立；共享的只有只读的源库快照。

## 8. 增量路由与写入语义

### 8.1 增量动作表（DefaultIncrementalRouter）

| 角色 | 层级 | INSERT / UPDATE | DELETE |
| --- | --- | --- | --- |
| BASE | 根 target | `UPSERT_ROOT` | `DELETE_ROW` |
| BASE | childTarget | `UPSERT_CHILD_ROW` | `DELETE_ROW` |
| SUPPORT | 根 target | `MERGE_SUPPORT_ROOT` | `DEGRADE_FULL` |
| SUPPORT | childTarget | `MERGE_SUPPORT_CHILD` | `DEGRADE_FULL` |

SUPPORT 删除选择退化全量而非增量清列：全量结果天然不含已删除 support 的列，缺失列置空语义无歧义。
可通过自定义 `IncrementalRouter` Bean 整体替换该表。

### 8.2 快照三级查找

| 级别 | 来源 | 场景 | 未命中 |
| --- | --- | --- | --- |
| ① | `CdcEventHolder`（进程内 ThreadLocal） | 登记与领取在同一实例 | 进入 ② |
| ② | `SnapshotEventStore`（Redis Hash） | 跨实例领取（需 `notify.enabled=true`） | 进入 ③ |
| ③ | `AggregateJdbcSnapshotLoader` 全量回溯 | 快照过期、缺失或不完整 | 本身即兜底 |

③ 在源库只读 `REPEATABLE_READ` 事务中递归加载整棵 target/childTarget 树并做 version 复核；
读期间版本漂移则返回依赖未就绪，由 Worker 退避重试。**任何一级失败都正确，只是慢。**

### 8.3 查询库单事务提交

`AggregateJdbcQueryWriter.write` 按快照形态选择路径：

```text
snapshot 无头表数据                 → 仅子表 delta + 推进水位
snapshot 含 __delta__/__delete__ 标记 → 子表单行 upsert/delete + 头表全量列写入 + 汇总重算
其余（全量快照）                    → 子表三路合并（旧有新无 → DELETE）→ 头表写入 → 重算汇总
```

关键约束：

- **行级标记必须走单行路径**：三路合并按「旧有新无即删除」工作，会误删快照未携带的兄弟行，
  因此增量单行动作通过 `__delta__` / `__delete__` 标记显式区分。
- **整树一个事务**：头表、全部子目标与水位推进在同一个查询库事务提交，要么整树一致要么整体重试。

## 9. 跨实例通知与快照共享

单实例下，登记后通过进程内信号立即唤醒 Worker（毫秒级）。多实例部署存在两个问题：

1. 通知不跨实例：登记实例之外的其他实例只能等待周期扫描，平摊唤醒延迟约 0.5~1s；
2. MIRROR 的 afterImage 不跨实例：任务被其他实例 claim 走时拿不到镜像，只能回源且可能读到比 binlog 更新的版本，破坏镜像语义。

开启 `cdc-projection.notify.enabled=true` 后：

| 组件 | Redis 操作 | 语义 |
| --- | --- | --- |
| `RedisProjectionNotifier` | `LPUSH {ns}:notify:{projection}`，member=`{tenant}:{aggregateId}` | 发布就绪信号，失败仅 WARN |
| `RedisNotifyListener` | 每投影一个守护线程 `BLPOP`（5s） | 收到信号即触发本实例扫描 |
| `RedisSnapshotEventStore` | Hash `{ns}:snapshot:{projection}:{tenant}:{aggregateId}`，TTL | 存取 afterImage；DEL + HSET 整体替换，不做列级 merge |

语义边界：

- **通知是不可靠的提速信号**：单 List + BLPOP 单消费者语义，一条信号只唤醒一个实例，无广播惊群；
  丢失或异常时 1s 周期扫描兜底，正确性不受影响。
- **仅 MIRROR 写快照**：GENERIC / AGGREGATE_GENERIC 需要多表 join 与聚合，单表 afterImage 不足以构建快照，始终回源。
- **快照易失**：默认 TTL 300s 远大于正常处理耗时，任务完成后主动删除；要求源库 `binlog_row_image=FULL`。
- 无 `StringRedisTemplate` 时两个 SPI 降级为 NOOP、监听器不启动，打 WARN 不影响应用启动。

## 10. 对账自愈与运营闭环

事件丢失、SUPPORT 补列在根/子行未建时被丢弃、手工 SQL 绕过版本推进等场景不会自动重投，
需要兜底自愈路径：**对账扫描 → 差异登记 → 走正常 Worker 重算**。

### 10.1 Reconcile 框架

| SPI | 职责 |
| --- | --- |
| `ReconcileCandidateProvider` | 游标式产出待对账聚合 `fetch(projectionCode, cursor, limit)`；`nextCursor=null` 表示本轮结束 |
| `ReconcileChecker` | 比对源库与读表，返回差异描述；无差异返回 null |

`ReconcileScanner` 按投影周期（默认 30s，首次延迟 60s）拉取候选，差异非空即以
`SCOPE_ALL` + `sourceType=RECONCILE` 合并登记并唤醒 Worker。**扫描器绝不直接改读表**。

设计取舍：游标只保存在进程内，重启从头遍历——对账是兜底路径，重复扫描只增加读取成本；
单轮登记达到上限时提前结束且不推进游标，不会因限流跳过候选。

### 10.2 死信与重放

`FAILED`（重试耗尽）与 `DEAD`（技术失败超过 `worker.dead-letter-threshold`）是终态。
`ProjectionTaskReplayer` 把终态任务按 `sourceType=REPAIR`、`SCOPE_ALL` 重新登记：
状态置回 PENDING、清空计数、移出终态索引，`taskRevision` 继续单调递增（不会因 revision 回退被拒）。

- **只允许重放 FAILED / DEAD**，禁止对 PENDING / CLAIMED 等活跃状态重放。
- 重放为写操作，默认关闭，开启 `admin.enabled=true` 后通过 Actuator 端点操作；
  端点不接受调用方传入聚合标识，可重放集合始终由终态索引决定。

### 10.3 代次重建

当聚合对应的读表数据集很大（数万行），逐行 CAS 代价高、长事务风险大时，可实现
`RebuildStrategy`：在不可见 Generation 中整体构建，完成后短事务切换可见代次。
重建期间通过 `RebuildInflightProvider` 标记聚合，claim 时排除；新变更照常登记，切换后由 Worker 追赶。

## 11. 可观测性

| 能力 | 组件 | 说明 |
| --- | --- | --- |
| Metrics | `CdcProjectionMetrics` | 登记数、水位差（积压度）、CAS 结果、对账登记、死信等，Micrometer 按 `projectionCode` 打 tag |
| Health | `CdcProjectionHealthIndicator` | 挂载到 `/actuator/health` |
| Schema 端点 | `CdcProjectionSchemaRefreshController` | 查看 schema 快照与手工刷新；`DiffMode` 控制启动期校验严格度 |
| Admin 端点 | `CdcProjectionAdminEndpoint` | 终态任务列表与重放（默认关闭） |

关键端到端指标：源库提交到任务登记的延迟、源库提交到读表可见延迟、Task Revision 与已应用水位的差值。

## 12. 失败恢复矩阵

| 故障 | 恢复策略 |
| --- | --- |
| Canal Server 宕机 | HA 切换并从持久化位点继续；超出 binlog 保留窗口则告警并触发对账 |
| 通知信号丢失 | 周期扫描发现已登记任务，最坏延迟退回扫描间隔水平 |
| 跨实例/进程内快照不可用 | 退化全量回溯，正确性不受影响 |
| Worker 崩溃 | 租约到期后保底扫描回收，其他实例重新领取 |
| 领取期间任务被新事件合并 | complete 校验 revision 失败，任务重新入队追赶，不清除新脏范围 |
| Query 读表不可用 | 写入失败按退避重试，缓冲层状态完整保留，恢复后自动追赶；重试耗尽进 FAILED |
| Redis 故障丢失在途任务 | 对账全量扫描发现差异并重新登记；旧 Worker 持旧 revision complete 时 fail-closed |
| Writer 发版切换 | 推进 Writer Epoch，旧 Worker 写入被 STALE 拒绝 |
| 大集合构建中断 | 保留旧可见代次，废弃或续建不可见代次 |

## 13. 正确性边界

| 环节 | 允许失败 | 兜底机制 |
| --- | --- | --- |
| 即时唤醒通知 | 是 | 周期扫描 |
| 进程内 / Redis 快照 | 是 | 全量回溯 |
| 写入冲突 | 正常现象 | CAS 幂等收口或旧写拒绝 |
| SUPPORT 源删除 | —— | DEGRADE_FULL 全量重算，缺失列置空 |
| Redis 在途状态丢失 | 是 | 对账扫描重新登记 |

一句话总结：**任务事实只存在于 Redis 任务存储与读表水位中，其余一切（通知、快照、进程内上下文）
都是可丢失的加速件；任何组件失败的最坏结果是这次变更多做一次全量回溯，而不是数据错误。**

同时需要明确：标准路径不覆盖以下承诺——手工 SQL 不推进版本号时无法被版本检查即时发现，
只能依赖后续 CDC 任务与对账最终纠正，不能宣称强一致；MIRROR 模式在消息乱序时可能短暂写出
中间态，仅适用于无汇总的 1:1 投影。
