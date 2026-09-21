# OMS CDC 投影框架：通用组件落地设计方案

> **迁移说明（阅读前必看）**
>
> 本文是组件在 `lsym-infrastructure` 单体仓库内的**历史设计文档**，随组件抽取到 `cdc-projection` 独立仓库。文中部分表述描述的是抽取前的形态，与当前实现存在如下差异，阅读时以本节为准：
>
> 1. **模块坐标**：`cdc-projection-core/-starter` → `cdc-projection-core/-starter`（版本 `0.1.0-SNAPSHOT`）。
> 2. **Redis 依赖**：不再依赖内部 `lsym-infrastructure-redis` 的 `RedisService`。`RedisProjectionTaskStore`、快照存储与通知实现统一基于 Spring Data Redis 的 `StringRedisTemplate`（由消费方的 `spring-boot-starter-data-redis` 提供）。§6.8 中列出的 `FixedSlotLeaseService` / `ShardOwnershipService` / `RedisNodeMembership` 等内部能力**未随组件迁移**，组件的分片 SPI（`ProjectionShardStrategy`）保持独立可插拔。
> 3. **MQ 接入**：不再依赖内部 MQ 框架的 `@NormalConsumerMQ` 注解与消费者扫描器。组件定义与客户端无关的 `CdcMessage` / `CdcMessageListener` 契约，并内置 RocketMQ 5.x 适配层，由 `lsym.cdc.projection.consumer.*`（topic / consumer-group / tags / endpoints / access-key / secret-key）驱动订阅；接入其他 MQ 时将 `consumer.mq-enabled=false` 并自行把消息转换为 `CdcMessage` 交给监听器。
> 4. 文中引用的 `CQRS查询投影框架设计V3.md`、`CQRS投影框架设计方案V4.md`、`docs/00-总览/文档索引.md` 属于原单体仓库文档，不在本仓库内。

## 1. 文档定位

本文是 `CQRS查询投影框架设计V3.md`（框架级 SPI/协议/取舍论证）和 `CQRS投影框架设计方案V4.md`（业务方案概述）的**落地级细化文档**，目标是一份可以直接照着施工的通用组件设计方案。

V3 回答「组件有哪些 SPI、并发协议五维度怎么定、为什么这样设计」；V4 回答「叫货单场景怎么走、业务收益是什么」；本文回答第三个层面的问题——**从 Binlog 行变更到读表最终写入，每一个细小环节由哪个组件、以什么算法、按什么顺序、在什么异常下怎么处理**，以及**通用组件自身的规范处理**（SPI 契约、默认实现、配置项、错误码、日志指标、DDL 版本化）。

本文的阅读主线是一条端到端流水线，共十环节：

```text
①Binlog 行变更 → ②Canal 订阅投递 → ③CdcSource 传输 → ④消费端接收
→ ⑤幂等去重 → ⑥路由 fan-out → ⑦聚合定位 → ⑧脏范围判定
→ ⑨合并登记 → ⑩Worker 领取 → 快照回读 → CAS 写读表 → 任务完成
```

其中 ⑨⑩ 之间是任务表（缓冲层与执行层的分界），⑩ 内部拆成领取、回读、写入、完成四个子步骤。全链路贯穿一个真实场景：叫货单 `SR20260714000001` 支付成功后 `oms_order` 主状态变化，同时驱动正向宽表和供应商直送宽表两个投影。

本文只讲设计、职责、数据语义、字段设计、组件规范和施工口径，不包含 Java 类源码、部署命令和线程池参数。当前实现与目标设计的边界以 `docs/00-总览/文档索引.md` 为准。

## 2. 核心结论

通用组件设计的答案可以概括为三句话：

1. **流水线按三层解耦**：发现层（①②③）只负责「哪个聚合脏了」；缓冲层（④⑤⑥⑦⑧⑨）只负责「合并、持久化、排序」；执行层（⑩）只负责「领取、读快照、写 Query」。三层独立扩缩、独立失败、独立恢复。
2. **正确性不依赖时序**：所有环节都可以乱序、重复、重放——消费端幂等拦截重复，Registrar 合并语义（版本取大、Scope 按位或、Revision 单调递增）吸收乱序，Worker 永远回读源库当前完整快照，QueryWriter 的 CAS 校验拒绝旧写入。重复与错序只增加空投影计算，不产生错误结果。
3. **Redis 缓冲层是缓冲层与执行层的分界，也是削峰合并的根本**：洪峰时积压的是「脏聚合数」而不是「消息数」，10 万条变更合并成 1 万条待办；没有这一层，Canal 消费速率必须 ≥ 源库写入速率 × 快照成本，系统必然被打垮。Redis 独立承担合并登记、排队、领取、租约、退避与 Revision 在途单调，**缓冲层不落任何 MySQL 表**；正确性的持久基准是 Query 读表侧的 Watermark（`QueryWriter.casWrite` 在 Query 本地事务里推进），不是缓冲层。

三个被本文锁定的关键决定（与前文一致，不再重述论证）：

1. **fan-out 用「按表静态声明」**，不做行级条件路由（演进项见第 16 章）。
2. **行级变更统一聚合级重建**：Binlog 只承担「哪个聚合脏了」的信号职责，SnapshotLoader 永远回读源库当前完整快照。
3. **Redis 缓冲层唯一键语义 `(tenant_id, projection_code, aggregate_id)`**：以聚合维度自持，各投影任务互不合并、互不覆盖。该唯一键直接编码在 Redis Key 命名空间里：`cdc:projection:task:{projection_code}:{tenant_id}:{aggregate_id}`，Key 的唯一性即唯一键，无需额外表约束。

## 3. 端到端流水线总览

### 3.1 三层十环节全景

```mermaid
flowchart LR
    subgraph DISCOVER["发现层"]
        A["① Binlog 行变更<br/>ROW + binlog_row_image=FULL"] --> B["② Canal Server<br/>订阅白名单 / 事务边界 / 攒批投递"]
        B --> C["③ CdcSource SPI<br/>至少一次行变更流 + 源坐标"]
    end
    subgraph BUFFER["缓冲层"]
        C --> D["④ 消费端接收<br/>consumer group 横向扩展"]
        D --> E["⑤ 幂等去重<br/>Inbox + 消息唯一键"]
        E --> F["⑥ 路由 fan-out<br/>表 → 投影集合"]
        F --> G["⑦ 聚合定位<br/>AggregateIdResolver"]
        G --> H["⑧ 脏范围判定<br/>DirtyScopeResolver"]
        H --> I["⑨ 合并登记<br/>Registrar → TaskStore"]
    end
    subgraph EXECUTE["执行层"]
        I --> J["⑩ Worker Runtime<br/>租约 CAS 领取"]
        J --> K["SnapshotLoader<br/>一致快照回读"]
        K --> L["QueryWriter<br/>CAS 写读表"]
        L --> M["任务完成<br/>推进 Watermark"]
    end
```

### 3.2 每环节归属组件

| 环节 | 处理内容 | 归属组件 | 消费方 SPI |
| --- | --- | --- | --- |
| ① | Binlog 行变更（ROW + FULL） | 源库（PolarDB） | 无 |
| ② | 订阅白名单、事务边界、攒批投递、位点 | Canal Server（运维） | 无 |
| ③ | 行变更流 + 源坐标（至少一次） | `CdcSource` | 无 |
| ④ | 消费组接收、消息确认 | CDC 消费者（组件） | 无 |
| ⑤ | 幂等去重、死信 | Inbox 骨架（组件） | 无 |
| ⑥ | 表 → 投影集合 fan-out | 路由映射表（组件读取） | `ProjectionDescriptor` |
| ⑦ | 行数据 → (tenantId, aggregateId) | 消费端路由 | `AggregateIdResolver`、`TenantResolver` |
| ⑧ | changedColumns → Scope 位图 | 消费端路由 | `DirtyScopeResolver` |
| ⑨ | 合并登记（取大/按位或/Revision+1） | `Registrar` | 无 |
| ⑩ | 领取、回读、写入、完成 | `ProjectionTaskStore` + Worker Runtime | `SnapshotLoader`、`QueryWriter` |

### 3.3 贯穿场景

- 叫货单 `SR20260714000001`（`tenant_id=1001`，`biz_type=STORE_REPLENISHMENT`）支付成功，`oms_order.main_status` 从 `PENDING_PAYMENT` 变为 `PAID`。
- `oms_order` 头表同时服务于两个 CDC 投影（同属 order 域的读表）：
  - `ORDER_FORWARD_QUERY`：读表 `oms_order_query.oms_order_forward_query`（通用正向宽表）+ `oms_order_line_forward_query`（正向行宽表）。
  - `SUPPLIER_DIRECT_ORDER_QUERY`：读表 `oms_order_query.oms_supplier_direct_order_query`（供应商直送宽表）。

这两张读表共享同一批源表（`oms_order` / `oms_order_line` + 各自的业务扩展表），是「一表多投影」的真实场景：正向宽表从 `oms_store_replenishment_order_ext` 取叫货扩展字段，直送宽表从 `oms_supplier_direct_order_ext` 取供应商直送扩展字段。`ORDER_FORWARD_QUERY` 是 V4 第 2 章叫货单全链路五投影之一；`SUPPLIER_DIRECT_ORDER_QUERY` 是仓库已有的真实读表（037 DDL），本文仅借它说明 fan-out 机制，不在 V4 五投影清单内。

## 4. 发现层：Binlog 订源与传输（①②③）

发现层职责：把「哪个聚合脏了」这个事实从源库 Binlog 里捞出来，以至少一次的行变更流形式投递给缓冲层。

### 4.1 源库前提（环节①）

| 前提 | 要求 | 违反后果 |
| --- | --- | --- |
| Binlog 模式 | `ROW` 模式 | 无法拿到行级 before/after 数据 |
| 行镜像 | `binlog_row_image=FULL` | UPDATE 缺旧值、DELETE 缺删除前数据，聚合定位失效 |
| 保留窗口 | 大于「Canal 最大停机 + 追赶时间」 | 位点失效，只能 Reconcile 兜底 |
| 复制账号 | 只授 Binlog 复制权限，无业务表写权限 | 安全边界被突破 |
| PolarDB 兼容性 | ROW/FULL/GTID/复制账号实测 | **施工第一硬前提**，未实测前不进入施工 |

### 4.2 订阅白名单与防循环（环节②）

防循环由订阅白名单保证，不依赖运行时判断（V3 7.5 节）：

1. 只订阅路由映射清单内的 Owner 业务表，使用白名单过滤。
2. 以下对象必须被过滤排除：投影控制表、代次控制表、CDC 去重表、Outbox/Inbox 表、Query schema 全部表（缓冲层在 Redis，无表需排除）。
3. **订阅清单与路由映射同源管理**（V3 7.5 节）：新增需要投影的业务表时，白名单和路由映射在同一次变更里提交，防止「订阅了但没有路由」或「路由了但没有订阅」。

### 4.3 行变更事件结构（环节③，CdcSource 契约）

`CdcSource` 的契约是「至少一次的行变更流 + 源坐标」，不绑定 Canal（V3 7.1 节）：

```text
行变更事件 = {
    sourceCoordinates,     // 源事务/位点身份，用于去重与断点恢复
    database, schema, table,
    changeType,             // INSERT / UPDATE / DELETE
    beforeImage,            // 变更前行数据（DELETE 必需）
    afterImage,             // 变更后行数据（INSERT 必需）
    changedColumns          // UPDATE 变更列集合
}
```

默认实现对比（V3 7.2 节）：

| 实现 | 传输 | 适用场景 |
| --- | --- | --- |
| `CanalRocketMqCdcSource` | Canal→RocketMQ flatMessage | 多实例服务，已有 MQ（OMS 现状） |
| `CanalKafkaCdcSource` | Canal→Kafka | 用 Kafka 的项目 |
| `EmbeddedCanalClientCdcSource` | Canal Client 直连（无 MQ） | 单实例小服务 |
| `DebeziumCdcSource`（未来） | Debezium→MQ | 切换 CDC 引擎不改上层 |

### 4.4 位点语义与事务边界（环节②③）

1. Canal Server 侧：flatMessage 成功写入 MQ 后方可推进运行位点；位点持久化失败时允许重放。
2. 消费端侧：投影任务登记提交后，才允许确认 MQ 消费成功；登记失败必须让消息重新投递（详见第 5 章）。
3. 事务边界：单链路没有应用标记配对对象，允许逐行登记（V3 7.4 节）；事务级聚合从正确性前提降级为降本优化——消费端可做短窗口同事务聚合降低登记次数，但不得以聚合失败为由丢弃行变化。

### 4.5 DDL 事件处理

Canal 会发送 DDL 事件（`ALTER TABLE`、`ADD COLUMN` 等）。CDC 消费端的处理策略（V3 7.7 节）：

1. 不解析、不登记任务、不自动修改路由映射。
2. DDL 事件进入告警通道，通知运维和开发确认。
3. DDL 变更必须按顺序执行：先更新 `ProjectionDescriptor` 路由映射 + 订阅白名单 → 执行 DDL → Backfill 受影响数据。
4. DDL 期间正在处理的行变更消息不受影响（Canal 按 Binlog 顺序投递，DDL 之前的行变更已提交）。
5. DDL 导致源表新增列时，`AggregateIdResolver` 和 `DirtyScopeResolver` 如需适配新列，必须在 DDL 执行前发布新版本消费端代码。

### 4.6 消费者横向扩展

| 模式 | 扩展方式 | 有序性 | 适用场景 |
| --- | --- | --- | --- |
| MQ 模式 | 多实例 consumer group 横向扩展，partitionHash 按 aggregateId 分区 | 同聚合有序 | 多实例服务，高吞吐 |
| 嵌入式模式 | 仅支持单实例消费 | Canal 按源位点天然有序 | 单实例小服务 |

MQ 模式下的消费者扩展与现有 `EventBusInboxConsumerTemplate` 的 consumer group 语义一致。多实例 Worker 的租约竞争与多实例消费者的 MQ 分区消费是两个独立的扩展维度，互不干扰（V3 7.8 节）。

## 5. 缓冲层：消费、路由与登记（④⑤⑥⑦⑧⑨）

缓冲层职责：消费消息、去重、路由到投影、定位聚合、判定脏范围、合并登记任务表。**这一层是削峰合并发生的地方。**

### 5.1 消费端接收（环节④）

- 复用现有 `EventBusInboxConsumerTemplate` / `OmsEventBusConsumerSupport` 的 consumer group 语义（V3 20.1 节）。
- 一条消息对应一个 Binlog 行变更（flatMessage），幂等键由消息唯一标识承载。
- 消息唯一键示例：`oms_order@binlog.000128:882341`（database@logfileName:logfileOffset）。

### 5.2 幂等去重（环节⑤）

- 消息唯一键走 Inbox 幂等。重复投递在此被拦截。
- 登记失败、消息重投时也靠它拦住重复登记。
- 即使幂等失效，重复登记也只递增 Revision，不影响正确性（V3 13.1 节）——幂等是**性能优化**，不是**正确性前提**。
- 幂等失效指标 `cdc.projection.idempotent.reject` 计数。

### 5.3 路由 fan-out（环节⑥，一表多投影的核心机制）

消费端查路由映射，`oms_order` 命中 2 个投影，fan-out 成 2 个登记目标：

```text
# 路由映射：源表 → 服务它的投影集合（与订阅白名单同源管理）
oms_order                          → [ORDER_FORWARD_QUERY, SUPPLIER_DIRECT_ORDER_QUERY]
oms_order_line                     → [ORDER_FORWARD_QUERY, SUPPLIER_DIRECT_ORDER_QUERY]
oms_store_replenishment_order_ext  → [ORDER_FORWARD_QUERY]
oms_supplier_direct_order_ext      → [SUPPLIER_DIRECT_ORDER_QUERY]
oms_order_forward_query            → [无]（Query 表，被订阅白名单排除）
oms_projection_generation           → [无]（代次控制表，被订阅白名单排除）
outbox/inbox 相关表                → [无]（防 CDC 回环，被订阅白名单排除）
```

fan-out 结果（以场景为例）：

```text
登记目标 1: projection_code=ORDER_FORWARD_QUERY,        源表=oms_order
登记目标 2: projection_code=SUPPLIER_DIRECT_ORDER_QUERY, 源表=oms_order
```

两条硬规则：

1. **订阅白名单是表维度**：`oms_order` 在白名单里只出现一次。它同时服务两个投影，也不会被订阅两次。
2. **订阅清单与路由映射同源管理**：同一次变更里提交，防止「订阅了但没有路由」或「路由了但没有订阅」。

### 5.4 聚合定位（环节⑦）

每个目标各自从行数据（含 DELETE 前镜像）解析 `(tenant_id, aggregate_id)`：

```text
目标 1 → (1001, SR20260714000001)
目标 2 → (1001, SR20260714000001)
```

两个目标聚合根相同是常见情形（同表同聚合多投影），但可以是不同聚合——fan-out 不要求聚合一致。

**定位失败处理规则**（V3 8.1 节）：

1. 该消息进入死信并告警，不使用空 `aggregateId` 登记。
2. 同时触发对该表的 Reconcile 全量核对，由 Reconcile 按「Owner 与 Query 元数据差异」重新发现并登记受影响聚合。
3. 不允许跳过也不允许用空值登记——空 `aggregateId` 会破坏任务唯一键，使合并语义失效。
4. 根因通常是源表缺聚合定位字段或删除操作未保留前镜像；施工前的聚合定位字段审计是预防手段（第 14 章阻塞项 5）。

`TenantResolver`：`SingleTenantConstant`（单租户）或 `RowColumnTenantResolver`（从行数据 `tenant_id` 列提取，OMS 默认，V3 10.1 节）。

### 5.5 脏范围判定（环节⑧）

`changedColumns = [main_status, version]`，各投影独立判定影响范围：

```text
目标 1 (ORDER_FORWARD_QUERY):        状态变化影响读表头部 → Scope=ALL(0b111)
目标 2 (SUPPLIER_DIRECT_ORDER_QUERY): 状态变化影响直送宽表整行 → Scope=ALL(0b111)
```

判定不了的一律返回 ALL（V3 12.2 节）。Scope 位图用于合并语义（按位或）和未来局部更新优化；首期执行统一聚合级重建，不真正做局部 Scope 写。

**Scope 位图定义**（组件统一常量，消费方 `DirtyScopeResolver` 按此返回）：

| 位 | 常量 | 语义 | 场景示例 |
| --- | --- | --- | --- |
| bit0 (`0b001`) | `SCOPE_HEADER` | 头表字段变更 | `oms_order.main_status` 变化影响读表头部 |
| bit1 (`0b010`) | `SCOPE_LINE` | 行表变更 | `oms_order_line` 任一行变化，影响头部汇总与行宽表 |
| bit2 (`0b100`) | `SCOPE_EXT` | 扩展表变更 | `oms_store_replenishment_order_ext` 字段变化 |
| `0b111` | `SCOPE_ALL` | 全量重建（首期默认） | 变更影响范围不确定或跨多层 |

合并登记时 `dirty_scope = dirty_scope | candidate_scope`（按位或）；首期 Worker 领取后统一按 ALL 重建，Scope 位图只服务合并语义和监控。

### 5.6 合并登记（环节⑨，Registrar）

对每个目标独立执行合并登记。`task_revision` 的语义不变：**首次登记初始化为 1；后续登记在当前值上 +1**。差异在于实现介质：合并登记走 Redis Lua 原子脚本（详见 6.5 节），Revision 全程只在 Redis Hash 内单调递增，不落 MySQL。

以场景为例，`ORDER_FORWARD_QUERY` 此前已登记过 7 次（Redis Hash 当前 `task_revision=7`），本次 Lua 走 UPDATE 分支后变为 8；`SUPPLIER_DIRECT_ORDER_QUERY` 此前已登记过 3 次（当前 `task_revision=3`），本次走 UPDATE 分支后变为 4：

```text
-- 目标 1：ORDER_FORWARD_QUERY（Redis Hash 已存在，revision=7 -> 8）
-- Lua 脚本（KEYS[1]=task hash, KEYS[2]=queue zset）
HSET cdc:projection:task:ORDER_FORWARD_QUERY:1001:SR20260714000001
     requested_version = max(cur, 4)        // 合并取大
     dirty_scope = bit.bor(cur, 0b111)      // 按位或
     task_revision = 7 + 1 = 8              // +1
     task_status = 'PENDING'                 // 回 PENDING
     source_type = 'CDC'
     claim_owner/claim_until/lease_token/claimed_revision = 清空
ZADD cdc:projection:queue:ORDER_FORWARD_QUERY  <now_ms>  1001:SR20260714000001

-- 目标 2：SUPPLIER_DIRECT_ORDER_QUERY（独立 revision 序列，3 -> 4）
HSET cdc:projection:task:SUPPLIER_DIRECT_ORDER_QUERY:1001:SR20260714000001 ...
ZADD cdc:projection:queue:SUPPLIER_DIRECT_ORDER_QUERY <now_ms> 1001:SR20260714000001

-- 登记链路到此结束：无 MySQL 写入，无跨存储一致性问题
```

Redis 缓冲层最终状态：

| Redis Key | task_revision | task_status | source_type |
| --- | --- | --- | --- |
| `cdc:projection:task:ORDER_FORWARD_QUERY:1001:SR20260714000001` | **8** | PENDING | CDC |
| `cdc:projection:task:SUPPLIER_DIRECT_ORDER_QUERY:1001:SR20260714000001` | **4** | PENDING | CDC |
| `cdc:projection:queue:ORDER_FORWARD_QUERY` | member=`1001:SR20260714000001` score=now | — | — |
| `cdc:projection:queue:SUPPLIER_DIRECT_ORDER_QUERY` | member=`1001:SR20260714000001` score=now | — | — |

Registrar 合并语义（V3 8.2 节，所有来源共用，全部不变）：

1. `requestedVersion` 只允许取当前值与候选值中的较大者。
2. `dirtyScope` 按位或合并，任何未完成 Scope 都不能被覆盖。
3. 每次有效登记原子递增 `taskRevision`（每聚合投影任务独立单调序列，非全局序列）。
4. `DONE`、可重试或人工修复后的任务重新进入待处理状态，Revision 在原值基础上继续递增，不归零。
5. `CLAIMED` 期间的新登记只合并目标，不抢占当前租约。
6. Worker 只能清除自己领取时覆盖的 Scope；领取后 Revision 发生变化时不得把任务直接完成为空闲。

来源摘要 `source_type`：`CDC` / `REPAIR` / `RECONCILE` / `MIGRATION`，用于运维区分但不参与排序（V3 8.5 节）。

**关键点**：两个投影的 Task Revision 是各自独立的单调序列（V3 8.2 节「每聚合投影任务独立单调序列，非全局序列」）。这是各投影能互不干扰执行、各自维护 Query Watermark 的根。Redis Key 命名空间按 `projection_code` 隔离，两个投影的 Hash 与 ZSet 物理上互不可见，天然保证独立性。

## 6. 缓冲层与执行层的分界：Redis 缓冲层

Redis 缓冲层是整条流水线的中枢：缓冲层只写它，执行层只读它。**缓冲层完全由 Redis 承担合并登记、排队、领取、租约、退避重试与 Revision 在途单调，不落任何 MySQL 表**。正确性的持久基准在 Query 读表侧的 Watermark（由 `QueryWriter.casWrite` 在 Query 本地事务里推进），缓冲层本身是可重建的易失状态。本章给出 Redis 缓冲层与两侧的交互语义。

### 6.1 设计取舍：为什么用 Redis 缓冲层

原方案任务表把「合并 upsert + claim 扫描 + 租约续期 + Reconcile 查询」全部压在同一张 MySQL 表上，是 17.1 R1 点出的单点压力汇聚处。改用 Redis 缓冲层的收益与边界：

| 维度 | MySQL 任务表 | Redis 缓冲层（纯 Redis） |
| --- | --- | --- |
| 合并登记 upsert | MySQL 行锁竞争 | Redis Hash + Lua 原子，单实例 10 万 QPS 级 |
| claim 扫描 | MySQL `(status,next_retry_at,claim_until,id)` 索引热点 + 行锁 | Redis ZSet `ZRANGEBYSCORE` + `ZREM`，无锁 |
| 租约续期 | MySQL UPDATE 行 | Redis Hash 字段 HSET，无锁 |
| 队列积压膨胀 | DONE 不删行 → 索引退化（R6） | 完成即设短 TTL 自然过期，Redis 不膨胀 |
| Revision 单调 | MySQL 行字段，天然持久 | Redis Hash 内单调（在途语义，任务完成即失效，无需持久） |
| 故障恢复 | DB crash 仍可恢复 | Redis crash 丢在途任务，靠 Reconcile 兜底（已设计） |
| 存储一致性 | 单存储，无跨存储问题 | 单存储，无跨存储问题（不双写 MySQL） |

**为什么 Revision 不需要持久化**：`task_revision` 的唯一用途是 claim→complete 之间的 CAS 比较（领取后若有新变更登记则 Revision 推进，complete 失败并重做）。任务完成后该值即失去意义。Redis 重启时在途任务 Hash 与 Revision 一并消失，旧 Worker 持 `claimedRevision=8` 调 complete 时与重建后的 Hash 不匹配，**fail-closed 返回 false、任务重新入队重做**，不会写出错误结果。真正防「旧写覆盖新写」的基准是读表侧 Watermark（Owner Version 语义，持久在 Query 库），与 Revision 无关。

**职责边界（关键）**：Redis 缓冲层只承担「在途」语义——PENDING/CLAIMED/RETRY_WAIT，以及在途 Revision 单调。DONE/FAILED/DEAD 在 Redis 里是短 TTL 记录（运维可查）。缓冲层之外不存在第二个任务状态存储，无双写、无跨存储一致性问题。

### 6.2 Redis Key 结构与命名空间

所有 Key 统一前缀 `cdc:projection:`，按投影编码隔离命名空间。`projection_code` 是隔离边界，各投影任务互不合并、互不覆盖（沿用原唯一键 `(tenant_id, projection_code, aggregate_id)` 语义，Redis Key 把 `projection_code` 放路径里）。

```text
cdc:projection:task:{projection_code}:{tenant_id}:{aggregate_id}
    类型: Hash
    语义: 单聚合单投影的任务记录，承担在途状态与租约
    TTL: 状态进入 DONE/FAILED/DEAD 后设 24h（运维查历史），PENDING/CLAIMED/RETRY_WAIT 不设 TTL

cdc:projection:queue:{projection_code}
    类型: ZSet
    语义: 待领取队列，score=next_claim_at（毫秒时间戳），member=`{tenant_id}:{aggregate_id}`
    TTL: 不设（队列本身长期存在，靠 ZREM 出队）

cdc:projection:claimed:{projection_code}
    类型: Hash
    语义: 已领取索引，field=`{tenant_id}:{aggregate_id}`，value=`{lease_token}:{claim_owner}:{claim_until}:{claimed_revision}`
    TTL: 不设（领取完成或过期时由 Lua 显式 HDEL）
    用途: 运维查询在途领取、租约过期回收扫描

cdc:projection:failed:{projection_code}
    类型: ZSet
    语义: 失败任务索引，score=失败时间戳，member=`{tenant_id}:{aggregate_id}`
    用途: 人工介入清单、Reconcile 兜底入口

cdc:projection:dead:{projection_code}
    类型: Set
    语义: 废弃任务成员集合
    用途: 永久失败清单，不参与任何领取

cdc:projection:rebuild:inflight:{projection_code}
    类型: Set
    语义: 代次重建中聚合（由 RebuildInflightProvider 实现写入，不归 ProjectionTaskStore）
    用途: claim 时排除正在重建的聚合（详见 10.4 节）

cdc:projection:idseq
    类型: String
    语义: 全局 taskId 自增序列，INCR 生成，保证 SPI Long taskId 签名不变
    TTL: 不设（长期存在）

cdc:projection:idmap
    类型: Hash
    语义: taskId → member 反查索引，field=taskId，value=`{projection_code}:{tenant_id}:{aggregate_id}`
    TTL: 不设（任务终止后可由 GC 清理，不影响正确性）
    用途: renewLease/complete/markRetry/markFailed/markDead 按 taskId 反查 member 与 projectionCode
```

任务 Hash 字段（与原任务表字段一一对应，便于消费方理解）：

| 字段 | 类型 | 语义 |
| --- | --- | --- |
| `tenant_id` | string | 租户标识 |
| `aggregate_id` | string | 聚合根标识 |
| `requested_version` | string | 最新请求 Owner Version，合并取大 |
| `dirty_scope` | string | Dirty Scope 位图（十进制串），合并按位或 |
| `task_revision` | string | 每投影每聚合独立单调修订号（在途语义，Redis 内单调，不持久化） |
| `task_status` | string | PENDING/CLAIMED/RETRY_WAIT/DONE/FAILED/DEAD |
| `attempt_count` | string | 已执行次数 |
| `next_retry_at` | string | 下次允许重试/领取时间戳（毫秒） |
| `claim_owner` | string | 领取者实例标识 |
| `claim_until` | string | 租约到期时间戳（毫秒） |
| `lease_token` | string | 每次领取的唯一令牌（防同 owner 新旧领取混淆） |
| `claimed_revision` | string | 领取时 Revision 快照（complete 时校验） |
| `source_type` | string | CDC/REPAIR/RECONCILE/MIGRATION |
| `last_error_code` | string | 最后标准错误码（脱敏） |
| `last_error_summary` | string | 最后脱敏错误摘要 |

字段全部用 string 存储（Redis Hash 字段统一类型），数值字段在 Lua 里 `tonumber` 转换。

### 6.3 状态机（Redis 上的状态表示）

状态机形态不变（沿用原 6 态），只是状态表示从「MySQL 行的 `task_status` 列」变为「Redis Key 的存在性与 Hash 字段的组合」：

```text
PENDING ──claim──► CLAIMED ──complete──► DONE
                     │                      │
                  retry/backoff         new change
                     ▼                      ▼
                RETRY_WAIT ──backoff──► PENDING
                     │
                max retries
                     ▼
                   FAILED ──manual fix──► PENDING
                     │
               permanent failure
                     ▼
                    DEAD
```

| 状态 | Redis 表示 |
| --- | --- |
| `PENDING` | 任务 Hash 存在 + `task_status=PENDING` + 在 `queue` ZSet 中（score ≤ now） |
| `CLAIMED` | 任务 Hash + `task_status=CLAIMED` + `claim_until > now` + `lease_token` 非空 + 不在 `queue` ZSet + 在 `claimed` Hash |
| `RETRY_WAIT` | 任务 Hash + `task_status=RETRY_WAIT` + 在 `queue` ZSet 中（score = 未来重试时间） |
| `DONE` | 任务 Hash `task_status=DONE` + 不在 `queue` ZSet + Hash 设 24h TTL 自然过期 |
| `FAILED` | 任务 Hash `task_status=FAILED` + 在 `failed` ZSet + 不在 `queue` ZSet |
| `DEAD` | 任务 Hash `task_status=DEAD` + 在 `dead` Set + 不在 `queue` ZSet |

**租约过期回收**：`CLAIMED` 状态下 `claim_until ≤ now` 的任务，由保底扫描（`ScheduledProjectionTrigger`）周期性执行回收 Lua：把 `task_status` 回退为 `PENDING`、清租约字段、重新入 `queue` ZSet（score=now）、从 `claimed` Hash 移除。租约过期不依赖 Worker 心跳，回收扫描是唯一驱动力。

「等待上游聚合就绪」不作为独立状态，退化为 `SnapshotLoader` 返回 `DependencyUnresolved` 结果，Worker 把任务从 `CLAIMED` 退回 `RETRY_WAIT`（按退避时间入 `queue` ZSet），不保持 `PENDING`——领取后任务已不在 `PENDING` 态（V3 8.4 节）。

### 6.4 ProjectionTaskStore SPI（Redis 实现语义）

SPI 方法签名不变（保持对消费方稳定），实现从 MySQL 任务表换为纯 Redis 缓冲层。默认实现类名从 `JdbcProjectionTaskStore` 改为 `RedisProjectionTaskStore`，starter 不再需要 `DataSource` 即可装配缓冲层。

| 方法 | Redis 实现语义 |
| --- | --- |
| `registerOrUpdate` | Lua 原子脚本：Hash 不存在则初始化 `task_revision=1` 状态 PENDING；存在则取大 `requested_version`、按位或 `dirty_scope`、`task_revision+1`、状态回 PENDING、清租约字段；ZADD 入 `queue`（score=now）。单次 Lua 调用即完成，无后续 MySQL 写入。 |
| `claim` | Lua 原子脚本：`ZRANGEBYSCORE queue 0 now LIMIT 0 N` 取 N 个候选 → 逐个校验 `task_status ∈ {PENDING, RETRY_WAIT}` 且 `RebuildInflightProvider.isRebuilding=false` → 第一个可领取的写 `task_status=CLAIMED`、`claim_owner`、`claim_until=now+lease`、`lease_token=uuid`、`claimed_revision=task_revision` → `ZREM` 出队、`HSET claimed` 索引 → 返回。无可领取返回空。 |
| `scanReady` | `ZRANGEBYSCORE queue 0 now LIMIT 0 limit` 列出可领取任务（不带领取语义，保底路径用）。 |
| `renewLease` | Lua 原子：校验 `lease_token` 匹配 + `claim_owner` 匹配 → `HSET claim_until=now+lease` 更新 `claimed` 索引。token/owner 不匹配返回 false。 |
| `complete` | Lua 原子：校验 `lease_token` + `claim_owner` + `claimed_revision == 当前 task_revision` → 通过则 `task_status=DONE`、清租约、设 24h TTL、`HDEL claimed`；`claimed_revision` 已推进则保持 PENDING 重新入队（`ZADD queue now member`），返回 false 由 Worker 再次追赶。complete 成功后 Worker 只推进 Query 水位（`QueryWriter.casWrite`），无 MySQL 缓冲层写入。 |
| `markRetry` | Lua 原子：校验 `lease_token` → `task_status=RETRY_WAIT`、`attempt_count+1`、`next_retry_at=未来`、清租约 → `ZADD queue next_retry_at member` 重新入队、`HDEL claimed`。 |
| `markFailed` | Lua 原子：校验 `lease_token` → `task_status=FAILED`、写 `last_error_code/summary`、清租约 → `ZADD failed now member`、`HDEL claimed`。 |
| `markDead` | Lua 原子：校验 `lease_token` → `task_status=DEAD`、清租约 → `SADD dead member`、`HDEL claimed`。 |
| `findByStatus` | PENDING/RETRY_WAIT: `ZCARD queue` + 可选 `ZRANGE` 分页；CLAIMED: `HLEN claimed` + `HGETALL` 分页；DONE/FAILED/DEAD: 对应集合 `ZCARD`/`SCARD` + 分页扫描。运维观测用，不参与领取主路径。 |

**SPI 不变性**：方法签名、参数、返回类型、并发协议五维度（Owner Version / Task Revision / Watermark / Lease Token / Writer Epoch）全部不变。消费方实现 `SnapshotLoader`/`QueryWriter`/`ReconcileChecker` 等 SPI 无任何感知；只有 `ProjectionTaskStore` 默认实现类替换。

### 6.5 合并登记 Lua 脚本（registerOrUpdate）

```lua
-- KEYS[1] = task hash key
-- KEYS[2] = queue zset key
-- ARGV[1] = tenant_id, ARGV[2] = aggregate_id, ARGV[3] = requested_version
-- ARGV[4] = dirty_scope, ARGV[5] = source_type, ARGV[6] = now_ms

local exists = redis.call('EXISTS', KEYS[1])
local member = ARGV[1] .. ':' .. ARGV[2]

if exists == 0 then
    redis.call('HSET', KEYS[1],
        'tenant_id', ARGV[1], 'aggregate_id', ARGV[2],
        'requested_version', ARGV[3], 'dirty_scope', ARGV[4],
        'task_revision', 1, 'task_status', 'PENDING',
        'source_type', ARGV[5], 'attempt_count', 0,
        'next_retry_at', ARGV[6],
        'claim_owner', '', 'claim_until', 0,
        'lease_token', '', 'claimed_revision', 0,
        'last_error_code', '', 'last_error_summary', '')
    redis.call('ZADD', KEYS[2], ARGV[6], member)
    return {ok=true, revision=1, first=true}
else
    local curRev = tonumber(redis.call('HGET', KEYS[1], 'task_revision'))
    local curVer = tonumber(redis.call('HGET', KEYS[1], 'requested_version'))
    local curScope = tonumber(redis.call('HGET', KEYS[1], 'dirty_scope'))
    local newRev = curRev + 1
    redis.call('HSET', KEYS[1],
        'requested_version', math.max(curVer, tonumber(ARGV[3])),
        'dirty_scope', tostring(bit.bor(curScope, tonumber(ARGV[4]))),
        'task_revision', newRev,
        'task_status', 'PENDING',
        'source_type', ARGV[5],
        'next_retry_at', ARGV[6],
        'claim_owner', '', 'claim_until', 0,
        'lease_token', '', 'claimed_revision', 0)
    redis.call('ZADD', KEYS[2], ARGV[6], member)
    return {ok=true, revision=newRev, first=false}
end
```

Lua 脚本单次调用即完成合并登记的全部语义（Revision +1、version 取大、scope 按位或、入队），**登记链路不涉及任何 MySQL 写入**，因此不存在「Redis 成功 MySQL 失败」的半成功状态。`task_revision` 在 Redis Hash 内单调递增即可满足 claim→complete 的 CAS 需求。

### 6.6 领取 Lua 脚本（claim）

```lua
-- KEYS[1] = queue zset key
-- ARGV[1] = now_ms, ARGV[2] = claim_owner, ARGV[3] = lease_seconds
-- ARGV[4] = lease_token, ARGV[5] = batch_size
-- ARGV[6..] = rebuild_inflight_members（重建中聚合集合，claim 时跳过）

local ready = redis.call('ZRANGEBYSCORE', KEYS[1], 0, ARGV[1], 'LIMIT', 0, tonumber(ARGV[5]))
for _, member in ipairs(ready) do
    -- member = "tenant_id:aggregate_id"，caller 预先传 task key 前缀
    -- 此处简化为通过 member 反查 task hash（实际工程由 caller 传 task key）
    local status = redis.call('HGET', KEYS[2] .. member, 'task_status')
    if status == 'PENDING' or status == 'RETRY_WAIT' then
        -- 排除代次重建中聚合（caller 传入 rebuildInflight 集合）
        local isRebuilding = false
        for i = 6, #ARGV do
            if ARGV[i] == member then isRebuilding = true; break end
        end
        if not isRebuilding then
            local claimed_revision = redis.call('HGET', KEYS[2] .. member, 'task_revision')
            local claim_until = tonumber(ARGV[1]) + tonumber(ARGV[3]) * 1000
            redis.call('HSET', KEYS[2] .. member,
                'task_status', 'CLAIMED',
                'claim_owner', ARGV[2],
                'claim_until', tostring(claim_until),
                'lease_token', ARGV[4],
                'claimed_revision', claimed_revision)
            redis.call('ZREM', KEYS[1], member)
            redis.call('HSET', KEYS[3], member,
                ARGV[4] .. ':' .. ARGV[2] .. ':' .. tostring(claim_until) .. ':' .. claimed_revision)
            return {member=member, claimed_revision=tonumber(claimed_revision), lease_token=ARGV[4]}
        end
    else
        -- 状态已变化（被他人领取或完成），从队列清理
        redis.call('ZREM', KEYS[1], member)
    end
end
return nil
```

工程实现里 `caller` 预先按 `projection_code` + `member` 构造 task hash key 与 claimed hash key 一并传入（Lua 脚本不跨 Key 反推路径）。`rebuild_inflight_members` 由 `ProjectionTaskStore.claim` 调用 `RebuildInflightProvider` 预查并注入，与原 `claim` 语义对齐（10.4 节）。

### 6.7 完成 Lua 脚本（complete）

```lua
-- KEYS[1] = task hash, KEYS[2] = queue zset, KEYS[3] = claimed hash
-- ARGV[1] = lease_token, ARGV[2] = claimed_revision, ARGV[3] = now_ms
-- ARGV[4] = member（用于重新入队）

local cur_token = redis.call('HGET', KEYS[1], 'lease_token')
if cur_token ~= ARGV[1] then return {err='TOKEN_MISMATCH'} end

local cur_rev = tonumber(redis.call('HGET', KEYS[1], 'task_revision'))
local claimed_rev = tonumber(ARGV[2])
if cur_rev ~= claimed_rev then
    -- Revision 已推进（领取后又有新登记），保持 PENDING 重新入队
    redis.call('HSET', KEYS[1],
        'task_status', 'PENDING',
        'claim_owner', '', 'claim_until', 0,
        'lease_token', '', 'claimed_revision', 0,
        'next_retry_at', ARGV[3])
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
    redis.call('HDEL', KEYS[3], ARGV[4])
    return {ok=false, reason='REVISION_STALE', current_revision=cur_rev}
end

-- 完成：状态 DONE，清租约，设 24h TTL 让记录自然过期
redis.call('HSET', KEYS[1],
    'task_status', 'DONE',
    'claim_owner', '', 'claim_until', 0,
    'lease_token', '', 'claimed_revision', 0)
redis.call('EXPIRE', KEYS[1], 86400)
redis.call('HDEL', KEYS[3], ARGV[4])
return {ok=true, current_revision=cur_rev}
```

complete 成功后，**Worker 只推进 Query 水位**（由 `QueryWriter.casWrite` 在 Query 本地事务里推进 Watermark）。缓冲层与读表之间不跨事务：Redis 置 DONE 后若 Query 水位推进失败，任务因 Redis 已 DONE 不会被重领，由 Reconcile 全量核对发现 Owner/Query 差异并重新登记修复——这正是 Reconcile 作为最终一致兜底的既有职责，无需额外的 MySQL 中间表。

### 6.8 Redis 能力边界（抽取后现状）

组件抽取为独立仓库后，**不再依赖任何内部私有 Redis 封装**，缓冲层只使用 Spring Data Redis 的稳定 API：

| 能力 | 当前实现 | 边界 |
| --- | --- | --- |
| Redis 访问 | `StringRedisTemplate`（由消费方的 `spring-boot-starter-data-redis` 提供，或在仅有 `RedisConnectionFactory` 时由 `CdcProjectionRedisAutoConfiguration` 自行构造专用模板） | 组件不自带连接池，连接参数由消费方配置 |
| 任务缓冲 | `RedisProjectionTaskStore`：Hash/ZSet/String 组合 + 租约 CAS，Lua 脚本由 `CdcProjectionLuaScripts` 自包含加载（不按类型注入容器中的脚本 Bean，避免候选歧义） | 任务级租约（aggregate 维度）由 `ProjectionTaskStore` 自管语义 |
| MIRROR 快照 / 跨实例通知 | `RedisSnapshotEventStore`（Hash + TTL）、`RedisProjectionNotifier`（LPUSH）、`RedisNotifyListener`（BLPOP 守护线程） | 通知是提速信号，正确性由周期扫描与 Reconcile 兜底 |
| 分片 | `ProjectionShardStrategy` SPI（默认 `NoShardProjectionShardStrategy`，另提供按聚合哈希实现） | 分片仅决定本实例领取范围，不改变任务状态机 |

**不创建平行组件的红线**：`ProjectionTaskStore` 的任务级租约（`lease_token` + `claimed_revision` CAS）是任务维度语义。原单体仓库中基于外部槽位/归属服务（`FixedSlotLeaseService` / `ShardOwnershipService` / `RedisNodeMembership`）的实例级分桶**未随组件迁移**；需要分桶的消费方通过实现 `ProjectionShardStrategy` 自行接入。

### 6.9 持久化、故障恢复与 Reconcile 兜底

| 故障 | Redis 缓冲层恢复策略 |
| --- | --- |
| Redis 单实例重启（无持久化） | 在途 PENDING/CLAIMED/RETRY_WAIT 任务与 Revision 一并丢失。Reconcile 全量扫描发现 Owner/Query 差异，重新登记 `source_type=RECONCILE` 任务（Revision 从 1 重新开始），走正常 Worker 链路修复。Revision 重置不影响正确性：旧 Worker 持旧 `claimedRevision` 调 complete 时 fail-closed 返回 false 并重做；防旧写覆盖由读表 Watermark 保证。 |
| Redis 主从切换（AOF/RDB 已开） | 主从异步复制可能丢最后几秒写入，与单实例重启等价处理。建议 `appendfsync everysec` + Reconcile 兜底。 |
| Redis 集群分片故障 | 某 slot 不可用期间，受影响 bucket 的任务领取停滞，Redis 恢复后自动追赶；持续不可用超阈值触发 Reconcile。 |
| Query 读表不可用 | Worker 写读表失败，任务经 `markRetry` 退回 RETRY_WAIT 按退避重试；重试耗尽标记 FAILED 进入人工清单。缓冲层状态完整保留，读表恢复后自动追赶。 |
| Worker 实例 crash | 租约到期后由保底扫描回收，重新入 `queue` 等其他实例领取。 |

**Reconcile 是最终一致性兜底**：任何 Redis 缓冲层丢失的场景，都由 Reconcile 全量核对 + 重新登记修复。Reconcile 频率远低于 Worker 扫描（已有设计），且 Reconcile 自身登记走 `source_type=RECONCILE` 进入 Redis 缓冲层，与 CDC 走同一条执行路径（9 章不变）。

**Redis 不承担正确性核心**：合并语义（Revision+1、Scope 按位或、version 取大）、Watermark CAS、Epoch 校验、Worker 读源库快照、Reconcile 兜底——这些 17.4 节列出的正确性核心一个不改。Redis 只是缓冲层存储介质，正确性仍由 CAS 协议 + Reconcile 保证。

## 7. 执行层：Worker 领取、快照与写读表（⑩）

执行层职责：领取任务、回读源库一致快照、CAS 写读表、推进水位。**这是正确性防线所在的层。**

### 7.1 触发方式

Worker 触发为「事件提速、扫描保底」的双信号（V3 11.1 节）：

- Registrar 登记成功后发出本地唤醒信号（低延迟主路径）。
- 外部调度中台周期调用各服务调度触发入口（保底路径，`ProjectionTrigger` SPI，OMS 用 `ExternalSchedulerTrigger` + `EventWakeupTrigger`，V3 10.4 节）。
- 本地唤醒信号可丢失，周期扫描发现已提交任务，不影响正确性。

### 7.2 领取与执行流程

```mermaid
flowchart TD
    A["事件或调度唤醒"] --> B["Redis ZSet 扫描可领取任务<br/>ZRANGEBYSCORE queue 0 now"]
    B --> B2["ProjectionShardStrategy 过滤本实例负责聚合"]
    B2 --> C["Redis Lua 执行租约 CAS<br/>写 task_status=CLAIMED + lease_token"]
    C --> D{"是否领取成功？"}
    D -->|"否"| Z["结束本次扫描"]
    D -->|"是"| E["记录 claimedRevision 和 leaseToken"]
    E --> F["SnapshotLoader 在一致读事务中加载快照"]
    F --> G["复核 Owner Version 与最新 Task Revision"]
    G --> H{"候选快照仍可用？"}
    H -->|"否"| I["Redis Lua markRetry 退回 RETRY_WAIT<br/>按退避时间 ZADD 重新入 queue"]
    H -->|"是"| J["QueryWriter 执行 CAS"]
    J --> K{"结果如何？"}
    K -->|"应用成功或已存在更新结果"| L["Redis Lua complete<br/>校验 leaseToken + claimedRevision"]
    K -->|"旧水位或旧 Epoch"| M["不得覆盖，结束旧执行<br/>任务保持 CLAIMED 由租约过期回收"]
    K -->|"技术失败"| N["Redis Lua markRetry 退避重试"]
    L --> O{"领取后是否又有新 Revision？"}
    O -->|"是"| P["complete 返回 REVISION_STALE<br/>Lua 自动重新入 queue 让本实例再次追赶"]
    O -->|"否"| Q["Redis Hash 置 DONE + 24h TTL<br/>Worker 推进 Query 水位"]
```

### 7.3 一致快照回读（SnapshotLoader）

快照一致性要求（V3 12.1 节）：

1. SnapshotLoader 必须在一个一致读事务中读取组成投影的 Owner 主表、从表和扩展事实，避免跨事务拼接半新半旧数据。
2. 正常应用写入会推进 Owner Version，SnapshotLoader 在读取前后复核版本，变化时丢弃候选快照。
3. SnapshotLoader 还要复核领取后的 Task Revision；Revision 已推进时不得将旧领取目标完成为空闲。
4. 手工 SQL 可能不推进 Owner Version，它在 Canal 登记前无法被版本检查发现，只能靠 CDC 后续任务最终纠正，不能宣称强一致。
5. Canal 登记任务时源事务已经提交，SnapshotLoader 读取的是 Owner 当前完整状态，而不是重放该事务的中间行状态。
6. 如果 SnapshotLoader 读取后又发生新的手工 SQL，旧快照可能短暂写入 Query；对应 Binlog 被 Canal 登记为更高 Task Revision 后会再次重建，旧 Worker 也不能覆盖已应用的更高水位。
7. SnapshotLoader 返回 `DependencyUnresolved` 时，Worker 不标记任务失败；任务**从 `CLAIMED` 退回 `RETRY_WAIT`**（退避后重新进入 `PENDING` 等待领取），不保持 `PENDING`--领取后任务已不在 `PENDING` 态。

以场景为例（`ORDER_FORWARD_QUERY` 的 SnapLoader 一致读）：

```sql
SELECT * FROM oms_order                        WHERE order_no='SR20260714000001' AND is_deleted=0;
SELECT * FROM oms_order_line                   WHERE order_no='SR20260714000001' AND is_deleted=0;
SELECT * FROM oms_store_replenishment_order_ext WHERE order_no='SR20260714000001' AND is_deleted=0;
```

快照数据（一致性事务内读取，不含跨事务拼接）：

```text
头:   SR20260714000001 | STORE_REPLENISHMENT | PAID | total=1250.50 | payable=1250.50 | version=4
行 1: SR20260714000001 | L01 | SKU001 | 拼装水 12 瓶 | quantity=50 | amount=500.00
行 2: SR20260714000001 | L02 | SKU002 | 可乐 24 瓶   | quantity=25 | amount=750.50
扩展: order_no 同上 | store_code=S001 | 期号=20260712 | ...
```

### 7.4 CAS 写读表（QueryWriter）

Worker 形成候选投影时携带（V3 12.2 节）：

```text
candidateOwnerVersion
candidateTaskRevision
candidateWriterEpoch
candidateGeneration
candidateDirtyScope
```

QueryWriter 校验规则：

1. Candidate Writer Epoch 必须等于当前激活 Epoch；旧部署不得自动读取新 Epoch 并升级自己。
2. Candidate Task Revision 小于 Query 已应用水位时拒绝写入。
3. Candidate Task Revision 等于已应用水位时按幂等成功或无操作处理。
4. Candidate Task Revision 大于已应用水位时才允许推进，并且 Candidate Owner Version 不得低于 Query 已记录的 Owner Version。
5. 局部 Scope 更新必须维护对应 Scope 水位；不确定是否覆盖全部相关变化时必须按 ALL 重建。
6. Query 业务数据、数量摘要、水位、可见状态和小集合旧行清理在同一个 Query 本地事务提交。
7. 大集合使用不可见 Generation 构建，完成后短事务切换可见代次；旧 Generation 不得在构建完成前暴露。

以场景为例（`ORDER_FORWARD_QUERY` 投影水位当前 = 7）：

```text
候选携带 candidateOwnerVersion=4, candidateTaskRevision=8, candidateWriterEpoch=1
8 > 7 且候选 OwnerVersion 4 >= 已记录 OwnerVersion → 允许写入
```

写读表（`oms_order_query.oms_order_forward_query`，按 `uk_oms_order_no(order_no)` 幂等覆盖；行维护 `oms_order_line_forward_query`）：

```text
-- oms_order_forward_query
SR20260714000001 | biz_type=STORE_REPLENISHMENT | main_status=PAID
| total_amount=1250.50 | payable_amount=1250.50 | store_code=S001
| sku_quantity=2 | require_quantity=75.00 | delivery_quantity=0.00 | receive_quantity=0.00 | ...

-- oms_order_line_forward_query 两行
-- 注意：行级读表目前只有主键 id，缺业务唯一键 order_no+source_line_no —— 第 14 章阻塞项 1
```

同一时间，`SUPPLIER_DIRECT_ORDER_QUERY` 的 Worker 走完全独立路径写 `oms_order_query.oms_supplier_direct_order_query`（按 `order_no` 幂等覆盖），自己的水位、自己的租约，两边互不可见、互不触碰。

### 7.5 任务完成与水位推进

Redis 缓冲层按 `lease_token + claimedRevision` 完成（Lua 原子脚本，详见 6.7 节），成功后 Redis Hash 置 `DONE` + 24h TTL 让记录自然过期；**Worker 在 complete Lua 成功返回后，只负责推进 Query 水位**（由 `QueryWriter.casWrite` 在 Query 本地事务里推进 Watermark），缓冲层侧无任何后续持久化动作。领取后又有新 Revision 时，complete Lua 自动重新入 `queue` ZSet 让本实例再次追赶（V3 8.2 节）。

### 7.6 并发协议五维度

沿用 V3 11.3 节不变，一表多投影下的映射：

| 维度 | 典型位置 | 一表多投影下的注意点 |
| --- | --- | --- |
| Owner Version | Owner 根表、任务 requested_version、Query 元数据 | 同一聚合的 Owner Version 是共享的（源库只有一个），但比较基准在各投影各自维护 |
| Task Revision | 聚合投影任务 | **每投影独立单调序列**；两个投影同聚合的 revision 互不平等、互不比较 |
| Projection Watermark | Query 聚合或 Scope 元数据 | **每投影独立水位**；`ORDER_FORWARD_QUERY` 写到 8 不影响 `SUPPLIER_DIRECT_ORDER_QUERY` 的 4 |
| Lease Token | Redis 缓冲层 task Hash | 每投影任务各自持有；同聚合两个投影任务由不同 Worker 领取互不冲突 |
| Writer Epoch | Query 控制面和候选写入 | 每投影独立；发版只影响改动的那个投影 |

结论：五维度协议天然支持 fan-out，因为**所有跨来源比较的基准（Revision、Watermark、Epoch）都是投影内自洽的**。共享的只有 Owner 源库快照，而快照读取是只读的、无副作用的。

## 8. 特殊场景：行级表变更与批量合并

### 8.1 行级表变更（商品行的一行如何驱动读表）

30 分钟后，`oms_order_line` 里 L02 那行因实际发货，`delivery_quantity` 从 0 变为 25：

```json
{"database": "oms_order", "table": "oms_order_line", "type": "UPDATE",
 "old": [{"delivery_quantity": 0}],
 "data": [{"id": 67890, "order_no": "SR20260714000001", "source_line_no": "L02",
           "sku_code": "SKU002", "delivery_quantity": 25, "version": 2}],
 "logfileName": "binlog.000129", "logfileOffset": 117, "ts": 1784601800000}
```

与头表变更的差异点：

- **环节 6 差异**：`oms_order_line` 在两个投影的源表清单里都命中 → fan-out 成 2 条登记意图。**新增或删除一个投影对它服务的源表清单是声明式的，消费端代码无感**——供应商直送投影加进路由映射只加了一行配置，消费端不用改。
- **环节 7 差异**：`AggregateIdResolver` 从行数据 `order_no` 列解析 `aggregate_id=SR20260714000001`。行表必须含聚合根字段（这就是 V3 施工前「聚合定位字段审计」的原因，DELETE 前镜像也必须能定位）。
- **环节 9 差异**：任务表两个投影行 `dirty_scope |= LINE`，`task_revision` 各自 +1（`ORDER_FORWARD_QUERY 8→9`；若上一任务尚未执行完，追加合并）。

**为什么行级变更必须聚合级重建**：读表头部是行的聚合——`oms_order_forward_query` 的 `sku_quantity`、`require_quantity`、`delivery_quantity`、`receive_quantity`（037 DDL）是订单头表的汇总字段；`oms_supplier_direct_order_query` 的 `sku_type_count`、`total_quantity` 同理。一行商品的发货量变化会改变头部汇总。

> 行变更 → 聚合级脏 → Worker 回读「头 + 全部行 + 扩展」完整快照 → 头与行一起重写。

Binlog 里那一行数据拼不出完整卡片，这就是「不能日志直连改读表」的落点。行级变更的最终任务表状态（两个投影各自待执行）：

| tenant_id | projection_code | aggregate_id | requested_version | dirty_scope | task_revision | task_status |
| --- | --- | --- | --- | --- | --- | --- |
| 1001 | ORDER_FORWARD_QUERY | SR20260714000001 | 4 | 111 | **9** | PENDING |
| 1001 | SUPPLIER_DIRECT_ORDER_QUERY | SR20260714000001 | 4 | 111 | **5** | PENDING |

### 8.2 批量与合并（三层合并矩阵）

| 层 | 合并/批量点 | 处理对象 | 结果 |
| --- | --- | --- | --- |
| ① 发现层 | Canal 按事务聚合 + 攒批投递 | 原始 Binlog 行变更 | 事务完整性保住，投递次数降低 |
| ② 缓冲层 | 登记端批内按聚合 ID 合并去重 | MQ 消息 | 消息数 → 脏聚合数 |
| ③ 执行层 | Worker 批量领取、批量回读、批量写 | 任务表待办 | 小事务合并成大事务，吞吐提升 |

批量场景下 fan-out 依然成立：

- **缓冲层批内合并**：一批 100 条消息里，同一 `(projection_code, aggregate_id)` 的多条消息合并成一次登记，Revision +1。fan-out 产生的多条登记是同批内的不同 `projection_code` 行，彼此不合并。
- **同一事务改多行**：一个事务改了头表 1 行 + 行表 3 行，Binlog 产生 4 次行变更，fan-out 后可能产生 4×N 个登记意图（N 为投影数），但任务表按 `(projection_code, aggregate_id)` 合并，最终仍是每投影 1 条待办。V4 第 4.4 节的正确性论证直接适用：登记可乱序、可重复，Worker 读的是源库当前完整快照，重复只多算几次不产生错误。
- **批次大小取平衡值**：批量大吞吐高但延迟高、失败回滚范围大；批量小延迟低但小事务多吞吐上不去。延迟目标（如 5 秒内读表可见）反推最大攒批窗口是常用约束方程。批量下失败不改变逐条可重试的性质，只改变重试粒度——登记端批量 upsert 失败整批重试，执行层批事务失败整体回滚退回待办，单条毒消息死信单条不废掉整批（V4 第 6 章）。

以 10 万笔叫货单、每单 5 行、高峰 30 分钟内平均每单改 3 次为例：源库行变更 150 万行，Canal 事务聚合约 30 万次投递，缓冲层批内合并后 Redis `queue` ZSet 实际待办约 10 万条（每聚合一个 Hash，不随修订次数膨胀），Worker 批量写约 1000~5000 批。落到读表的写入次数只随「脏订单数」走，不随「消息数」走。

## 9. Reconcile 框架

Reconcile 是 CDC 投影框架的兜底正确性机制。正常 CDC 链路靠「幂等 + 合并 + CAS」吸收重复和乱序，但仍有场景导致 Query 与 Owner 长期不一致：Canal 中断期间漏掉的变更、聚合定位失败进死信的行、手工 SQL 绕过版本推进、存量双写拆除期的差异。Reconcile 框架周期性扫描所有聚合，发现差异并登记修复任务，走与 CDC 同一条执行路径。

### 9.1 框架化设计

- 组件提供 `ReconcileScanner` 框架 + 调度 + 差异登记。
- 消费方只实现 `ReconcileChecker` SPI：给定 aggregateId，比较 Owner 与 Query，返回差异描述。
- ReconcileScanner 按分片扫描聚合，调用 `ReconcileChecker`，发现差异时通过统一 Registrar 登记 ALL Scope 任务（`source_type=RECONCILE`）。
- Reconcile 不直接修 Query 数据，禁止形成第二套核对专用写库逻辑--差异修复必须走正常 Worker 的 SnapshotLoader + QueryWriter 路径（V3 14.1 节）。

### 9.2 覆盖范围

Reconcile 至少覆盖（V3 14.2 节）：

1. Owner 存在但 Query 不存在或尚未就绪。
2. Query 记录的 Owner Version 高于或低于合理范围。
3. Query Projection Watermark 长时间落后于 Task Revision（积压超阈值）。
4. Query 行数、摘要或必要 Scope 水位与 Owner 不一致。
5. Canal 中断超过阈值、位点失效或死信堆积后的受影响聚合。
6. 存量直接双写（履约发货单事务内双写）拆除前后的差异清理。
7. 从 event-bus 投影路径迁移到 CDC 路径期间的差异收敛。

### 9.3 调度与执行分工

- Reconcile 扫描由 `ProjectionTrigger` 驱动（外部调度 triggerCode 或本地调度），频率远低于正常 Worker 扫描（V3 14.3 节）。
- Reconcile 发现的差异通过正常 Worker、SnapshotLoader 和 QueryWriter 修复，与 CDC 发现的变更走同一条执行路径，不绕过 CAS 校验。
- 一表多投影下，Reconcile 按投影独立扫描：`ORDER_FORWARD_QUERY` 的差异不触发 `SUPPLIER_DIRECT_ORDER_QUERY` 的扫描，除非两个投影共享的源表都发现了差异。

## 10. 代次重建

代次重建（Generation Rebuild）用于大集合读表的批量重建。当一个聚合的 Query 数据集很大（如行级宽表数万行），逐行 CAS 更新代价高且长事务风险大，代次重建在不可见 Generation 中整体构建新数据集，完成后短事务切换可见代次。

### 10.1 Generation 通用原语

- `Generation` 是 Query 数据集的可见代次标识。
- 大集合重建时在不可见 Generation 中构建，完成后短事务切换可见代次（V3 15.1 节）。
- 旧 Generation 不得在构建完成前暴露；切换前 Query 始终读旧 Generation。
- OMS 现有 `oms_order_flow_ledger` 的 `active_generation`/`building_generation`（`ACTIVE`/`REBUILDING`/`REBUILT`）是这一原语的参考实现。

### 10.2 RebuildStrategy SPI

| SPI 方法 | 语义 |
| --- | --- |
| `prepareGeneration` | 创建新不可见 Generation |
| `buildInto` | 向不可见 Generation 写入重建数据 |
| `switchGeneration` | 原子切换可见代次（校验当前 Watermark） |
| `abortGeneration` | 废弃不可见 Generation |
| `resumeGeneration` | 续建中断的不可见 Generation |

消费方按需实现 `RebuildStrategy`，组件提供调度和并发保护。OMS 可直接复用现有 `OrderFlowRebuildMapper` 的语义作为参考（V3 15.2 节）。

### 10.3 失败恢复

- 大集合构建中断：保留旧可见 Generation，废弃或续建不可见 Generation（V3 15.3 节）。
- 切换失败：旧 Generation 保持可见，新 Generation 废弃后重试。
- 构建期间新变更：通过正常 Redis 缓冲层登记（不阻塞），构建完成后由正常 Worker 追赶。

### 10.4 与任务领取的交互协议

代次重建不是任务生命周期的一个状态，而是独立的 `RebuildStrategy` 流程。两个流程之间通过 `RebuildInflightProvider` SPI 协调（V3 15.4 节）：

| 职责 | 归属 |
| --- | --- |
| 标记「哪些聚合正在代次重建中」 | `RebuildInflightProvider`（由 `RebuildStrategy` 在重建期间写入标记） |
| 领取任务时排除正在重建的聚合 | `ProjectionTaskStore.claim` 调用 `RebuildInflightProvider.isRebuilding(projectionCode, aggregateId)` 过滤 |
| 重建期间新变更的登记 | 正常通过 Registrar 登记到 Redis 缓冲层，不阻塞 |
| 重建完成后的追赶 | 释放 `RebuildInflightProvider` 标记，正常 Worker 领取积压任务并追赶 |

`RebuildInflightProvider` 是只读查询接口，不修改任务状态，不修改 Generation 数据。实现可以是独立的标记表、Redis 键或 Generation 控制表中的状态字段。设计约束：`claim` 只通过 `RebuildInflightProvider` 查询排除条件，不直接查询 Generation 控制表，保持 `ProjectionTaskStore` 与重建机制解耦；标记泄漏会导致受影响聚合永久不领取，必须配套标记过期与告警。

## 11. 失败恢复与冷启动

### 11.1 失败恢复矩阵

CDC 投影框架的失败恢复遵循「不丢失、可重放、最终一致」原则。各故障场景的恢复策略（V3 17 章）：

| 故障 | 恢复原则 |
| --- | --- |
| Canal Server 宕机 | HA 切换，从持久化位点继续；超过 Binlog 保留窗口则告警并启动 Reconcile |
| Canal 投递 MQ 失败 | 位点不推进，恢复后自然追赶 |
| 消费端登记后未确认消息 | 消息重投，幂等拦截 |
| 路由映射失败 | 死信 + 告警 + 该聚合 ALL Scope 补登记 |
| Worker 宕机 | 租约到期后由 `claimed-gc-cron` 保底扫描回收（CLAIMED→PENDING 重新入 queue），其他实例重新领取 |
| Worker 读取期间任务被合并 | 丢弃候选或完成当前安全写入后保持任务待处理（Redis Lua complete 返回 REVISION_STALE 自动重新入队），不清除新 Scope |
| Query 写入成功但任务完成失败 | 重放相同或更高 Revision，依靠 Query CAS 幂等处理；Redis 缓冲层任务由租约过期回收重新入队 |
| 本地唤醒信号丢失 | 周期扫描发现 Redis `queue` ZSet 中已提交任务 |
| Writer 版本切换 | 推进 Writer Epoch，旧 Worker 写入被拒绝 |
| 大集合构建中断 | 保留旧可见 Generation，废弃或续建不可见 Generation |
| 人工修复 | 重新登记任务，不直接修改 Query 业务数据 |
| 路由映射表自身变更发布 | 先扩订阅白名单再发布映射，避免窗口期漏登记 |
| SnapshotLoader 返回 DependencyUnresolved | 从 CLAIMED 退回 RETRY_WAIT，退避后重试 |
| starter 版本升级 | Redis 缓冲层 Key 命名空间通过 `cdc.projection.redis.namespace` 切换，旧 namespace 数据由 Reconcile 兜底迁移；无 DDL 迁移需求；SPI 向后兼容，deprecate 不 break |

### 11.2 冷启动位点策略

新部署 Canal 实例时的初始位点策略（V3 13.4 节）：

1. **从当前位点开始消费**，不回放历史 Binlog。Canal 首次连接时记录当前 Binlog 位置作为起点，之后的变更正常走 CDC 链路。
2. **存量数据由 Backfill 入口负责**，不由 Canal 回放历史 Binlog。回放历史 Binlog 在保留窗口不足时会失败，且无法保证事务边界与当前路由映射兼容。
3. 冷启动后立即触发一次 Reconcile 全量核对，确认 Backfill 数据与 CDC 增量衔接无遗漏。
4. Canal 实例重建或迁移时，从上一次持久化的位点继续，不从当前位点重新开始--除非位点已失效（超出 Binlog 保留窗口），此时按冷启动处理并触发 Backfill + Reconcile。

## 12. 缓冲层存储设计（纯 Redis，无 MySQL 表）

### 12.1 设计前提

V3 第 9.3 节要求的「通用投影任务存储」，在本方案里**完全由 Redis 缓冲层承担，不落任何 MySQL 表**（Key 结构与 Lua 语义详见第 6 章）。设计前提：

1. **以聚合为任务维度**：唯一键语义 `(tenant_id, projection_code, aggregate_id)` 直接编码进 Redis Key 命名空间 `cdc:projection:task:{projection_code}:{tenant_id}:{aggregate_id}`，Key 唯一性即唯一键，无需表约束。
2. **Revision 跨来源统一序**：CDC/REPAIR/RECONCILE/MIGRATION 四种来源推进同一个 Hash 的 `task_revision`，Redis Lua 内单调递增，是乱序/重复/重放安全性的基础（17.4 节正确性核心）。
3. **Revision 是在途语义，不需要持久化**：`task_revision` 唯一用途是 claim→complete 之间的 CAS 比较，任务完成即失效（论证详见 6.1 节）。
4. **组件不引入任何 CDC 专属 MySQL 表**：消费方无需为投影框架建表、跑 DDL 迁移或申请 DDL 权限。

### 12.2 为什么不需要 MySQL 任务/Revision 表

| 曾考虑的持久化诉求 | 实际由谁满足 |
| --- | --- |
| 防「旧写覆盖新写」 | Query 读表侧 Watermark（Owner Version 语义），由 `QueryWriter.casWrite` 在 Query 本地事务里持久推进；与缓冲层 Revision 无关 |
| Redis 重启后不丢数据 | Reconcile 全量核对 Owner 源库与 Query 读表差异并重新登记；缓冲层是可重建的派生状态，不是数据源 |
| Reconcile 历史参照 | Reconcile 比对的是 Owner 源库当前快照与 Query 读表当前值，两侧都是持久数据，不需要中间表参照 |
| 运维查任务历史 | Redis DONE/FAILED/DEAD 记录保留 24h（`done-ttl-seconds` 可调）；更长周期的审计由审计日志承担（13.11 节），不由缓冲层承担 |
| 任务积压量与失败清单 | Redis `queue` ZSet `ZCARD`、`failed` ZSet、`dead` Set，状态端点直接读（13.10 节） |

**结论**：MySQL 表在缓冲层不承担任何不可替代的职责，去掉后同时消除了「Redis 与 MySQL 双写半成功」这一类跨存储一致性问题，也让 starter 装配不再依赖 `DataSource`。

### 12.3 易失性的边界与代价

| 项 | 说明 |
| --- | --- |
| 丢失范围 | Redis 故障时丢失在途任务（PENDING/CLAIMED/RETRY_WAIT）与在途 Revision；已完成写入读表的数据不受影响（在 Query 库持久） |
| 恢复方式 | Reconcile 全量核对重新登记，走与 CDC 完全相同的执行链路（9 章不变） |
| 恢复代价 | 一个 Reconcile 周期的延迟。可通过缩短 Reconcile 周期或在 Redis 故障告警后手动触发一次全量核对压缩窗口 |
| 建议配置 | 生产开 AOF `appendfsync everysec` + 主从，把丢失窗口压到秒级；即使全丢也只是退化为「等一次 Reconcile」，不产生错误数据 |
| 不可接受此代价时 | 消费方可自行实现 `ProjectionTaskStore` 接入持久化存储（SPI 开放），组件不为此提供默认实现 |

### 12.4 Redis 部署与命名空间

| 策略 | 说明 | 适用场景 |
| --- | --- | --- |
| **共享 Redis**（默认） | 与业务共用 Redis 实例，靠 `cdc.projection.redis.namespace` 前缀隔离 | 零额外设施，适合大多数项目 |
| **独立 Redis** | 投影缓冲层独占实例或独立 DB index | 缓冲层流量大，需与业务缓存资源隔离 |

两种部署背后是同一个 `RedisProjectionTaskStore` 实现，配置切换不改消费方代码（V3 9.2 节）。

## 13. 通用组件规范

### 13.1 组件架构总览

组件的设计意图一句话：**组件（core + starter）把「接收行变更 → 合并登记 → 领取执行」这条流水线做成与业务无关的通用引擎，消费方只通过 7 类 SPI 插入自己的投影逻辑**。架构图自上而下四层：

```mermaid
flowchart TB
    subgraph CONSUMER["消费方接入层（业务 SPI 实现，每个投影一份）"]
        SPI1["AggregateIdResolver<br/>行数据→聚合根定位"]
        SPI1b["TenantResolver<br/>行数据→租户标识"]
        SPI2["DirtyScopeResolver<br/>变更列→Scope 位图"]
        SPI3["SnapshotLoader<!--P--><br/>一致快照回读"]
        SPI4["QueryWriter<!--P--><br/>CAS 写读表"]
        SPI5["ReconcileChecker / RebuildStrategy<br/>对账差异 / 大集合代次重建"]
        SPI5b["RebuildInflightProvider<br/>查询正在重建的聚合<br/>供 claim 排除"]
        SPI6["ProjectionDescriptor<br/>源表清单·聚合键·读表·唯一键"]
        SPI7["DataSourceResolver / QueryDataSourceResolver<br/>业务数据源 / Query 数据源"]
        SPI8["ProjectionShardStrategy<br/>聚合→分片(NoShard/HashByAggregate)"]
    end

    subgraph CORE["组件核心层 cdc-projection-core"]
        direction LR
        D1["CdcSource<br/>Canal→MQ 传输抽象<br/>默认: CanalRocketMq"]
        D2["CDC 消费者<br/>消费组·幂等去重·死信"]
        D3["路由 fan-out 引擎<br/>表→投影集合分发<br/>调 SPI1/SPI1b/SPI2/SPI6"]
        D3b["分片策略<br/>聚合→分片<br/>调 ProjectionShardStrategy"]
        D4["Registrar 合并登记<br/>取大版本·或 Scope<br/>Revision+1"]
        D5["ProjectionTaskStore<br/>Redis 缓冲层 Hash/ZSet/Lua<br/>默认: RedisProjectionTaskStore"]
        D6["Worker Runtime<br/>领取·回读编排·完成任务"]
        D7["ReconcileScanner<br/>周期对账·差异登记"]
        D8["Rebuild 调度<br/>代次重建并发保护"]
        D9["指标·状态端点·健康检查"]
        D10["ProjectionTrigger<br/>唤醒机制(事件+调度)"]
    end

    subgraph STARTER["装配层 cdc-projection-starter"]
        S1["自动装配 MQ 监听器<br/>属性配置(cdc.projection.*)"]
        S2["调度触发入口集成<br/>Redis 缓冲层装配（无 DDL）"]
    end

    subgraph INFRA["基础设施层（运维/库）"]
        A1["源库 PolarDB<br/>Binlog ROW+FULL"]
        A2["Canal Server<br/>运行位点·攒批投递"]
        A3["MQ RocketMQ<br/>flatMessage 通道"]
        A4R["Redis 缓冲层<br/>task Hash + queue ZSet + claimed Hash<br/>（唯一任务状态存储）"]
        A5["Query schema 读表<br/>oms_order_forward_query 等"]
    end

    A1 -->|Binlog| A2
    A2 -->|行变更流| A3
    A3 -->|消费| D2
    D1 -.->|传输实现| D2
    D2 -->|去重后| D3
    D3 -->|fan-out 逐目标| D3b
    D3 -.->|调 SPI| SPI1
    D3 -.->|调 SPI| SPI1b
    D3 -.->|调 SPI| SPI2
    D3 -.->|读 SPI| SPI6
    D3b -.->|调 SPI| SPI8
    D3b -->|分片后| D4
    D4 -->|登记任务| A4R
    D4 -.->|唤醒| D10
    D10 --> D6
    D6 -->|租约 CAS 领取| A4R
    D5 -.->|查询重建中聚合| SPI5b
    D6 -.->|调 SPI 回读| SPI3
    SPI3 -.->|一致读| A1
    D6 -.->|调 SPI 写读表| SPI4
    SPI4 -->|CAS 写| A5
    D6 -.->|调 SPI| SPI7
    D6 -->|complete 置 DONE| A4R
    D7 -.->|调 SPI 对账| SPI5
    D7 -->|差异登记| D4
    D8 -.->|调 SPI 重建| SPI5
    CORE -.->|装配| STARTER
    STARTER -.->|注入| CONSUMER
```

读图要点（设计意图 -> 协作关系 -> 数据流转）：

1. **设计意图**：`core` 只做与业务无关的通用引擎——传输、消费、路由、登记、领取、对账、重建、观测；`starter` 只做装配与配置；全部领域逻辑收敛在消费方 SPI 实现里。组件不得出现任何领域名词（越界红线见 13.4 节）。
2. **协作关系**：
   - 组件 -> 消费方：组件是调用方，消费方 SPI 是被调用方（**反向依赖**，反转控制原则见 13.4 节）。图中虚线箭头即 SPI 调用点：路由引擎调 `AggregateIdResolver`/`DirtyScopeResolver` 完成聚合定位与脏范围判定；Worker 调 `SnapshotLoader` 回读、`QueryWriter` 写读表；ReconcileScanner 调 `ReconcileChecker`；Rebuild 调度调 `RebuildStrategy`。
   - 组件内部自洽：CdcSource -> 消费者 -> 路由 -> Registrar -> Redis 缓冲层 -> Worker 是一条封闭流水线，消费方 SPI 只在 5 个插入点（路由定位+租户识别、脏范围判定、快照回读、写读表、数据源解析）起作用。
   - starter -> core：装配层把 MQ 监听器、调度入口、配置绑定注入 core 的运行时。
3. **数据流转**（与第 3 章十环节对应）：`Binlog → Canal → MQ → 消费端接收(④) → 幂等去重(⑤) → 路由 fan-out(⑥) → 聚合定位(⑦) → 脏范围(⑧) → Registrar 合并登记(⑨) → Redis 缓冲层 → Worker 领取(⑩) → SnapshotLoader 回读 → QueryWriter CAS 写读表 → 任务置 DONE 并推进 Query 水位`。红线是数据主路径（实线），SPI 调用是支路（虚线）——主路径由组件掌控，消费方逻辑不会绕过组件的幂等/合并/CAS 防线。

#### 端到端示例：叫货单状态变更为「已发货」

以履约服务将叫货单 `FL20240813001` 的状态从 `WAIT_SHIP(1)` 改为 `SHIPPED(2)` 为例，展示数据从源库写入到读表可见的完整路径。涉及表：源表 `oms_fulfillment_order`（`oms_fulfillment` schema）、读表 `oms_fulfillment_order_forward_query`（`oms_fulfillment_query` schema）、Redis 缓冲层（`cdc:projection:task:*` + `cdc:projection:queue:*`）。全链路只涉及源库、Redis 与读表三个存储，无 CDC 专属 MySQL 表。聚合键为 `fulfillment_no`，租户键为 `tenant_id`。

```mermaid
sequenceDiagram
    participant BIZ as 履约服务<br/>(业务代码)
    participant SRC as 源库 PolarDB<br/>oms_fulfillment
    participant BINLOG as Canal Server
    participant MQ as RocketMQ
    participant CONSUMER as CDC 消费者<br/>(组件 core)
    participant ROUTER as 路由引擎<br/>(组件 core)
    participant REG as Registrar<br/>(组件 core)
    participant REDIS as Redis 缓冲层<br/>task Hash + queue ZSet
    participant TRIGGER as ProjectionTrigger<br/>(组件 core)
    participant WORKER as Worker Runtime<br/>(组件 core)
    participant SNAP as SnapshotLoader<br/>(消费方 SPI)
    participant WRITER as QueryWriter<br/>(消费方 SPI)
    participant READ as 读表<br/>oms_fulfillment_order_forward_query

    rect rgb(240,248,255)
    Note over BIZ,SRC: ① 业务写入源库
    BIZ->>SRC: UPDATE oms_fulfillment_order<br/>SET status=2, version=version+1<br/>WHERE fulfillment_no='FL20240813001'<br/>AND tenant_id=100 (事务提交)
    end

    rect rgb(255,248,240)
    Note over SRC,MQ: ②③ 发现层：Binlog → Canal → MQ
    SRC->>BINLOG: Binlog ROW+FULL image<br/>old: {status:1, version:5}<br/>new: {status:2, version:6}
    BINLOG->>MQ: flatMessage<br/>tag=oms_fulfillment_order<br/>db=oms_fulfillment
    end

    rect rgb(248,255,248)
    Note over MQ,REDIS: ④⑤⑥⑦⑧⑨ 缓冲层：消费→去重→路由→登记
    MQ->>CONSUMER: 消费消息(batch)
    CONSUMER->>CONSUMER: ⑤ 幂等去重(Inbox)<br/>messageId 已存在→跳过
    CONSUMER->>ROUTER: ⑥ fan-out 分发
    ROUTER->>ROUTER: ⑦ TenantResolver(row)<br/>→ tenant_id=100
    ROUTER->>ROUTER: ⑦ AggregateIdResolver(row)<br/>→ fulfillment_no=FL20240813001
    ROUTER->>ROUTER: ⑧ DirtyScopeResolver(row)<br/>status列变更→SCOPE_HEADER(0b001)
    ROUTER->>ROUTER: 查 ProjectionDescriptor<br/>→ 目标投影=FulfillmentForwardQuery
    ROUTER->>REG: ⑨ 登记任务
    REG->>REDIS: Lua 原子合并登记<br/>HSET task + ZADD queue<br/>(tenant=100, projection=FulfillmentForwardQuery,<br/>aggregate=FL20240813001)<br/>revision: 首次=1, 后续=+1<br/>scope: 合并 OR(0b001)
    REG->>TRIGGER: 唤醒 Worker
    end

    rect rgb(255,240,245)
    Note over REDIS,READ: ⑩ 执行层：领取→回读→写读表
    TRIGGER->>WORKER: 唤醒
    WORKER->>REDIS: Lua 原子领取<br/>ZRANGEBYSCORE + HSET claimed<br/>(lease_token, 排除重建中聚合)
    REDIS-->>WORKER: 返回任务(aggregate=FL20240813001,<br/>revision=6, scope=0b001)
    WORKER->>SNAP: SnapshotLoader.load<br/>(tenant=100, aggregate=FL20240813001)
    SNAP->>SRC: SELECT ... FROM oms_fulfillment_order<br/>WHERE fulfillment_no='FL20240813001'<br/>AND tenant_id=100 (一致读)
    SRC-->>SNAP: 返回聚合快照<br/>(主单+行+ext 完整数据)
    SNAP-->>WORKER: FulfillmentForwardQuery 快照对象
    WORKER->>WRITER: QueryWriter.write<br/>(snapshot, candidateWatermark)
    WRITER->>READ: INSERT ... ON DUPLICATE KEY UPDATE<br/>(幂等覆盖写, CAS 校验:<br/>candidateWatermark >= currentWatermark)
    WRITER-->>WORKER: 写入成功
    WORKER->>REDIS: Lua complete<br/>校验 leaseToken + claimedRevision<br/>置 DONE + 24h TTL
    Note over READ: 读表数据已可见<br/>status=SHIPPED(2), version=6
    end
```

读示例要点：

1. **业务无感知**：履约服务只写源库，不感知 CDC 流水线。读表更新由组件自动完成。
2. **脏范围判定**：`DirtyScopeResolver` 看到 `status` 列从 `1` 变为 `2`，返回 `SCOPE_HEADER`(bit0)。如果只有 `updated_at` 变了且不影响查询，返回 `0b000` 任务不登记。
3. **合并语义**：如果同一聚合在消息批内有多条变更，Registrar 按聚合合并，Scope 取 OR、Revision 只递增一次，Worker 只回读一次最终快照。
4. **幂等覆盖写**：`QueryWriter` 用 `candidateWatermark >= currentWatermark` 做 CAS，旧快照不覆盖新快照，天然幂等。
5. **租约 CAS 领取**：Worker 用 `lease_token` 做 CAS 领取，防止多实例重复执行；`RebuildInflightProvider` 排除正在代次重建的聚合。

### 13.2 模块拆分

沿用「core + starter」两段式拆分（V3 6.1 节）：

| 模块 | 职责 |
| --- | --- |
| `cdc-projection-core` | SPI 定义、默认实现、CAS 协议、Reconcile 框架、指标、健康检查 |
| `cdc-projection-starter` | 自动装配、属性配置、调度触发集成、MQ 监听器装配、DDL 版本化脚本 |

### 13.3 SPI 清单总表

| SPI | 职责 | 谁实现 | 默认实现 |
| --- | --- | --- | --- |
| `CdcSource` | 提供至少一次的行变更流 + 源坐标 | 组件 | CanalRocketMq、CanalKafka、EmbeddedCanalClient |
| `ProjectionDescriptor` | 声明 projectionCode、源表清单、聚合键列、读表、唯一键 | 消费方 | 无（声明式配置） |
| `AggregateIdResolver` | 行变更（含删除前镜像）→ tenantId + aggregateId | 消费方 | 无 |
| `DirtyScopeResolver` | 变更列 → Scope 位图，无法判断返回 ALL | 消费方 | 无 |
| `SnapshotLoader<P>` | aggregateId → 一致快照投影对象 | 消费方 | 无 |
| `QueryWriter<P>` | 快照 + 候选水位 → CAS 写读表 | 消费方 | 无 |
| `ReconcileChecker` | aggregateId → Owner/Query 差异描述 | 消费方 | 无 |
| `ProjectionTaskStore` | Redis 缓冲层 Hash/ZSet/Lua + 租约 CAS + 合并登记 | 组件 | RedisProjectionTaskStore（基于 `StringRedisTemplate` + `CdcProjectionLuaScripts` 自包含脚本） |
| `TenantResolver` | 行变更 → tenantId | 消费方 | SingleTenantConstant、RowColumnTenantResolver |
| `ProjectionShardStrategy` | 聚合 → 分片 | 组件 | NoShard、HashByAggregate |
| `DataSourceResolver` | 投影 → 业务数据源 | 消费方 | SingleDataSource |
| `QueryDataSourceResolver` | 投影 → Query 数据源 | 消费方 | SameAsBusiness |
| `ProjectionTrigger` | 唤醒 Worker 扫描 | 组件 | ExternalSchedulerTrigger |
| `RebuildStrategy<P>` | 大集合代次重建策略 | 消费方 | 无（按需实现） |
| `RebuildInflightProvider` | 查询哪些聚合正在代次重建中，供 claim 排除 | 消费方 | 无（由 RebuildStrategy 实现并写入 Redis Set `cdc:projection:rebuild:inflight:*`） |

### 13.4 反转控制原则与越界红线

- 消费方接入一个新读表只需要：写 `SnapshotLoader` + `QueryWriter` 两个 SPI 实现 + 一份 `ProjectionDescriptor` 声明 + 实现 `AggregateIdResolver` 和 `DirtyScopeResolver`。
- 组件负责：Canal 消费、去重、路由分发、Registrar 合并、Worker 领取与完成、CAS 协议、Reconcile 调度、指标采集。
- **越界红线**：组件不得出现任何领域名词（order、fulfillment、delivery 等）；消费方不得绕过 Registrar 直接操作 Redis 缓冲层或 Query 表（V3 6.3 节）。

### 13.5 自动装配边界

只对以下组合提供 auto-config（V3 6.4 节）：

- 2 种传输：Canal→RocketMQ、嵌入式 Canal Client
- 1 种缓冲层：`RedisProjectionTaskStore`（基于 `StringRedisTemplate`；Lua 脚本由 starter 自包含的 `CdcProjectionLuaScripts` 加载，不按类型注入容器中的脚本 Bean）。分片能力通过 `ProjectionShardStrategy` SPI 独立插拔，不依赖外部槽位/归属服务
- 1 种缓冲层存储：共享 Redis + namespace 前缀隔离
- 1 种分片：NoShard（默认实现，全量领取不分片；另有按聚合哈希的分片实现）

其余组合（Kafka、独立 Redis 实例、Hash 分片）通过 SPI 或配置手动接入，不为罕见组合做自动装配，避免配置矩阵失控。

### 13.6 配置项清单（starter 属性，建议命名）

| 配置项 | 默认值 | 语义 |
| --- | --- | --- |
| `cdc.projection.enabled` | false | 组件总开关，关闭时全部投影不消费不执行 |
| `cdc.projection.{code}.enabled` | true | 逐投影 feature flag，灰度接入和故障暂停用 |
| `cdc.projection.consumer.group` | 应用名 | 消费组名，多实例共享一个组 |
| `cdc.projection.consumer.batch-size` | 100 | 消费批大小 |
| `cdc.projection.registrar.batch-merge` | true | 登记端批内按聚合合并开关 |
| `cdc.projection.worker.batch-size` | 50 | 一次领取任务数（20~100 建议区间） |
| `cdc.projection.worker.lease-seconds` | 60 | 租约时长 |
| `cdc.projection.worker.retry-backoff` | 初始 1s，倍数 2，上限 60s | 指数退避重试策略（具体参数可在属性类微调） |
| `cdc.projection.redis.namespace` | `cdc:projection` | Redis Key 前缀，按系统/环境隔离 |
| `cdc.projection.redis.done-ttl-seconds` | 86400（24h） | DONE 记录在 Redis 的保留时长（运维查历史），过期后自然删除 |
| `cdc.projection.redis.claim-batch-size` | 10 | 单次 claim 批量大小，控制单轮领取任务数 |
| `cdc.projection.redis.claimed-gc-enabled` | true | 租约过期回收开关，关闭后不装配 RedisProjectionLeaseReclaimer |
| `cdc.projection.redis.claimed-gc-cron` | `*/30 * * * * ?` | 租约过期回收扫描频率（CLAIMED→PENDING），claimed-gc-enabled=true 时生效 |
| `cdc.projection.reconcile.cron` | 无（外部调度） | Reconcile 扫描频率 |

以上为建议命名，starter 落地时以实际属性类为准；清单目的是明确「哪些是可配置项、默认值是什么、语义是什么」。

### 13.7 错误码规范（组件级，建议枚举）

组件统一使用 `IExceptionEnum` 风格定义错误码，前缀 `CDC_`，不暴露内部堆栈给调用方：

| 错误码 | 语义 | 处置 |
| --- | --- | --- |
| `CDC_ROUTE_NOT_FOUND` | 消息命中白名单但路由映射缺失 | 死信 + 告警 + 该聚合 ALL Scope 补登记 |
| `CDC_AGGREGATE_RESOLVE_FAILED` | 行数据无法定位聚合根 | 死信 + 告警 + 触发该表 Reconcile |
| `CDC_TASK_CLAIM_CONFLICT` | 租约 CAS 领取冲突（被他人持有） | 结束本次扫描，不重试 |
| `CDC_TASK_LEASE_EXPIRED` | 领取后租约已过期 | 放弃执行，等待重新领取 |
| `CDC_TASK_REVISION_STALE` | 完成时 Revision 已推进 | 保持待处理并再次追赶 |
| `CDC_SNAPSHOT_DIRTY` | 快照读取期间版本变化 | 丢弃候选，重新排队 |
| `CDC_WRITER_EPOCH_REJECT` | Writer Epoch 不匹配 | 不覆盖，结束旧执行 |
| `CDC_WRITER_WATERMARK_REJECT` | 旧 Watermark 写入被拒 | 幂等成功处理，不重试 |
| `CDC_SNAPSHOT_DEPENDENCY` | 上游聚合未就绪（DependencyUnresolved） | 从 CLAIMED 退回 RETRY_WAIT，退避后重试 |
| `CDC_RETRY_EXHAUSTED` | 重试耗尽 | 标记 FAILED，人工介入 |

### 13.8 日志规范（关键日志点）

| 日志点 | 级别 | 内容 |
| --- | --- | --- |
| 登记成功 | DEBUG | projectionCode、aggregateId、revision、sourceType |
| 幂等拦截 | INFO | 消息唯一键 |
| 路由失败 | ERROR | 表名、消息坐标、错误码 |
| 领取成功 | DEBUG | projectionCode、aggregateId、revision、leaseToken、owner |
| 领取冲突 | INFO | projectionCode、aggregateId |
| 快照回读 | DEBUG | projectionCode、aggregateId、读表行数 |
| CAS 拒绝 | WARN | projectionCode、aggregateId、拒绝维度（watermark/epoch/version） |
| 任务失败重试 | WARN | projectionCode、aggregateId、attemptCount、错误码、脱敏摘要 |
| FAILED/DEAD | ERROR | 投影、聚合、错误码、脱敏摘要 |

### 13.9 指标词表

按租户、ProjectionCode 和 Owner 服务观测，使用 Micrometer tag 约定（V3 16.1 节）：

| 指标 | tag | 目的 |
| --- | --- | --- |
| `cdc.projection.discover.latency` | stage=discover | 业务提交到任务登记耗时 |
| `cdc.projection.visible.latency` | stage=visible | 业务提交到 Query 可见耗时 |
| `cdc.projection.canal.lag` | stage=canal | Canal 运行位点与源库位点差值 |
| `cdc.projection.mq.backlog` | stage=mq | MQ 投递失败与积压 |
| `cdc.projection.consumer.dlq` | stage=consumer | 消费端死信数与路由失败数 |
| `cdc.projection.idempotent.reject` | stage=consumer | 重复消息幂等拦截数 |
| `cdc.projection.register.count` | source_type, projection.code | 单聚合单位时间登记次数（按投影和来源分维） |
| `cdc.projection.revision.watermark.gap` | projection.code | Task Revision 与 Projection Watermark 差值（积压度） |
| `cdc.projection.lease.contention` | projection.code | 租约过期、重领和旧租约 CAS 拒绝次数 |
| `cdc.projection.epoch.reject` | projection.code | Writer Epoch 拒绝次数 |
| `cdc.projection.reconcile.diff` | projection.code | Reconcile 差异数和修复完成率 |

### 13.10 状态端点

组件提供标准 `/internal/projection/status` 端点，暴露：每投影 Task Revision 与 Watermark 差值（积压度，来源 Redis Hash `task_revision` 与 Query 水位）、`queue` ZSet 大小（待领取积压）、`claimed` Hash 大小（在途领取数）、`failed`/`dead` 集合大小、Canal 当前消费位置与延迟、各阶段 P95/P99 延迟。中央 CDC 运维看板统一抓取所有消费方的状态端点（V3 16.2 节）。

### 13.11 版本治理与安全权限

- **starter 版本策略**：`-core` / `-starter` 独立版本号；无 DDL 需版本化（缓冲层纯 Redis）；SPI 接口版本化，废弃方法用 `@Deprecated` 标注并保留至少一个大版本（V3 18.1 节）。Redis 缓冲层 Key 命名空间随版本演进时通过 `cdc.projection.redis.namespace` 配置切换，旧 namespace 数据由 Reconcile 兜底迁移。
- **逐投影开关**：`enabled=false` 灰度接入、故障暂停，启停不重启全量服务（V3 18.2 节）。
- **与存量 event-bus 投影并存**：`ProjectionDescriptor` 声明 `driver = CDC | EVENT_BUS`；迁移期同一读表只有一个驱动 `enabled=true`，切换顺序「先接通 CDC 验证 → 切查询 → 关 event-bus」；迁移期间 `MIGRATION` 来源的补登记由 Reconcile 生成（V3 18.3 节）。
- **安全边界**：每个消费方项目独立 Canal 订阅账号，只有 Binlog 复制权限；投影写入账号只对 Query schema 读表有 INSERT/UPDATE/DELETE；查询账号只对 Query schema SELECT（V3 19 章）。当前 `036_oms_order_query_grant.sql` 只授查询账号 SELECT，投影写入账号与权限模型需单独设计。Redis 访问账号由消费方的 `spring-boot-starter-data-redis` 连接配置提供，组件不另起连接池。
- **审计日志**：Registrar 每次登记记录来源类型、操作者、影响聚合、Scope、Revision、时间戳，与 Redis 缓冲层分离存储（V3 19.3 节）。缓冲层 DONE 记录 24h 后过期，长周期追溯依赖审计日志。

## 14. 落地清单与施工前阻塞

### 14.1 落地清单

| # | 施工项 | 归属 | 依赖 |
| --- | --- | --- | --- |
| 1 | 路由映射表/配置：`源表 → 投影集合`，与订阅白名单同源管理 | 消费方声明，组件读取 | 组件骨架 |
| 2 | 每投影 `ProjectionDescriptor`：源表清单、聚合键列、读表、唯一键 | 消费方 | 1 |
| 3 | 每投影 `AggregateIdResolver`：行数据（含 DELETE 前镜像）→ `(tenant_id, aggregate_id)` | 消费方 | 2 |
| 4 | 每投影 `DirtyScopeResolver`：`changedColumns → Scope 位图` | 消费方 | 2 |
| 5 | Redis 缓冲层：按第 6 章 Key 结构与 Lua 语义实现 `RedisProjectionTaskStore`，Key 命名空间与唯一键语义 `(tenant_id, projection_code, aggregate_id)` 对齐；无建表、无 DDL 权限需求 | 组件（Redis 配置） | 组件骨架 |
| 6 | 每投影 `SnapshotLoader` / `QueryWriter`：一致读 + CAS 写 | 消费方 | 2 |
| 7 | 消费端 fan-out 路由：查路由映射 → 逐目标 Redis Lua 合并登记（单次原子调用） | 组件 | 1，5 |
| 8 | Reconcile 按投影扫描差异并登记修复任务（走 Redis 缓冲层同一登记路径） | 组件框架 + 消费方 Checker | 5，6 |


### 14.2 施工前阻塞（沿用 V3 20.2 节已核实口径）

1. **行级读表缺业务唯一键**：`oms_order_line_forward_query` 等行级读表只有主键 `id`，没有 `order_no + source_line_no` 唯一键，QueryWriter 幂等覆盖写做不了——一表多投影里行投影受影响最重，必须先补。
2. **读表 schema 分裂**：`031` 在 `oms_order` schema 建了一批 query 表，`037` 又在 `oms_order_query` 建同名表，实体指向 `oms_order_query`，`oms_order` 内同名表是死表——路由与写表前必须确认目标 schema，防止接错。
3. **读库写权限未开通**：`036` 授权脚本只给查询账号 SELECT，投影写入账号与权限模型需单独设计；同时需决定 Query 写入走现有单数据源跨 schema 还是独立数据源（对应 `QueryDataSourceResolver` 的 `SeparateQueryDataSource` 实现）。
4. **存量事务内双写**：履约发货单 Repository 在业务事务内直写 Query 表，拆除顺序「先接通 CDC 投影 → 切查询验证 → 删双写」，期间 Reconcile 兜底。
5. **聚合定位字段审计**：每张被订表必须能从行数据（含删除前镜像）定位 `tenant_id + 聚合根`；缺字段的表要么补字段，要么排除出路由映射并纳入 Reconcile 全量核对。一表多投影让这张审计清单的覆盖面加倍（每张源表 × 每个投影）。
6. **调度接入**：新增投影扫描与 Reconcile 的 triggerCode，接入外部调度中台；本仓库已有同机制先例（`PROJECT_ORDER_LEDGER` / `REBUILD_ORDER_LEDGER`），无基础设施障碍。
7. **仓库内无任何 Canal 组件**：Canal Server 是纯新增运维中间件，版本、镜像、配置管理和值班归属需施工前排期。
8. **PolarDB Binlog 兼容性未实测**：ROW 模式、`binlog_row_image=FULL`、GTID、复制账号权限需在 PolarDB 环境实测验证，施工第一硬前提。

### 14.3 与 Backfill 的关系

一表多投影下 Backfill 的衔接仍按 V4 第 7 章执行：**每个投影独立 Backfill**，进入各自的 `(projection_code, aggregate_id)` 任务行；四库可并行，但 Reconcile 全链路核对要等所有相关投影都灌完，否则跨库一致性核对报假差异。

## 15. 设计验收标准

某个 Query 模型只有同时满足以下条件，才算纳入本投影框架（V3 22 章）：

1. 已明确该查询应走 Owner、PolarDB 原生读还是 CQRS Query，且不存在隐式自动回退。
2. 已明确唯一 Owner 聚合，以及所有相关业务表到 AggregateId 和 Dirty Scope 的映射；每张被订阅表已通过聚合定位字段审计（含删除前镜像）。
3. 源库 Binlog 模式、镜像策略、保留窗口和 Canal 订阅账号权限已验证。
4. Canal 订阅白名单与路由映射同源管理，且已排除控制表、Query 表、Outbox/Inbox 表。
5. 消费端登记满足「Redis Lua 合并登记成功后才确认消费」，且具备消息级幂等。
6. CDC、Repair 和 Reconcile 共用 Task Registrar 和单调 Task Revision（Redis Hash 内单调，在途语义）。
7. Worker 只从 Redis 缓冲层 `queue` ZSet 领取任务，并从 Owner 读取一致快照。
8. QueryWriter 是唯一 Query 写入者，能够拒绝旧 Watermark、旧 Owner Version 和旧 Writer Epoch；目标读表具备幂等覆盖写所需的业务唯一键。
9. Worker 完成任务必须校验 Lease Token 和领取时 Task Revision（Redis Lua complete CAS）。
10. 本地唤醒信号任意重复或丢失时，周期扫描仍能从 Redis `queue` ZSet 恢复。
11. Canal 中断、重放、删除行、批量修数、位点失效和 Binlog 窗口不足场景已有明确恢复方案（第 11 章）。
12. Reconcile 能发现并通过正常投影链路修复 Owner/Query 差异（第 9 章）；Redis 缓冲层丢失的任务由 Reconcile 兜底重新登记。
13. 强一致查询和最终一致查询的 API 使用边界已经写入接口契约。
14. Canal 位点停滞一级告警、MQ 积压告警、消费死信告警、Redis `queue` ZSet 积压告警已在监控系统配置并演练。
15. starter 版本、Redis Key 命名空间版本、SPI 版本已纳入版本治理流程；逐投影 feature flag 已验证。
16. 实现代码、DDL、数据源、权限和运行验证均达到上述口径，不能只凭设计文档宣称已落地。

## 16. 待确认的开放问题

1. **fan-out 是否需要行级条件路由**：本文锁定不做。若业务出现「同表同投影、仅特定 `biz_type` 影响读表」，需要在路由层按行数据条件过滤。当前无此需求，未来作为演进项。
2. **局部 Scope 写入是否值得做**：本文首期统一聚合级重建，`dirty_scope` 只服务合并语义和监控。若未来某个读表量大且变更局部（如只改效期扩展），再评估按 Scope 局部更新 + Scope 水位，不改变任务与合并语义。
3. **Writer Epoch 的存储位置**：Query 控制面表结构（水位、Epoch、Generation 控制）需要单独细化设计，本文只给了校验规则未给 DDL。

## 17. 风险评估与改进建议

本章对缓冲层和执行层的已知风险点给出具体改进建议，按优先级排列。所有建议均不改动合并语义（Revision/Scope/version 取大）、Watermark/Epoch CAS、租约防重等正确性核心，仅在执行机制和运维策略层面优化。

### 17.1 风险清单

| # | 风险 | 影响层 | 严重度 |
| --- | --- | --- | --- |
| R1 | （已解决）原方案任务表单点压力：claim 扫描、租约续期、合并 upsert、Reconcile 全部打同一张 MySQL 表。Redis 缓冲层方案下，claim 扫描走 `queue` ZSet 无锁、租约续期走 Hash 字段、合并 upsert 走 Lua 原子、Reconcile 直接比对源库与读表；**缓冲层不再涉及任何 MySQL 表**，无扫描、无租约、无状态机、无双写 | 缓冲 + 执行 | ~~高~~ **已降级** |
| R2 | 延迟 SLA 未量化：「扫描保底」路径的扫描间隔未定义，唤醒信号丢失时最坏延迟不可控 | 执行 | 高 |
| R3 | 批事务原子性与毒消息摘除存在实现张力：「一批一个事务」容易被误解为整批回滚，导致毒消息拖垮整批 | 执行 | 高 |
| R4 | 全量重建对简单投影成本过高：首期统一 `SCOPE_ALL`，1:1 镜像投影也要走头+行+扩展全量回读 | 执行 | 中 |
| R5 | 无优先级区分：CDC 实时变更和 Reconcile/Backfill 在同一队列 FIFO，兜底任务可能挤占实时链路 | 缓冲 + 执行 | 中 |
| R6 | （已解决）原方案任务表无归档策略：DONE 不删行长期膨胀。Redis 缓冲层方案下 DONE 记录设 24h TTL 自然过期，无任何持久表堆积，不再有归档需求 | 缓冲 | ~~中~~ **已降级** |
| R7 | 源库读压力被低估：快照回读 + Worker 扫描 + Reconcile 核对全部打源库，高峰期是隐藏瓶颈 | 执行 | 中 |

### 17.2 具体改进建议

#### R1 任务表单点压力（已被 Redis 缓冲层方案根治）

**问题本质（原方案）**：所有压力汇聚到一张 MySQL 表——领取扫描（`scanReady`）、租约续期（`renewLease`）、合并 upsert（`registerOrUpdate`）、Reconcile 查询，全在同一个存储上。10 万+ 待办、多实例并发 claim 时，`(task_status, next_retry_at, claim_until, id)` 索引是热路径，批量 claim 的 CAS 更新会在同一页面产生行锁竞争。

**Redis 缓冲层方案的根治路径**：

| 压力点 | 原方案（MySQL 任务表） | 现方案（纯 Redis 缓冲层） |
| --- | --- | --- |
| 合并登记 upsert | MySQL 行锁，单实例 1~2 万 QPS 上限 | Redis Hash + Lua 原子，单实例 10 万 QPS 级 |
| claim 扫描 | MySQL `(task_status,next_retry_at,claim_until,id)` 索引热点 + `FOR UPDATE SKIP LOCKED` 行锁 | Redis `ZRANGEBYSCORE queue 0 now` + `ZREM`，无锁；多 Worker 由 `ProjectionShardStrategy` 决定各自领取范围天然分流 |
| 租约续期 | MySQL UPDATE 行 | Redis Hash 字段 HSET，无锁 |
| DONE 归档 | 原需建议 7 定期迁移到归档表 | DONE 自动 24h TTL 过期，无需归档脚本 |
| Reconcile 查询 | 原打任务表 `(task_status,...)` 扫描索引 | Reconcile 直接比对 Owner 源库快照与 Query 读表，不经缓冲层，零额外索引压力 |

**原 R1 改进建议的归属**：

- **原「建议 1：分桶领取」**：现由 `ProjectionShardStrategy` SPI 承担——消费方实现该 SPI（或使用组件内置的按聚合哈希实现）即可让本实例只领取自己负责的聚合，无需在任务表增加 `bucket` 列；Redis Key 命名空间已按 `projection_code` 隔离，分片过滤在应用层完成。
- **原「建议 2：短窗口合并缓冲」**：现由 Redis 缓冲层天然实现，合并登记本身就是 Redis Hash 原子合并（不需要在 Registrar 前再加 LRU Map 或 Redis Stream 缓冲）。Lua 脚本一次 `HSET` 完成取大/按位或/Revision+1，相当于零成本短窗口合并。

R1 风险从「高」降级为「已解决」，原建议 1 与建议 2 不再作为独立改进项施工，其能力已内建在 Redis 缓冲层方案里。

#### R2 延迟 SLA 未量化

**问题本质**：双信号机制（`EventWakeupTrigger` 唤醒 + `ExternalSchedulerTrigger` 周期扫描）里，唤醒信号可丢失，周期扫描是保底。但扫描间隔没有在设计里显式定义，导致「5 秒内读表可见」的目标没有可执行的保障路径。

**建议 3：量化延迟公式并写入 SLA**

定义延迟上界公式：

```text
最坏延迟 = 攒批窗口 + 扫描间隔 + 快照回读耗时 + CAS 写入耗时

示例（假设）：
  攒批窗口 = 200ms（缓冲层短窗口合并）
  扫描间隔 = 1s（ExternalSchedulerTrigger 周期）
  快照回读 = 50ms（单聚合 IN 查询）
  CAS 写入 = 20ms
  ────────────────
  最坏延迟 ≈ 1.3s（正常路径）
  唤醒信号丢失时 ≈ 1s + 0.07s = 1.07s（扫描路径，无攒批）
```

具体建议：
- `cdc.projection.worker.scan-interval`（扫描间隔）从配置读取，默认 1s，上限 5s。
- 唤醒信号丢失后的延迟 = `scan-interval`，把这项写入 SLA 文档。
- 监控 `cdc.projection.visible.latency`（业务提交到读表可见）P95/P99，告警阈值 = SLA 上限 × 1.5。
- 积压超过阈值（如 `revision.watermark.gap > 10000`）触发扩容告警。

#### R3 批事务与毒消息的实现张力

**问题本质**：设计文档里「一批一个事务，要么整批生效要么整体回滚」和「单条毒消息死信单条不废掉整批」存在语义矛盾——如果是整批原子事务，单条失败必然整批回滚。

**建议 4：明确批事务 = 逐条 CAS + 单条摘除 + 其余提交**

在落地文档里把执行层批量写入的语义明确为：

```text
for each aggregate in batch:
    try:
        snapshot = snapshotLoader.load(aggregateId)   // 回读
        writer.casWrite(snapshot, candidate)           // CAS 写读表
        taskStore.complete(leaseToken, revision)       // 任务完成
    except CDC_WRITER_WATERMARK_REJECT:
        // 幂等，任务直接完成
        taskStore.complete(leaseToken, revision)
    except CDC_SNAPSHOT_DIRTY:
        // 快照脏了，释放重新排队
        taskStore.markRetry(task, backoff)
    except CDC_TASK_REVISION_STALE:
        // 又有新变更，保持 PENDING 继续追赶
        taskStore.markRetry(task, 0)
    except Exception as e:
        // 毒消息：摘除，单条进死信，不拖垮整批
        taskStore.markFailed(task, e)
        continue
```

- 这不是「一个事务」的语义，而是「逐条处理、单条容错」。
- `QueryWriter.casWrite` 本身可以是单条事务（读表写 + 水位推进），不需要和整批其他聚合在同一个事务里。
- 如果追求吞吐可以把成功的一批在同一个事务里提交（此时单条失败仍然摘除，其余在一个事务里），但实现复杂度高，首期建议逐条处理，吞吐靠批量回读（IN 查询）已经覆盖。

#### R4 全量重建对简单投影成本过高

**问题本质**：首期统一 `SCOPE_ALL`，每个投影都走「头+行+扩展」全量回读重建。对于 1:1 镜像投影（如支付交易表 `PAYMENT_TRANSACTION_QUERY`，只有一张头表无行无扩展），全量重建的回读成本是多余的一层 IN 查询。

**建议 5：引入「直改模式」（Mirror Mode）作为二期演进**

在 `ProjectionDescriptor` 中声明投影模式：

```java
public enum ProjectionMode {
    REBUILD,    // 聚合级重建（首期默认，宽表/汇总投影）
    MIRROR      // 行级直改（1:1 镜像投影，binlog afterImage 直接 upsert）
}
```

MIRROR 模式的处理路径（绕过 SnapshotLoader）：

```text
Binlog afterImage → fan-out → MIRROR 模式判定 → 直接 upsert 读表 → 推进水位
```

- 适用条件：读表与源表 1:1 映射，读表有业务唯一键（对应阻塞项 1），无跨表汇总。
- 不适用：宽表投影（头+行+扩展拼卡片）、有汇总字段的投影。
- 前置条件：行级读表补业务唯一键（阻塞项 1 必须先解决）。
- 与 REBUILD 模式共存：同一投影内不允许混用，一个投影固定一种模式；不同投影可以各自选择。
- 风险：MIRROR 模式丢失「Worker 永远读源库当前完整快照」的一致性保障——如果 binlog 消息乱序到达（行 B 先于行 A），MIRROR 直改可能短暂写出不一致的中间态。需要在 `ProjectionDescriptor` 里显式声明「允许短暂不一致，由后续消息修正」，且只对无汇总字段的 1:1 投影启用。

#### R5 无优先级区分

**问题本质**：CDC 实时变更、Backfill 全量补录、Reconcile 差异修复在同一个 Redis `queue` ZSet FIFO 排队。当 Reconcile 全量扫描触发大量补登记时，实时链路的任务领取被延迟。

**建议 6：按 `source_type` 分优先级队列**

Redis ZSet 单 score 无法同时承载「可领取时间」与「优先级」两个维度。两个实现选择：

**选择 A（推荐）：双 ZSet 分队列**

按 `source_type` 拆分多个 ZSet，`claim` 时按优先级降序依次扫描：

```text
cdc:projection:queue:{projection_code}:cdc         -- score=next_claim_at, CDC 实时变更
cdc:projection:queue:{projection_code}:repair       -- REPAIR 人工修复
cdc:projection:queue:{projection_code}:reconcile    -- RECONCILE 兜底对账
cdc:projection:queue:{projection_code}:migration    -- MIGRATION 存量迁移
```

| 来源 | 扫描顺序 | 语义 |
| --- | --- | --- |
| `CDC` | 第 1 优先 | 实时变更，最高优先 |
| `REPAIR` | 第 2 优先 | 人工修复 |
| `RECONCILE` | 第 3 优先 | 兜底对账 |
| `MIGRATION` | 第 4 优先 | 存量迁移，最低优先 |

- `claim` Lua 脚本按上述顺序 `ZRANGEBYSCORE`，CDC 队列有任务则先领取 CDC，CDC 空了再扫 REPAIR，依此类推。
- 不改变合并语义：同一 `(projection_code, aggregate_id)` 的 CDC 和 Reconcile 任务在 Redis Hash 里是同一个 Key（命名空间唯一），优先级取最后一次登记的来源——CDC 来源的登记会覆盖 Reconcile 的 priority（Lua 在 `registerOrUpdate` 时按 `source_type` 决定入哪个分队列，CDC 来的入 `:cdc` 队列，旧 Reconcile 队列里的 member 由 `ZREM` 清理）。
- 索引调整：无需新增索引，只是 Redis Key 多了 `:source_type` 后缀。

**选择 B（二期演进）：复合 score**

将 priority 编码进 ZSet score：`score = priority * 1e13 + next_claim_at_ms`，`ZRANGEBYSCORE` 时按 `priority DESC, next_claim_at ASC` 自然排序。实现简单但 score 数值大，需注意 Redis score 是 double 的精度边界。

首期推荐选择 A（双 ZSet 分队列），语义清晰且无需处理浮点精度。

#### R6 任务表无归档策略

**问题本质**：DONE 记录保留是为了维持 Revision 单调（V3 8.2 节），但长期不清理会导致任务表膨胀、索引退化。10 万聚合 × 5 投影 × 每聚合平均修订 50 次 = 500 万行 DONE 记录，半年后可能过亿。

**建议 7：DONE 定期归档 + 分区表**

**已被 Redis 缓冲层方案完全解决，本建议整体不再需要。** 原方案需定期把 `task_status = 'DONE'` 且 `update_time < 7天前` 的行迁移到归档表 `oms_projection_task_archive`，并在膨胀后考虑 RANGE 分区。现方案下 DONE 记录在 Redis Hash 里设 24h TTL 自然过期，缓冲层不存在任何持久表，既无归档脚本需求也无分区需求。超过 24h 的追溯由审计日志承担（13.11 节）。

#### R7 源库读压力被低估

**问题本质**：快照回读（SnapshotLoader）、Worker 扫描（Redis `queue` ZSet 不打源库，但 SnapshotLoader 回读打源库）、Reconcile 全量核对全部打源库。高峰期源库的读连接数和 IOPS 是隐藏瓶颈——源库本身是业务写库，读压力叠加在写压力之上。

**建议 8：SnapshotLoader 走只读副本（若可用）**

- 如果 PolarDB 有只读副本，`DataSourceResolver` 支持返回只读副本数据源，SnapshotLoader 读只读副本而非主库。
- 只读副本的复制延迟（通常 < 100ms）不影响正确性——Worker 读到的是「稍旧但一致」的快照，CAS 写入时水位校验会拒绝旧数据；读到旧快照只是导致一次无效重建，不产生错误。
- 实现：`DataSourceResolver` SPI 返回 `ReadonlyReplicaDataSource`，配置项 `cdc.projection.snapshot.datasource` 控制。
- 若无只读副本，SnapshotLoader 继续走主库，通过限流控制读压力。

**建议 9：Reconcile 限流**

- Reconcile 扫描频率远低于正常 Worker（已有设计），进一步加硬限流：每批扫描间隔 ≥ 10s，每批大小 ≤ 500，总 QPS 上限可配置。
- Reconcile 按聚合分片扫描 Owner 源库（按聚合键范围或 `update_time` 窗口分批），每批之间 sleep，不连续打源库。
- Reconcile 扫描触发的 SnapshotLoader 回读同样走只读副本（建议 8）。
- 监控指标：`cdc.projection.reconcile.scan.qps`、`cdc.projection.snapshot.read.qps`，超过阈值告警。

### 17.3 优先级矩阵

Redis 缓冲层方案已内置解决原 R1（分桶领取 + 短窗口合并）与 R6（DONE 归档），原建议 1、2、7 不再作为独立改进项施工。优先级矩阵更新如下：

| 优先级 | 建议编号 | 改进项 | 改动范围 | 预期收益 |
| --- | --- | --- | --- | --- |
| **已落地（Redis 缓冲层方案内建）** | 建议 1+2 | 分桶领取 + 短窗口合并 | `RedisProjectionTaskStore` + `ProjectionShardStrategy` + Lua | R1 任务表单点压力根治，领取/合并压力降一个数量级以上 |
| **已落地（Redis 缓冲层方案内建）** | 建议 7 | DONE 归档 | Redis Hash 24h TTL 自然过期，缓冲层无持久表 | R6 任务表膨胀根治，无需归档脚本与分区表 |
| **P0（立即做）** | 建议 4 | 明确批事务语义 | 落地文档 | 消除施工歧义 |
| **P1（首期跟做）** | 建议 3 | 量化延迟 SLA | 文档 + 监控 | 延迟可预测、可告警 |
| **P1** | 建议 8 | SnapshotLoader 走只读副本 | SPI 实现 + 配置 | 源库读压力分离 |
| **P2（二期演进）** | 建议 5 | 直改模式（Mirror） | SPI + 路由 | 简单投影成本降低一个数量级 |
| **P2** | 建议 6 | 优先级队列 | Redis `queue` ZSet 多 score 段 + claim 逻辑 | 实时链路不受兜底任务挤压 |
| **P2** | 建议 9 | Reconcile 限流 | ReconcileScanner | 源库读压力可控 |

### 17.4 不应改动的项

以下设计点是正确性核心，任何「更简单」或「更高效」的替代都会在此处漏数据，明确不动：

| 设计点 | 不动的原因 |
| --- | --- |
| 合并语义（Revision +1、Scope 按位或、version 取大） | 乱序/重复/重放安全性的基础 |
| Watermark CAS 校验 | 防「旧数据覆盖新数据」的唯一防线 |
| Epoch 校验 | 防「旧版本程序写入新库」 |
| Worker 永远读源库当前完整快照 | 不依赖 binlog afterImage 拼卡片，是正确性的根本假设 |
| Reconcile 走统一 Worker 链路修复 | 不形成第二套写库逻辑 |
| 跨库投影各自独立（不跨库拼装） | 现有四库分工的工程现实，跨库一致性靠 Reconcile 发现不靠 CDC 保证 |
| 唯一键语义 `(tenant_id, projection_code, aggregate_id)` 编码进 Redis Key 命名空间 | 唯一性不成立则合并退化为多个 Key，Revision 单调性与合并语义同时破裂 |