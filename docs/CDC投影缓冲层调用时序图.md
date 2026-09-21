# CDC 投影缓冲层调用时序图

> 面向使用 `cdc-projection-starter` 的消费方。投影定义方式见《CDC投影框架接入指南 V2》。

## 1. 全景图

```mermaid
flowchart LR
    DB[(源库)] -->|binlog| MQ[MQ: CdcRowChangeEvent]
    MQ --> Listener[CdcProjectionMqListener]
    Listener --> Route[CdcRouteEngine]
    Route --> Registrar[ProjectionRegistrar]
    Registrar -->|可靠任务| Task[(RedisProjectionTaskStore)]
    Registrar -->|本地快照| Local[CdcEventHolder]
    Registrar -->|跨实例快照| Snapshot[(RedisSnapshotEventStore)]
    Registrar -->|唤醒信号| Notify[RedisProjectionNotifier]
    Notify --> NotifyListener[RedisNotifyListener]
    NotifyListener --> Worker[ProjectionWorker]
    Task -->|claim / lease| Worker
    Worker --> Loader[IncrementalAggregateJdbcLoader]
    Local --> Loader
    Snapshot --> Loader
    Loader -->|未命中回退| Full[AggregateJdbcSnapshotLoader]
    Full --> DB
    Loader --> Writer[AggregateJdbcQueryWriter]
    Writer --> Query[(查询库读表)]
    Writer -->|complete / retry| Task
```

任务存储保存可靠状态，快照存储保存增量上下文，通知只负责加快唤醒。通知或快照丢失不会改变任务事实，周期扫描和源库回溯会补偿。

## 2. 单条 CDC 事件时序

```mermaid
sequenceDiagram
    participant S as 源库
    participant M as MQ
    participant L as CdcProjectionMqListener
    participant R as CdcRouteEngine
    participant G as ProjectionRegistrar
    participant T as RedisProjectionTaskStore
    participant W as ProjectionWorker
    participant Q as 查询库

    S->>M: binlog 行变更
    M->>L: CdcRowChangeEvent
    L->>R: route(event)
    R-->>G: 一个或多个 ProjectionRegister
    G->>T: registerOrUpdate
    G->>G: 保存事件上下文并发送唤醒信号
    W->>T: claim(projectionCode, leaseToken)
    W->>W: 本地快照，Redis 快照，或源库全量回溯
    W->>Q: CAS 写根目标与子目标树
    alt 成功、幂等或旧水位拒绝
        W->>T: complete
    else 依赖未就绪或技术失败
        W->>T: markRetry / markTechnicalRetry
    end
```

## 3. Redis 任务状态机

```mermaid
stateDiagram-v2
    [*] --> PENDING: registerOrUpdate
    PENDING --> CLAIMED: claim 成功
    RETRY_WAIT --> CLAIMED: nextRetryAt <= now
    CLAIMED --> DONE: complete
    CLAIMED --> RETRY_WAIT: 依赖未就绪或技术失败
    CLAIMED --> FAILED: 技术失败达到阈值
    CLAIMED --> DEAD: 不可恢复或死信
    CLAIMED --> PENDING: lease 到期后 reclaim
    RETRY_WAIT --> PENDING: 新事件登记
    DONE --> PENDING: 新事件登记
```

`taskRevision` 用于避免旧 Worker 完成已被新事件更新的任务。`complete` 同时校验 lease token 与领取时的 revision。

## 4. 同实例与跨实例差异

| 场景 | 数据来源 | 结果 |
| --- | --- | --- |
| 同实例 | `CdcEventHolder` | 直接构建增量快照。 |
| 跨实例且快照存在 | `RedisSnapshotEventStore` | 恢复源表、变更类型和 afterImage。 |
| 快照不存在或已过期 | 源库一致读 | 回退全量回溯，正确性不受影响。 |

## 5. 独立读模型与 child 子表

```mermaid
flowchart TB
    Event[同一源表 CDC 事件] --> Route[CdcRouteEngine]
    Route --> DefinitionA[ProjectionDefinition: order-query]
    Route --> DefinitionB[ProjectionDefinition: order-summary]
    DefinitionA --> TaskA[(Task: order-query)]
    DefinitionB --> TaskB[(Task: order-summary)]
    TaskA --> WorkerA[Worker A]
    TaskB --> WorkerB[Worker B]

    Root[order-query 根 target] --> Child1[child: order-item-query]
    Child1 --> Child2[child: order-item-detail-query]
    TaskA --> OneTx[一次快照与一个查询库事务]
    OneTx --> Root
    OneTx --> Child1
    OneTx --> Child2
```

一个 `ProjectionDefinition` 只有一个根 `target(...)`，因此只代表一个独立读模型。不同读模型注册为不同 Bean，每个使用独立 `projectionCode`，有各自的 Worker 和 Redis 任务维度。

`child(...)` 只扩展根读模型内部的目标树。它不生成独立任务、不生成独立 Worker，也不形成新的投影编码。根目标和子目标由同一次快照加载和同一个查询库事务完成写入。

## 6. 子表写入为何不会破坏根表

子目标事件可以只更新对应子行并推进根水位，不覆盖根表业务列。根源事件或全量回溯会加载完整树，再以 CAS 和子表 diff/upsert/delete 写入。子读表的业务唯一键必须与 `uniqueKeyColumns(...)` 和实际唯一约束一致。
