# CDC 投影增量变更数据流转图

> 本文追踪一条 binlog 行变更从源库提交到读表生效的完整增量链路，反映当前 BASE/SUPPORT 源角色模型。
> 增量是默认路径；全量回溯只在快照未命中或显式退化时介入，文中以「③ 全量」标注。

## 1. 端到端总览

```text
源库事务提交
  → binlog 行变更 (MQ: CdcRowChangeEvent)
  → CdcProjectionMqListener.onMessage
        ├─ CdcRouteEngine.route
        │     └─ ProjectionGraph.sourceIndex() 按"变更源表名"命中 SourceHit(目标节点, 源绑定)
        │
        └─ ProjectionRegistrar.registerOrUpdate
              ├─ DirtyScopeResolver.resolveDirtyScope → SCOPE_BASE / SCOPE_CHILD / SCOPE_SUPPORT
              ├─ RedisProjectionTaskStore.registerOrUpdate
              │     版本取大 · 脏范围按位或 · revision 自增 · 状态置 PENDING
              ├─ CdcEventHolder.put            ← 进程内零延迟增量上下文
              ├─ SnapshotEventStore.putContext ← notify.enabled=true 时写 Redis，供跨实例恢复
              └─ ProjectionNotifier.notifyReady + triggerScan（即时唤醒信号，允许丢失）

ProjectionWorker.processOnce
      ├─ claim：PENDING / 到期 RETRY_WAIT → CLAIMED + leaseToken + claimUntil（租约按 leaseSeconds/2 续期）
      │
      ├─ IncrementalAggregateJdbcLoader.load(tenantId, aggregateId)
      │     ├─ ① CdcEventHolder.get                 进程内命中 → 直接构建增量
      │     ├─ ② SnapshotEventStore.getContext      跨实例 Redis 命中 → 构建增量
      │     ├─ ③ 均未命中 → AggregateJdbcSnapshotLoader 全量回溯（REPEATABLE_READ 只读 + version 复核）
      │     └─ DefaultIncrementalRouter：按 角色 × 层级 × 是否删除 决定每个命中目标的动作
      │
      ├─ AggregateJdbcQueryWriter.write             查询库单事务提交全部目标 + 推进水位三元组
      │
      └─ complete / markRetry / markTechnicalRetry / markDead，并清理两级事件上下文
```

## 2. 一条 UPDATE 事件的完整时序

示例：`oms_fulfillment_order`（投影 `fulfillment-forward-query` 的 BASE 源）的 `status` 从 1 改为 2。

```mermaid
sequenceDiagram
    autonumber
    participant S as 源库
    participant MQ as MQ(CdcRowChangeEvent)
    participant L as MqListener
    participant G as Registrar
    participant T as TaskStore(Redis)
    participant H as CdcEventHolder
    participant RS as SnapshotEventStore(Redis)
    participant N as Notifier
    participant W as Worker
    participant LD as IncrementalLoader
    participant WR as QueryWriter
    participant Q as 查询库

    S->>MQ: 事务提交, binlog afterImage(status=2, version+1)
    MQ->>L: onMessage
    L->>L: route 命中 BASE 绑定
    L->>G: registerOrUpdate
    G->>T: 合并任务(PENDING, revision+1, dirtyScope=SCOPE_BASE)
    L->>H: put(afterImage)
    L->>RS: putContext(notify.enabled=true)
    L->>N: notifyReady + triggerScan
    N-->>W: 唤醒(丢失时由周期扫描兜底)
    W->>T: claim → CLAIMED + leaseToken
    W->>LD: load(tenantId, fulfillmentNo)
    LD->>H: get 命中
    LD->>LD: router.route → [UPSERT_ROOT]
    LD-->>W: SnapshotNode(含 __delta__ 行标记)
    W->>WR: write(candidateVersion, revision, epoch)
    WR->>Q: 单写事务: FOR UPDATE 读水位 → CAS 判定 → upsert 根行 → 推进水位三元组
    WR-->>W: applied / idempotent / staleRejected
    W->>T: complete(taskId, leaseToken, claimedRevision)
    W->>H: 清理进程内上下文
    W->>RS: 清理 Redis 快照上下文
```

## 3. 登记阶段：任务事实如何合并

同一聚合的多次变更在领取前只保留一个任务事实：

| 维度 | 合并规则 | 目的 |
| --- | --- | --- |
| requestedVersion | 取大 | 只关心最新数据形态 |
| dirtyScope | 按位或（BASE/CHILD/SUPPORT） | 记录影响面，供监控与合并判断 |
| taskRevision | 自增 | 让旧 Worker 的完成写入失效 |
| taskStatus | 置 PENDING | 重新进入可领取状态 |

登记成功不依赖通知与快照：通知只提速，快照只提供增量上下文，两者丢失都不影响任务事实。

## 4. 快照上下文三级查找

`IncrementalAggregateJdbcLoader.load` 按顺序尝试：

| 级别 | 来源 | 适用场景 | 未命中行为 |
| --- | --- | --- | --- |
| ① | `CdcEventHolder`（进程内） | 登记与领取在同一实例 | 进入 ② |
| ② | `SnapshotEventStore`（Redis） | 跨实例领取（notify.enabled=true） | 进入 ③ |
| ③ | `AggregateJdbcSnapshotLoader` 全量回溯 | 快照过期、缺失或不完整 | ——（本身就是兜底） |

③ 在源库只读 `REPEATABLE_READ` 事务中递归加载整棵 target/childTarget 树并做 version 复核，
读期间版本漂移则返回依赖未就绪，由 Worker 退避重试。**任何一级失败都正确，只是慢。**

## 5. 路由动作表（DefaultIncrementalRouter）

| 角色 | 层级 | INSERT / UPDATE | DELETE |
| --- | --- | --- | --- |
| BASE | 根 target | `UPSERT_ROOT` | `DELETE_ROW`（删根行，子树随写路径处理） |
| BASE | childTarget | `UPSERT_CHILD_ROW` | `DELETE_ROW`（删对应子行） |
| SUPPORT | 根 target | `MERGE_SUPPORT_ROOT` | `DEGRADE_FULL` |
| SUPPORT | childTarget | `MERGE_SUPPORT_CHILD` | `DEGRADE_FULL` |

- 变更表未出现在任何源绑定中 → 返回空清单，调用方按需退化全量。
- SUPPORT 删除选择退化全量而非增量清列：全量查询天然不含已删除 support 的列，缺失列自然置空，语义无歧义。
- 自定义 `IncrementalRouter` Bean 可整体替换该表逻辑（支持 IGNORE 与 DEGRADE_FULL）。

## 6. 写入阶段：查询库单事务 CAS 提交

`AggregateJdbcQueryWriter.write` 的分支选择：

```text
snapshot 无头表数据          → writeIncremental：仅子表 delta + 推进水位
snapshot 含 __delta__/__delete__ 行标记 → writeMixedIncremental：
      子表单行 upsert/delete + 头表全量列写入 + 汇总字段重算
其余（全量快照）             → 子表三路合并（旧有新无 → DELETE）→ 头表写入 → 重算汇总
```

关键约束：

- **行级标记必须走单行路径**：三路合并按"旧有新无即删除"工作，会把快照未携带的兄弟行误删；
  因此增量单行动作通过 `__delta__` / `__delete__` 标记显式区分。
- **水位三元组 CAS**：按 `(writer_epoch, revision)` 字典序比较——相同为幂等重放（idempotent），
  更旧被拒绝（staleRejected），只有更新才 applied。
- **头表与全部子目标、水位推进在同一个查询库事务**中提交，要么整树一致要么整体重试。

## 7. 完成与失败路径

```text
write 结果
  ├─ applied / idempotent / staleRejected
  │     └─ complete(taskId, leaseToken, claimedRevision) → DONE，清理两级上下文，记录 completed 指标
  │
  └─ DEPENDENCY_UNRESOLVED / 技术异常
        ├─ 依赖未就绪 → RETRY_WAIT（dependency-backoff-seconds 后可重新 claim）
        ├─ 技术失败   → markTechnicalRetry → RETRY_WAIT，超过 retry-max-attempts → FAILED
        └─ 技术失败累计超过 dead-letter-threshold → DEAD（死信，等待人工处理）

租约保护：Worker 崩溃后 claimUntil 过期，任务被回收重新进入扫描；
complete 必须同时校验 leaseToken 与 claimedRevision，防止旧 Worker 覆盖新登记。
```

## 8. 正确性边界

| 环节 | 允许失败 | 兜底机制 |
| --- | --- | --- |
| 即时唤醒通知 | 是 | ScheduledProjectionTrigger 周期扫描 |
| 跨实例快照（Redis 写入/读取） | 是 | 退化为 ③ 全量回溯 |
| 进程内上下文 | 是（同上） | 同上 |
| 写入冲突 | 正常现象 | 水位 CAS 幂等/拒绝，任务按结果收口 |
| SUPPORT 源删除 | —— | DEGRADE_FULL 全量重算，缺失补列自然置空 |

一句话总结：**任务事实只在 Redis 任务存储与查询库水位中，其余一切（通知、快照、进程内上下文）
都是可丢失的加速件；任何组件失败的最坏结果是这次变更多做一次全量回溯，而不是数据错误。**
