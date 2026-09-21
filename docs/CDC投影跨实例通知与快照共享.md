# CDC 投影跨实例通知与 MIRROR 快照共享

> 适用版本：`cdc-projection` 0.1.0-SNAPSHOT 及以后。
> 本文描述 `mode=mirror` 投影在多实例部署下的跨实例通知与快照共享机制。

## 1. 背景与目标

CDC 投影框架的任务真相源是 Redis ZSet（待领取队列）+ Hash（任务详情），配合每实例 1s 周期保底扫描。单实例下，登记任务后通过本进程 `Semaphore` 立即唤醒 Worker，延迟在毫秒级。

多实例部署时存在两个问题：

1. **通知不跨实例**：实例 A 收到 binlog 并登记任务后，只有 A 的 Worker 被 `Semaphore` 唤醒。B、C 实例要等下一次 1s 周期扫描才能领到任务，平摊唤醒延迟约 500ms~1s。
2. **MIRROR afterImage 不跨实例**：`mode=mirror` 依赖 binlog 的 afterImage 直写读表。afterImage 原本只存在登记进程的 `ThreadLocal`（`CdcEventHolder`）里。若任务被 B 实例 claim 走，B 拿不到 afterImage，只能回源库 `SELECT`，增加一次源库读且在 READ_COMMITTED 下可能读到比 binlog 更新的版本（破坏 MIRROR "写 binlog 镜像" 语义）。

本机制解决这两个问题：

- 登记成功后向 Redis List `notify:{projection}` LPUSH 一条信号，任意实例 BLPOP 到即立即触发扫描。
- 登记成功后把 afterImage 写入 Redis Hash `snapshot:{projection}:{tenant}:{aggregateId}`，claim 到任务的实例优先读它，miss 时降级回源。

## 2. 启用方式

默认 **关闭**，保持单实例/无 Redis 协调环境的旧行为。开启：

```yaml
lsym:
  cdc:
    projection:
      notify:
        enabled: true
        # 以下可选
        snapshot-ttl-seconds: 300        # MIRROR 快照 TTL，默认 300
        listener-retry-backoff-millis: 1000  # BLPOP 异常重试间隔，默认 1000
```

开启需满足：

- 容器中存在 `StringRedisTemplate` Bean（starter 已传递依赖 spring-data-redis）。
- 至少装配了一个 `ProjectionTrigger` Bean（Worker 生命周期 `CdcProjectionWorkerLifecycle` 会提供）。监听器在 `SmartInitializingSingleton` 阶段从 `ProjectionRouteRegistry` 枚举全部投影编码，每个投影启动一个守护线程 BLPOP。

未满足任一条件时：

- 无 `StringRedisTemplate`：`SnapshotEventStore`/`ProjectionNotifier` 降级为 `NOOP`，监听器不启动，打 WARN 日志，不影响启动。
- 无 `ProjectionTrigger`：监听器 Bean 不创建（`@ConditionalOnBean`），登记主链路不受影响。

## 3. 组件与契约

### 3.1 新增 SPI（core 模块）

| SPI | 方法 | 职责 |
|---|---|---|
| `ProjectionNotifier` | `notifyReady(projectionCode, tenantId, aggregateId)` | 登记成功后发布"有新任务"信号 |
| `SnapshotEventStore` | `put/get/remove(projectionCode, tenantId, aggregateId, afterImage)` | MIRROR afterImage 跨实例存取 |

两者都提供 `NOOP` 空实现，未开启功能时由 `ProjectionRegistrar` 旧构造器或自动装配注入，保证既有调用方二进制兼容。

### 3.2 Redis 实现（starter 模块）

| 组件 | Key/操作 | 说明 |
|---|---|---|
| `RedisProjectionNotifier` | `LPUSH notify:{projection}`，member=`{tenant}:{aggregateId}` | 发信号。失败仅 WARN，周期扫描兜底。 |
| `RedisSnapshotEventStore` | Hash `snapshot:{projection}:{tenant}:{aggregateId}` | `put`：DEL + HSET + EXPIRE 整体替换；`get`：HGETALL；`remove`：DEL。值用 `String.valueOf` 字符串化，Loader 经目标列类型 coerce 还原。 |
| `RedisNotifyListener` | 每投影一线程 `BLPOP notify:{projection}` 5s | 收到 member 调 `trigger.triggerScan(projectionCode)`。Redis 异常按 backoff 重试。 |
| `RedisNotificationLifecycle` | `SmartInitializingSingleton` + `AutoCloseable` | 容器单例就绪后启动监听，关闭时中断线程。 |

### 3.3 Registrar 接入顺序

`ProjectionRegistrar.register()` 对每条命中的投影，登记成功后按序执行：

1. `taskStore.registerOrUpdate(register)` —— ZSet/Hash 合并登记（真相源，失败则后续都不执行）。
2. `cacheAfterImage`：写进程内 `CdcEventHolder`（同实例零延迟）+ 写 `SnapshotEventStore`（跨实例）。`snapshotStore.put` 抛异常被 Registrar 层 try-catch 兜底，不影响登记结果。
3. `notifier.notifyReady(...)` —— LPUSH 跨实例信号。
4. 批次结束后对本批次成功的投影去重，调 `trigger.triggerScan(...)` —— 本进程 Semaphore 快路径。

`DELETE` 事件或 `afterImage` 为空时跳过 snapshot 写入（没有可镜像的列），但仍发通知、仍触发扫描，保证墓碑/删除事件能传播。

### 3.4 Loader 读取顺序

`MirrorJdbcSnapshotLoader.load()` 三级查找：

1. `CdcEventHolder.get` —— 进程内 ThreadLocal，同实例登记并 claim 到的快路径，零序列化开销。
2. `snapshotStore.get` —— Redis Hash，跨实例 claim 到任务时命中。
3. `fallbackLoader.load` —— 源库 `SELECT ... FOR UPDATE`（REPEATABLE_READ 只读事务）。快照过期/被清理/Redis 不可用时降级。

任一命中后，清理 `CdcEventHolder` 与 `snapshotStore` 对应条目（避免快照堆积；TTL 是兜底）。

## 4. 语义与边界

- **FULL row image 约定**：快照存的是 binlog afterImage 全列镜像。同一 `(projectionCode, tenantId, aggregateId)` 后到的镜像整体替换先前镜像（DEL + HSET），不做列级 merge。要求 MySQL binlog `binlog_row_image=FULL`。
- **通知是不可靠的提速信号**：LPUSH/BLPOP 失败、消息丢失、线程重启都不影响正确性。ZSet 登记是真相源，1s 周期扫描兜底，最坏延迟退回开功能前的水平。
- **无广播惊群**：`notify:{projection}` 是单 List，BLPOP 是单消费者语义，一条信号只唤醒一个实例；多个实例竞争时由各自 claim CAS 决定谁领到任务，重复 member 被 claim 状态 CAS 自然去重。不做 LREM（避免 O(n)）。
- **快照易失**：TTL 300s 远大于任务正常处理耗时，但小于故障恢复窗口。任务完成后主动 `remove`；未完成的快照随 TTL 自动清理，不影响正确性（回源兜底）。
- **仅 MIRROR 写快照**：`generic`/`aggregate-generic` 模式不写 snapshotStore，Loader 始终在 REPEATABLE_READ 事务中回源（这两类模式需要多表 join/聚合，单表 afterImage 不足以构建快照）。
- **序列化**：afterImage 值来自 binlog JSON 反序列化，仅含基础类型/String/BigDecimal，`String.valueOf` 可稳定字符串化，Loader 经 `FieldTransformEngine` + 目标列类型 coerce 还原。二进制/BLOB 列未在 MIRROR 场景验证，如需使用应先补测试。

## 5. Redis Key 参考

| Key | 类型 | 用途 |
|---|---|---|
| `{ns}:snapshot:{projection}:{tenant}:{aggregateId}` | Hash，TTL 300s | MIRROR afterImage |
| `{ns}:notify:{projection}` | List | 跨实例就绪信号（BLPOP 竞争消费） |

`{ns}` 默认 `cdc:projection`，由 `lsym.cdc.projection.redis.namespace` 控制。

## 6. 验证

- 单元测试（mock StringRedisTemplate，无需真实 Redis）：
  - `RedisSnapshotEventStoreTest`：put 整体替换（DEL+HSET+EXPIRE）、null 值过滤、空 afterImage 短路、get 反序列化/miss/异常降级、remove、构造校验。
  - `RedisProjectionNotifierTest`：LPUSH member 格式、null 入参短路、异常降级、NOOP。
  - `RedisNotifyListenerTest`：BLPOP 收到信号触发 trigger、start/stop 幂等、空投影列表。
  - `ProjectionRegistrarNotifierTest`（core）：登记成功写 snapshot+notify+trigger、空 afterImage/DELETE 跳过 snapshot、登记失败不写不通知、多投影各通知、snapshot.put 异常降级、旧构造器 NOOP 兼容、null 校验。

## 7. 未覆盖与后续

- **分片定向通知**：当前 `notify:{projection}` 是共享 List，所有实例竞争，未按 `ProjectionShardStrategy` 做定向唤醒。正确性由 claim CAS 保证，但若要"只唤醒持分片实例"以减少无效唤醒，需再做一层 `notify:{projection}:{shard}` 并让 listener 只 BLPOP 本实例负责的分片。
- **真实 Redis 集成测试**：当前 snapshot/notifier/listener 用 mock 验证调用契约，未覆盖真实 Lettuce BLPOP 阻塞/超时/连接断开重连。既有 `RedisProjectionTaskStoreTest` 已演示拉起嵌入式 redis-server 的模式，后续可补端到端跨实例唤醒测试。
- **BLOB/二进制列**：`String.valueOf` 对二进制列不可逆，MIRROR 投影含 BLOB 时需自定义序列化或走回源。
