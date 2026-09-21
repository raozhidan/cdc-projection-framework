# CDC 投影通用映射框架 — 验证操作手册

> 本手册描述如何手动验证 CDC 投影配置+DDL 驱动通用映射框架（Phase 1-4 + 后续改进）的完整端到端链路。
>
> 验证目标：通用 `JdbcSnapshotLoader` + `JdbcQueryWriter` + `ExpressionEngine` 替代手写四件套后，
> 3 个 E2E 场景 + 5 个 CAS 分支 + Schema 端点全部产出与手写 baseline 完全一致的结果。

---

## 0. 前置条件

| 组件 | 要求 | 当前环境 |
|------|------|----------|
| MySQL | 9.5.0+，binlog 已开，root 空密码 | `127.0.0.1:3306` |
| Redis | 可连通 | `<REDIS_HOST>:6379`，password `<REDIS_PASSWORD>`，db 0 |
| Maven | 3.9+ | 本机已装 |
| Java | 17+ | jdk-17 |
| 源库 | `oms_fulfillment.oms_fulfillment_order` 表存在，有种子数据 | tenant_id=100, fulfillment_no=FL20240813001, status=1, version=5 |
| 读库 | `oms_fulfillment_query.oms_fulfillment_order_forward_query` 表存在 | 含水位三元组 + status_text 派生列 |

---

## 1. 构建 + 安装

```bash
cd /Users/bullet/IdeaProjects/cdc-projection

# 编译全部模块
mvn -pl cdc-projection-core,cdc-projection-starter -am compile

# 安装到本地仓库（spring-boot:run 读本地 jar）
mvn -pl cdc-projection-core,cdc-projection-starter -am install -DskipTests
```

**期望**：`BUILD SUCCESS`，本地仓库 jar 时间戳更新为当前时间。

---

## 2. 单元测试

```bash
mvn -pl cdc-projection-core test -Dsurefire.failIfNoSpecifiedTests=false
```

**期望**：全绿（core 当前 139 用例）。核心用例集包括：
- `TypeCompatibilityRulesTest` — 类型兼容性规则（R3-R6）
- `ExpressionEngineTest` — 表达式引擎（4 DSL 形态 + SpEL + Composite 路由）
- `ProjectionWorkerTest` — Worker 领取/重试/死信
- `CdcRouteEngineTest` — 路由引擎（含 1:N 扇出与租户解析）

> 说明：`ProjectionWorkerTest.repeatedAttemptsCountTowardsFailure` 依赖定时轮询，慢机器上偶发超时；
> 父 POM 已配置 surefire `rerunFailingTestsCount=1`，失败自动重跑一次，重跑仍失败才算回归。

---

## 3. 重置环境到干净基线

```bash
# 3.1 源表重置为种子状态
mysql -u root --password= --batch -e "
UPDATE oms_fulfillment.oms_fulfillment_order
SET status=1, version=5
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

# 3.2 读表重置水位为零
mysql -u root --password= --batch -e "
UPDATE oms_fulfillment_query.oms_fulfillment_order_forward_query
SET status=1, status_text='WAIT_SHIP',
    applied_owner_version=0, applied_revision=0, applied_writer_epoch=0
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

# 3.3 清理 Redis 缓冲层任务
redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 DEL \
  "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" \
  "cdc:projection:verify:queue:fulfillment-forward-query" \
  "cdc:projection:verify:claimed:fulfillment-forward-query"
```

**验证重置成功**：
```bash
mysql -u root --password= --batch -e "
SELECT status, version FROM oms_fulfillment.oms_fulfillment_order WHERE tenant_id=100 AND fulfillment_no='FL20240813001';
SELECT status, status_text, applied_revision FROM oms_fulfillment_query.oms_fulfillment_order_forward_query WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"
```
**期望**：源表 status=1/version=5；读表 status=1/status_text=WAIT_SHIP/applied_revision=0。

---

## 4. 启动验证应用

```bash
mvn -pl cdc-projection-verify spring-boot:run
```

或后台启动（日志写文件）：
```bash
nohup mvn -pl cdc-projection-verify spring-boot:run \
  > /tmp/verify-app.log 2>&1 &
```

等待约 10 秒，确认启动成功：
```bash
grep "Started VerifyApplication" /tmp/verify-app.log
```

**期望**：
```
Started VerifyApplication in X.XXX seconds
```

关键启动日志（确认通用基础设施装配成功）：
```
投影 Worker 启动, projectionCode: fulfillment-forward-query, claimOwner: cdc-verify-local, writerEpoch: 0
CDC 投影登记器装配完成
```

> **如果启动失败**：检查 DDL 内省是否被 DB schema 不兼容拒绝（14 条 fail-fast 规则 R1-R14）。
> 错误日志会列出具体违规列和规则 ID。

---

## 5. E2E 验证：INSERT 登记链路

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/register-direct?tenantId=100&fulfillmentNo=FL20240813001&changeType=INSERT&status=1&version=5"
```

等待 5 秒后检查读表和 Redis：

```bash
# 读表
mysql -u root --password= --batch -e "
SELECT status, status_text, store_code, total_amount,
       applied_owner_version, applied_revision, applied_writer_epoch
FROM oms_fulfillment_query.oms_fulfillment_order_forward_query
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

# Redis 任务状态
redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 \
  HMGET "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" taskStatus taskRevision
```

### 期望结果

| 字段 | 期望值 | 含义 |
|------|--------|------|
| status | 1 | 源表状态 |
| status_text | WAIT_SHIP | **ExpressionEngine enum 派生**：`enum:status{1=WAIT_SHIP,2=SHIPPED}?UNKNOWN` |
| store_code | STORE001 | **回源读证据**：不在事件载荷中，通用 JdbcSnapshotLoader 从源表 SELECT 读出 |
| total_amount | 1288.5000 | **回源读证据**：同上 |
| applied_owner_version | 5 | 源表 version |
| applied_revision | 1 | 首次登记 Task Revision |
| applied_writer_epoch | 0 | Worker Epoch |
| taskStatus | DONE | Worker 处理完成 |
| taskRevision | 1 | 与 applied_revision 一致 |

> **最强证据**：`store_code=STORE001` 和 `total_amount=1288.5000` **不在事件载荷中**
> （/register-direct 只传 status+version），只有通用 `JdbcSnapshotLoader` 回源 SELECT 才能读到。

---

## 6. E2E 验证：UPDATE 登记链路

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/update-and-register?tenantId=100&fulfillmentNo=FL20240813001&newStatus=2"
```

等待 5 秒后检查：

```bash
mysql -u root --password= --batch -e "
SELECT status, status_text, applied_owner_version, applied_revision
FROM oms_fulfillment_query.oms_fulfillment_order_forward_query
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 \
  HMGET "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" taskStatus taskRevision
```

### 期望结果

| 字段 | 期望值 |
|------|--------|
| status | 2 |
| status_text | SHIPPED |
| applied_owner_version | 6 |
| applied_revision | 2 |
| taskStatus | DONE |
| taskRevision | 2 |

---

## 7. E2E 验证：重复登记同版本

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/register-direct?tenantId=100&fulfillmentNo=FL20240813001&changeType=UPDATE&status=2&version=6"
```

等待 5 秒后检查：

```bash
mysql -u root --password= --batch -e "
SELECT status, status_text, applied_owner_version, applied_revision
FROM oms_fulfillment_query.oms_fulfillment_order_forward_query
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 \
  HMGET "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" taskStatus taskRevision
```

### 期望结果

| 字段 | 期望值 | 含义 |
|------|--------|------|
| status | 2 | 不退化 |
| status_text | SHIPPED | 不退化 |
| applied_owner_version | 6 | 不变 |
| applied_revision | 3 | taskRevision 单调递增 |
| taskStatus | DONE | |
| taskRevision | 3 | |

---

## 8. CAS 分支验证（5 个分支）

### 8.1 IDEMPOTENT — 相等水位

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/probe-cas?tenantId=100&fulfillmentNo=FL20240813001&revision=3&writerEpoch=0"
```
**期望**：`{"outcome":"IDEMPOTENT","applied":true,"candidateRevision":3,"candidateWriterEpoch":0}`

### 8.2 STALE_REJECTED — 旧 revision

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/probe-cas?tenantId=100&fulfillmentNo=FL20240813001&revision=1&writerEpoch=0"
```
**期望**：`{"outcome":"STALE_REJECTED","applied":false,"candidateRevision":1,"candidateWriterEpoch":0}`

### 8.3 STALE_REJECTED — 旧 Epoch + 高 revision

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/probe-cas?tenantId=100&fulfillmentNo=FL20240813001&revision=99&writerEpoch=-1"
```
**期望**：`{"outcome":"STALE_REJECTED","applied":false,"candidateRevision":99,"candidateWriterEpoch":-1}`

> **关键语义**：Epoch 优先级高于 revision。`epoch=-1` 比 `epoch=0` 低，即使 revision=99 也被拒绝。

### 8.4 APPLIED — 更新 revision

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/probe-cas?tenantId=100&fulfillmentNo=FL20240813001&revision=4&writerEpoch=0"
```
**期望**：`{"outcome":"APPLIED","applied":true,"candidateRevision":4,"candidateWriterEpoch":0}`

### 8.5 APPLIED — 高 Epoch + 低 revision

```bash
curl -s -X POST "http://127.0.0.1:18080/verify/probe-cas?tenantId=100&fulfillmentNo=FL20240813001&revision=1&writerEpoch=1"
```
**期望**：`{"outcome":"APPLIED","applied":true,"candidateRevision":1,"candidateWriterEpoch":1}`

> **关键语义**：`epoch=1` 比 `epoch=0` 高，即使 revision=1 也通过（epoch 支配 revision）。

### CAS 分支总结表

| # | 候选 revision | 候选 epoch | 已应用 revision | 已应用 epoch | 期望 outcome | 原因 |
|---|---|---|---|---|---|---|
| 8.1 | 3 | 0 | 3 | 0 | IDEMPOTENT | 相等水位 |
| 8.2 | 1 | 0 | 3 | 0 | STALE_REJECTED | revision 更低 |
| 8.3 | 99 | -1 | 3 | 0 | STALE_REJECTED | epoch 更低（epoch 支配 revision） |
| 8.4 | 4 | 0 | 3 | 0 | APPLIED | revision 更高 |
| 8.5 | 1 | 1 | 4 | 0 | APPLIED | epoch 更高（epoch 支配 revision） |

> **CAS 硬约束**：通用 `JdbcQueryWriter` 用 `SELECT ... FOR UPDATE` 锁行 + Java 层
> `(writerEpoch, revision)` 字典序比较，**不依赖 affected rows**。
> MySQL Connector/J 的 `CLIENT_FOUND_ROWS` 陷阱在结构上不可能复现——决策路径里没有 affected-rows 这个值。

---

## 9. Schema 端点验证

### 9.1 查看当前 schema 快照

```bash
curl -s "http://127.0.0.1:18080/cdc/projection/schema?projectionCode=fulfillment-forward-query"
```

**期望**：
```json
{
  "projectionCode": "fulfillment-forward-query",
  "sourceColumnCount": 9,
  "targetColumnCount": 11,
  "fingerprint": null,
  "introspectedAt": "2026-08-20T..."
}
```

### 9.2 手工刷新 schema

```bash
curl -s -X POST "http://127.0.0.1:18080/cdc/projection/refresh-schema?projectionCode=fulfillment-forward-query"
```

**期望**（零 FATAL 时换快照）：
```json
{
  "projectionCode": "fulfillment-forward-query",
  "outcome": "REFRESHED",
  "violations": "",
  "drift": false
}
```

### 9.3 漂移验证（可选）

在 MySQL 上加一个兼容列（不影响现有映射）：
```sql
ALTER TABLE oms_fulfillment.oms_fulfillment_order ADD COLUMN remark VARCHAR(64) NULL;
```

然后刷新：
```bash
curl -s -X POST "http://127.0.0.1:18080/cdc/projection/refresh-schema?projectionCode=fulfillment-forward-query"
```

**期望**：`drift=true`，`outcome=REFRESHED`（加列是兼容变更，零 FATAL）。

清理：
```sql
ALTER TABLE oms_fulfillment.oms_fulfillment_order DROP COLUMN remark;
```

---

## 10. 水位重置后完整登记回归

CAS-5 会把读表 epoch 推到 1，之后 Worker（epoch=0）无法写入。需重置后回归：

```bash
# 重置水位
mysql -u root --password= --batch -e "
UPDATE oms_fulfillment_query.oms_fulfillment_order_forward_query
SET applied_writer_epoch=0, applied_revision=0, applied_owner_version=0,
    status=1, status_text='WAIT_SHIP'
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

# 清理 Redis
redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 DEL \
  "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" \
  "cdc:projection:verify:queue:fulfillment-forward-query" \
  "cdc:projection:verify:claimed:fulfillment-forward-query"

# 走完整登记链路
curl -s -X POST "http://127.0.0.1:18080/verify/register-direct?tenantId=100&fulfillmentNo=FL20240813001&changeType=UPDATE&status=2&version=6"
```

等待 5 秒后检查：
```bash
mysql -u root --password= --batch -e "
SELECT status, status_text, applied_owner_version, applied_revision
FROM oms_fulfillment_query.oms_fulfillment_order_forward_query
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';"

redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 \
  HMGET "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" taskStatus taskRevision
```

### 期望结果

| 字段 | 期望值 |
|------|--------|
| status | 2 |
| status_text | SHIPPED |
| applied_owner_version | 6 |
| applied_revision | 1 |
| taskStatus | DONE |
| taskRevision | 1 |

---

## 11. 日志检查

```bash
# 确认零扫描异常
grep -c "扫描异常" /tmp/verify-app.log
# 期望: 0

# 确认 CAS 写入判定日志
grep "读表写入" /tmp/verify-app.log | tail -10
# 应看到: 读表写入已应用 / 读表写入幂等命中 / 读表写入旧水位被拒

# 确认 DDL 内省通过
grep "投影 Worker 启动" /tmp/verify-app.log
```

---

## 12. 快速回归脚本（一键执行）

```bash
#!/bin/bash
# 用法: bash verify-all.sh
set -e
BASE="http://127.0.0.1:18080"

echo "=== 重置环境 ==="
mysql -u root --password= --batch -e "
UPDATE oms_fulfillment.oms_fulfillment_order SET status=1, version=5 WHERE tenant_id=100 AND fulfillment_no='FL20240813001';
UPDATE oms_fulfillment_query.oms_fulfillment_order_forward_query SET status=1, status_text='WAIT_SHIP', applied_owner_version=0, applied_revision=0, applied_writer_epoch=0 WHERE tenant_id=100 AND fulfillment_no='FL20240813001';" 2>&1 | grep -v Warning
redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 DEL \
  "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" \
  "cdc:projection:verify:queue:fulfillment-forward-query" \
  "cdc:projection:verify:claimed:fulfillment-forward-query" 2>&1 | head -1

echo "=== E2E 1: INSERT ==="
curl -s -X POST "$BASE/verify/register-direct?tenantId=100&fulfillmentNo=FL20240813001&changeType=INSERT&status=1&version=5"
sleep 5

echo "=== E2E 2: UPDATE ==="
curl -s -X POST "$BASE/verify/update-and-register?tenantId=100&fulfillmentNo=FL20240813001&newStatus=2"
sleep 5

echo "=== E2E 3: 重复登记 ==="
curl -s -X POST "$BASE/verify/register-direct?tenantId=100&fulfillmentNo=FL20240813001&changeType=UPDATE&status=2&version=6"
sleep 8

echo "=== 最终状态 ==="
mysql -u root --password= --batch -e "
SELECT status, status_text, store_code, total_amount, applied_owner_version, applied_revision
FROM oms_fulfillment_query.oms_fulfillment_order_forward_query
WHERE tenant_id=100 AND fulfillment_no='FL20240813001';" 2>&1 | grep -v Warning
redis-cli -h <REDIS_HOST> -p 6379 -a <REDIS_PASSWORD> --no-auth-warning -t 8 \
  HMGET "cdc:projection:verify:task:fulfillment-forward-query:100:FL20240813001" taskStatus taskRevision 2>&1 | head -3

echo "=== CAS 验证 ==="
for args in "revision=3&writerEpoch=0:IDEMPOTENT" \
             "revision=1&writerEpoch=0:STALE_REJECTED" \
             "revision=99&writerEpoch=-1:STALE_REJECTED" \
             "revision=4&writerEpoch=0:APPLIED" \
             "revision=1&writerEpoch=1:APPLIED"; do
  params="${args%%:*}"
  expect="${args##*:}"
  result=$(curl -s -X POST "$BASE/verify/probe-cas?tenantId=100&fulfillmentNo=FL20240813001&$params")
  outcome=$(echo "$result" | grep -o '"outcome":"[^"]*"' | cut -d'"' -f4)
  if [ "$outcome" = "$expect" ]; then
    echo "  ✓ $params → $outcome"
  else
    echo "  ✗ $params → $outcome (期望 $expect)"
  fi
done

echo "=== Schema 端点 ==="
curl -s "$BASE/cdc/projection/schema?projectionCode=fulfillment-forward-query"
echo ""
curl -s -X POST "$BASE/cdc/projection/refresh-schema?projectionCode=fulfillment-forward-query"
echo ""
```

---

## 13. 期望结果总表

| 验证项 | 关键字段 | 期望值 |
|--------|----------|--------|
| E2E 1 (INSERT) | status_text | WAIT_SHIP |
| | store_code | STORE001 (**回源读**) |
| | total_amount | 1288.5000 (**回源读**) |
| | applied_revision | 1 |
| | taskStatus | DONE |
| E2E 2 (UPDATE) | status_text | SHIPPED |
| | applied_revision | 2 |
| E2E 3 (重复登记) | applied_revision | 3 (不退化) |
| CAS-1 (equal) | outcome | IDEMPOTENT |
| CAS-2 (old revision) | outcome | STALE_REJECTED |
| CAS-3 (old epoch) | outcome | STALE_REJECTED |
| CAS-4 (new revision) | outcome | APPLIED |
| CAS-5 (new epoch) | outcome | APPLIED |
| Schema 查看 | sourceColumnCount | 9 |
| Schema 刷新 | outcome | REFRESHED |
| 扫描异常 | count | 0 |

---

## 14. 已删除的手写文件

| 文件 | 行数 | 替代方案 |
|------|------|----------|
| `FulfillmentSnapshotLoader.java` | 168 | `JdbcSnapshotLoader`（DDL 自动生成 SELECT + version 复核 + ExpressionEngine 派生） |
| `FulfillmentQueryWriter.java` | 187 | `JdbcQueryWriter`（SELECT FOR UPDATE + Java 层 CAS，不依赖 affected rows） |
| `FulfillmentSnapshot.java` | 56 | `Map<String,Object>`（框架内部表示，v2 代码生成强类型 DTO） |
| **合计** | **411 行** | 由 ~20 行 YAML 配置 + 框架通用实现替代 |

保留的手写文件：
- `FulfillmentDescriptor.java` — 后向兼容证据，证明手写 SPI 仍可共存
- `FulfillmentDirtyScopeResolver.java` — 脏 scope 判定（路由层，非映射层）
