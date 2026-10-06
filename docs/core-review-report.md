# CDC 投影框架核心功能 Review 报告

- 审查范围：沿 CDC 数据流逐环节深度审查（MQ 入口 → 路由 fan-out → 任务登记 → 租约/调度 → 快照加载/增量回读 → 三路合并写入 → CAS 水位 → DSL 校验/对账）
- 审查方式：主审查人逐文件精读 + 两个专项子代理（Loader / Writer），所有子代理发现由主审查人逐条回到源码核实
- 工程基线：三模块全量 `mvn clean test` **BUILD SUCCESS**（core + starter 全量用例，含缺陷回归集）
- 结论概览：真实正确性缺陷 **5** 条（P0 ×1，P1 ×2，P2 ×2）；**5 条已全部修复并补断言式回归测试**；误报排除 1 条

---

## 缺陷汇总

| 编号 | 级别 | 环节 | 一句话描述 | 状态 |
|------|------|------|------------|------|
| D1 | P0 | 写入 | 根 BASE DELETE 时读模型**头行永不删除**，已删聚合头行永久残留 | **已修复** |
| D2 | P1 | 写入 | 有租户 SUPPORT 补列追加 `uk=NULL` 谓词致 WHERE 恒假，**静默丢更新** | **已修复** |
| D3 | P1 | 调度/租约 | 三个 Lua 脚本 member 未归一化，续租污染 claimed、重试任务**卡死无法再领取** | **已修复** |
| D4 | P2 | 写入 | 全量重建源子表零行时，读表残留子行不被删除 | **已修复** |
| D5 | P2 | DSL 校验 | 子目标漏配 uniqueKey 时 DELETE/UPDATE 退化为「按外键全删/全改」，IrValidator 不拦截 | **已修复** |

---

## D1（P0）根 BASE 删除不删读模型头行

- 位置
  - Loader：`IncrementalAggregateJdbcLoader.java:206-210`（`buildHeaderSnapshot` 的 `isDelete` 分支）
  - Writer：`AggregateJdbcQueryWriter.java` 全仓库仅两处 DELETE —— `:214`（`upsertOrDeleteLine`）与 `:922`（`buildDeleteByUniqueKeysSql`），**入参都是 `childNode`，没有任何针对头表（root target）的 DELETE SQL**
- 触发条件：BASE 主表（聚合头）发生物理删除，binlog 产生 DELETE 事件。
- 当前行为：
  1. Loader 命中 `isDelete` 分支，只做 `CdcEventHolder.remove(...)` 清进程缓存，随后返回一个数据为空的 `SnapshotNode(Map.of(), Map.of())`，`outcome=READY`；
  2. Writer 拿到空快照走正常 apply 流程：头表没有删除语句，仅可能推进水位；子表侧因 `writeChildNodes` 中 `childSnapshots` 为空 → `writeCols==null` → `:757 continue`，同样不删。
- 后果：源库已删除的聚合，其读模型**头行永久残留**；若该头行挂有子读表行，子行也一并残留。CQRS 读模型与源库永久不一致，且对账（只登记重建任务、重建仍不删头）无法自愈。
- 修复方向：在 root target 上补头表删除能力 —— 当根快照为「DELETE 语义空快照」时，按 `primaryKey`（有租户再叠加租户列）执行 `DELETE FROM <rootTable> WHERE <pk>=? [AND tenant=?]`，并连带按外键清理该聚合名下子表行；或在 SnapshotNode 上显式携带 `DELETED` 标记，由 Writer 统一分发头/子删除，避免用「空 Map」隐式表达删除。
- **修复结果（已落地）**：`SnapshotNode` 新增 `ROOT_DELETE_MARKER`；Loader 的根 DELETE 与多事件序列中的头表删除均产出该标记（不再退化全量/NOT_FOUND）；Writer 最先分发 `writeRootDelete`——锁读头行（幂等）→ `deleteDescendants` 级联清理子/孙行 → 删除头行。回归用例：`AggregateJdbcDeleteCleanupTest.rootDeleteRemovesHeaderAndAllDescendants` / `rootDeleteDoesNotTouchOtherAggregates`。

## D2（P1）有租户 SUPPORT 补列 uk=NULL 致谓词恒假

- 位置：`AggregateJdbcQueryWriter.java:289-292`
  ```java
  for (String uk : childNode.uniqueKeyColumns()) {
      sql.append(" AND ").append(uk).append(" = ?");
      args.add(getFromIndex(lowerIndex, uk));   // SUPPORT 补列数据中通常不含 uk → null
  }
  ```
- 触发条件：SUPPORT 扩展表事件触发对子读表的「补列」（`updateOnly`），且该子目标配置了 `uniqueKeyColumns`、绑定为有租户表（走 `:278-288` 的外键定位分支，而非无租户的 locator 分支）。
- 根因：SUPPORT 补列行的数据只携带扩展列与外键，不一定携带子表唯一键；此处却**无条件**把每个 UK 追加进 WHERE。`getFromIndex` 取不到值时绑定 `NULL`，生成 `... AND uk_col = NULL`。SQL 中 `= NULL` 恒为 UNKNOWN，整条 WHERE 恒假。
- 后果：`UPDATE` 影响行数恒为 0，扩展表的列变更**静默不落读表**；代码在 `:236` 明确「影响行数 0 → 忽略，不报错、不重投」，因此无任何告警，问题难以被发现。
- 修复方向：补列定位不应依赖子表 UK。仅当补列数据中确实携带该 UK 的非空值时才追加 UK 谓词；否则只用「租户 + 外键」结合 SUPPORT→子行的真实关联键定位。若存在一外键多行、确需 UK 才能唯一定位的场景，应在 Loader 补列快照里把 UK 一并带出（参照无租户分支的 locator 机制），而不是绑定 NULL。
- **修复结果（已落地）**：`upsertOrDeleteLine(updateOnly)` 仅在补列数据携带非空 UK 时追加 UK 谓词；Loader `buildChildExtraDelta` 在 SUPPORT joinKey 与子行 UK 同名时把 joinKey 值带出为 UK，保证可精确到单行。回归用例：`AggregateJdbcDeleteCleanupTest.supportPatchWithoutUniqueKeyStillUpdates` / `supportPatchWithUniqueKeyTargetsSingleRow`。

## D3（P1）Lua 三脚本 member 未归一化（已修复）

- 背景（member 双格式）：队列 / 索引中存的是 `{tenantId}:{aggregateId}`；而 taskStore 反查（`getMemberByTaskId`）返回的是带投影前缀的三段式 `{projectionCode}:{tenantId}:{aggregateId}`。
- 位置（修复前）：
  - `cdc-projection-mark-retry.lua`
  - `cdc-projection-renew-lease.lua`
  - `cdc-projection-update-status.lua`
  三脚本直接用 ARGV 传入的三段式 member 操作 ZSET/HASH，未像 `cdc-projection-complete.lua` 那样做归一化。
- 真实后果（已用独立程序对接真实 Redis 复现）：
  - 续租：把带前缀的新 member 写进 claimed，**污染 claimed 集合**；
  - markRetry：只把带前缀的错误 member 写回重试队列，正确的 `{tenantId}:{aggregateId}` 永不重新入队 —— 任务**实质卡死，无法再被领取**。
- 修复：三个脚本在取 member 后立即归一化
  ```lua
  local member = string.match(ARGV[1], '^[^:]+:(.*)$') or ARGV[1]
  ```
- 验证：修复后续租不再污染 claimed；markRetry 队列含正确 member（如 `42:A`），任务可再次领取。补强了原先「只断言返回 true」的盲区测试，改为校验真实状态（claimed 释放、正确 member 入队、可再领取）。`RedisProjectionTaskStoreTest` 17 用例真实 Redis 全绿，三模块整体回归通过。

## D4（P2）全量重建源子表零行时残留子行不删

- 位置：`AggregateJdbcQueryWriter.java:732-757`
  ```java
  List<String> writeCols = null;
  if (!childSnapshots.isEmpty()) { ... }
  if (writeCols == null || writeCols.isEmpty()) continue;   // :757
  ```
- 触发条件：全量（重建）某聚合时，其某个子表在源库侧查到 0 行（如明细被清空），而读表中该外键下仍有历史子行。
- 后果：空快照直接 `continue`，跳过 SELECT/diff/删除，读表中旧子行**残留**。增量路径下头表 DELETE 也会走到同一跳过点（与 D1 叠加）。
- 修复方向：区分「指纹/列口径未知而跳过」与「明确查到 0 行」两种空；对后者应按「租户 + 外键」删除读表中该聚合名下全部子行（此时按外键删除是正确语义），并更新指纹缓存。
- **修复结果（已落地）**：`writeChildNodes` 以 `children.containsKey(childNode) && 列表为空` 判定「显式 0 行」（全量快照语义），调用 `deleteChildSubtree` 级联清理残留子/孙行并更新指纹缓存；头表增量快照 `children` 不含该 key，保持不触碰子行的既有语义。回归用例：`AggregateJdbcDeleteCleanupTest.explicitEmptyChildSnapshotClearsResidualRows` / `headerOnlySnapshotKeepsChildRows` / `explicitEmptyChildCascadesToGrandchildren`。

## D5（P2）子目标缺 uniqueKey 时删除/更新退化为按外键全删

- 位置：
  - DSL 校验：`IrValidator.java:67-70` 只强制 `primaryKey`，对 `uniqueKeyColumns` 无任何校验；
  - 写入后果点：`buildDeleteByUniqueKeysSql`（`:921-933`）、`buildChildUpdateSql`（`:944-965`）中 UK 列表为空时，WHERE 仅剩「租户 + 外键」。
- 触发条件：childTarget 漏配 uniqueKey，且该子表一个外键下存在多行。
- 后果：三路合并本应「按 UK 精确删/改一行」，UK 缺失时 DELETE 退化为 `WHERE tenant=? AND fk=?` —— **误删该聚合下全部子行**；UPDATE 同理误改多行。属配置错误，但校验器未在编译期拦截，运行时表现为数据被批量误删。
- 修复方向：在 `IrValidator.validateTarget` 中对 childTarget 强制要求至少一个 uniqueKey（与 primaryKey 同级报错）；若确有「一外键仅一行」的子表，可要求显式声明一个单行模式标记，再允许按外键定位，避免静默退化。
- **修复结果（已落地）**：`IrValidator.validateTarget` 对所有目标节点（含 childTarget）强制要求非空 `uniqueKeyColumns`，列名亦不得为空。回归用例：`IrValidatorTest.shouldRejectChildTargetWithoutUniqueKeys` / `shouldRejectTargetWithEmptyUniqueKeyColumnNames`。

---

## 已排除的误报

- 「多列水位按字典序比较、revision 相同 ownerVersion 更大时会比较错」：不成立。`WatermarkPolicy.configuredColumns()` 返回的是**固定全序** `writerEpoch → revision → ownerVersion`，`compareWatermark`（`AggregateJdbcQueryWriter.java:1157-1171`）严格按此顺序逐级比较；且框架内 revision 由登记单调递增、不会出现「revision 相同却需靠 ownerVersion 分胜负」的输入。比较语义正确。

## 其他经核查健壮、无重大缺陷的环节

- MQ 入口 `CdcProjectionBaseMqListener`：坏消息/空消息/非法 JSON 明确丢弃 ack，登记失败交 MQ 重投，类型未知安全忽略。
- 路由 `CdcRouteEngine`：无状态 fan-out，单投影失败不阻塞同批。唯一轻微点：`readColumn` 以 `value != null` 判定，无法区分「列更新为 NULL」与「列缺失」，after 为 SQL NULL 时会回退 before 旧值（建议后续按列是否存在判定，本次未列入主缺陷，因多数投影对 NULL 更新不敏感）。
- 登记 `ProjectionRegistrar`、任务回放 `ProjectionTaskReplayer`、定时触发 `ScheduledProjectionTrigger`：幂等命脉落在 taskStore/Lua，退避与终态处理正确。
- claim / complete / reclaim-expired-leases 脚本：领取状态防护、complete 归一化、过期租约自枚举（member 为原始格式，不受 D3 影响）均正确。
- 对账 `ReconcileScanner`：边界清晰，只发现差异并登记任务，不直接写读表。

---

## 建议修复顺序

1. **D1（P0）**：补头表删除语义 —— **已修复**（ROOT_DELETE_MARKER + 级联删除）。
2. **D2（P1）**：修 SUPPORT 补列谓词 —— **已修复**（仅非空 UK 收窄定位 + Loader 带出 UK）。
3. **D4 + D5（P2）**：空快照按外键清理 + 编译期强制 UK —— **已修复**。
4. D3 已闭环，无需再动。

> 建议沿用既有提交规范：一个缺陷一个独立 commit，配套补真实存储/真实写入的断言式测试，避免「只断言返回 true」的盲区。
> 回归集：`AggregateJdbcDeleteCleanupTest`（D1/D2/D4，H2 真实写入断言）+ `IrValidatorTest` 新增 2 例（D5）。
