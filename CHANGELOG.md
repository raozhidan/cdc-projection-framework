# 变更日志

本项目的所有重要变更都会记录在此文件中。

格式基于 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.0.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

## [未发布]

## [0.1.0] - 2026-10-06

首个开源版本：可用的投影内核 + JDBC 默认实现。

### 新增

- CAS 水位协议：`(writerEpoch, revision, ownerVersion)` 三元组乐观锁，保证幂等写入和旧写拒绝
- 目标树投影 DSL：BASE / SUPPORT 源绑定、头 + N 级子表、枚举 / coalesce / SpEL / 聚合列转换
- 聚合写入：同一查询库事务内三路合并（新增 / 更新 / 删除最小变更集），子表先于头表
- 增量优先：binlog afterImage 快照单行 upsert / delete，未命中自动回退源库全量回溯
- 根删除级联：源库聚合头物理删除后，读表头行与全部子行（含后代）一并清理，重放幂等
- 全量快照显式 0 行清理：源库子表清空后，读表残留子行按外键级联删除
- Schema 路由：基于 `schema.table` 的精确路由，支持多源库同名表场景
- Redis 任务存储与跨实例通知：租约领取、过期回收、即时唤醒 + 周期扫描保底
- 对账框架：候选游标 + 差异检查，发现不一致自动登记重建任务
- RocketMQ 5.x 消费适配与 MQ 无关消息契约
- Metrics、健康检查、schema 查询/刷新端点，FAILED / DEAD 任务管理与重放端点

### 修复

- 根 BASE DELETE 不删读模型头行，已删聚合永久残留（Review D1/P0）
- SUPPORT 补列未携带唯一键时追加 `uk=NULL` 恒假谓词，扩展列变更静默丢失（Review D2/P1）
- 全量重建源子表零行时读表残留子行不被删除（Review D4/P2）
- 子目标漏配 uniqueKey 时 DELETE/UPDATE 退化为按外键全删/全改，编译期未拦截（Review D5/P2）

### 变更

- `SnapshotNode` 新增 `ROOT_DELETE_MARKER` 显式表达根删除语义，不再用空 Map 隐式表达
- `IrValidator` 强制每个目标节点声明 `uniqueKeyColumns`

### 文档

- README：真实可运行的 DSL 快速开始、架构图、项目状态与边界
- [API 参考](docs/api-reference.md)：DSL 方法、SPI 扩展点、写入语义、消息契约、指标与端点
- [接入指南](docs/integration-guide.md)、[架构设计](docs/architecture.md)、[同类组件对比](docs/comparison.md)
- [核心 Review 报告](docs/core-review-report.md)：缺陷清单与修复记录

[未发布]: https://github.com/your-org/cdc-projection/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/your-org/cdc-projection/releases/tag/v0.1.0
