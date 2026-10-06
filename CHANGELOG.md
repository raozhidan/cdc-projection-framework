# 变更日志

本项目的所有重要变更都会记录在此文件中。

格式基于 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.0.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

## [未发布]

### 新增
- CAS 水位协议，保证幂等写入和旧写拒绝
- 多模式投影：GENERIC、AGGREGATE_GENERIC、MIRROR、CUSTOM
- Schema 路由，支持多源库同名表场景
- Redis 跨实例通知机制
- 对账框架
- Metrics 和 Admin Endpoint
- 根删除级联：源库聚合头物理删除后，读表头行与全部子行（含后代）一并清理，重放幂等
- 全量快照显式 0 行清理：源库子表清空后，读表残留子行按外键级联删除

### 修复
- 根 BASE DELETE 不删读模型头行，已删聚合永久残留（Review D1/P0）
- SUPPORT 补列未携带唯一键时追加 `uk=NULL` 恒假谓词，扩展列变更静默丢失（Review D2/P1）
- 全量重建源子表零行时读表残留子行不被删除（Review D4/P2）
- 子目标漏配 uniqueKey 时 DELETE/UPDATE 退化为按外键全删/全改，编译期未拦截（Review D5/P2）

### 变更
- `SnapshotNode` 新增 `ROOT_DELETE_MARKER` 显式表达根删除语义，不再用空 Map 隐式表达
- `IrValidator` 强制每个目标节点声明 `uniqueKeyColumns`
- README 重写为可运行的 DSL 快速开始示例，修正旧接口式 API 描述
- 新增 [API 参考](docs/api-reference.md)：DSL 方法、SPI 扩展点、写入语义、消息契约、指标与端点
- 架构文档补充 v0.1 实现范围说明（MIRROR 模式暂未随 0.1 发布）

### 文档
- CDC 投影框架接入指南 V2
- CDC 投影增量变更数据流转图
- CDC 投影缓冲层调用时序图
- CDC 投影跨实例通知与快照共享
- CDC 投影通用目标表驱动架构设计方案
- CQRS 投影框架-CDC 通用组件落地设计方案
- CDC 投影通用映射框架-验证操作手册

## [0.1.0-SNAPSHOT] - 2025-09-21

### 新增
- 项目初始化
- 核心模块 `cdc-projection-core`
- Spring Boot Starter `cdc-projection-starter`
- 验证模块 `cdc-projection-verify`
- Apache License 2.0 开源协议

[未发布]: https://github.com/your-org/cdc-projection/compare/v0.1.0-SNAPSHOT...HEAD
[0.1.0-SNAPSHOT]: https://github.com/your-org/cdc-projection/releases/tag/v0.1.0-SNAPSHOT
