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
- 47 个单元测试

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
