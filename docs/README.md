# CDC Projection 文档

CDC Projection 把 Canal 行变更事件按 CAS 水位协议写入 CQRS 读模型。项目总览与快速开始见
[根 README](../README.md)。

## 文档索引

| 文档 | 内容 | 读者 |
| --- | --- | --- |
| [架构设计](./architecture.md) | 分层架构、核心图模型、数据流、状态机、CAS 水位协议、跨实例机制、对账自愈与正确性边界 | 所有读者、设计评审、二次开发 |
| [接入指南](./integration-guide.md) | 接入前提、Maven 依赖、最小接入步骤、Java DSL 详解、自定义 SPI、配置参考、验证清单与常见问题 | 接入方开发工程师 |
| [API 参考](./api-reference.md) | DSL 方法签名、SPI 扩展点、写入语义、消息契约、指标与 HTTP 端点 | 接入方开发工程师、二次开发 |
| [同类组件对比](./comparison.md) | 与 CDC 采集引擎、同步管道、流式物化视图、CQRS 框架的对比及选型建议 | 技术选型、架构评审 |
| [核心 Review 报告](./core-review-report.md) | 深度审查发现的缺陷清单、修复记录与回归用例 | 维护者、代码评审 |

## 阅读建议

- **第一次接入**：先读《接入指南》第 1~3 章完成最小投影，再按需查阅第 4 章 DSL 详解或 [API 参考](./api-reference.md) 速查。
- **理解设计原理**：阅读《架构设计》，重点是第 5~8 章（数据流、状态机、CAS 协议、增量写入）。
- **排查问题**：先看《接入指南》第 11 章常见问题；需要理解失败恢复语义时查阅《架构设计》第 12 章。
- **技术选型**：阅读《同类组件对比》，判断本框架与 Debezium、Flink CDC、SeaTunnel、Axon 等方案的取舍。

## 其他资源

- [贡献指南](../CONTRIBUTING.md) - 开发规范与提交流程
- [更新日志](../CHANGELOG.md) - 版本变更记录
- [LICENSE](../LICENSE) - Apache License 2.0
