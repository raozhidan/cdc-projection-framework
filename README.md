# CDC Projection

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/java-17+-orange.svg)](https://adoptium.net/)
[![Spring Boot](https://img.shields.io/badge/spring%20boot-3.3.x-brightgreen.svg)](https://spring.io/projects/spring-boot)

把数据库行变更事件按 **CAS 水位协议** 持续投影到 CQRS 读模型的 Spring Boot 投影框架。

CDC Projection 不负责采集 binlog——它接收 Canal / MQ 投递的行变更消息，按聚合维度登记任务，
优先使用事件快照增量写入查询库，缺失时自动回退源库全量回溯，并以水位三元组保证幂等与乱序拒绝。

## 为什么是它

- **正确性优先**：增量快照未命中自动回退全量回溯；水位 CAS 保证幂等写入与旧写拒绝；根删除、子表清空等边界语义有回归测试兜底
- **声明式投影**：Java DSL 描述「目标读表 ← 哪些源表 / 怎么合并 / 怎么转换」，装配期完成结构与 schema 校验，启动即失败而不是脏数据
- **聚合树写入**：头表 + N 级子表在同一查询库事务内三路合并写入（新增 / 更新 / 删除最小变更集），避免 DELETE-ALL + INSERT-ALL 写放大
- **增量优先**：binlog afterImage 快照命中时单行 upsert / delete，不回读源库；未命中退化全量，保证正确
- **跨实例**：Redis 任务队列 + 租约领取 + 即时通知；周期扫描保底，Worker 可水平扩展
- **可自愈**：内置对账框架发现源/读差异后自动登记重建任务；失败与死信可经管理端点重放
- **可观测**：注册 / 领取 / 完成 / 失败 / 对账指标，健康检查、schema 查询与刷新端点

## 架构

```text
binlog 行变更 (CdcRowChangeEvent)
    |
    v
CdcRouteEngine ──► ProjectionRegistrar ──► ProjectionTaskStore (Redis)
    |                                            |
    |                                            v
    |                                     ProjectionWorker
    |                                            |
    |                                            +─► SnapshotLoader
    |                                            |     1. CdcEventHolder（进程内事件上下文）
    |                                            |     2. SnapshotEventStore（跨实例快照）
    |                                            |     3. 全量回溯兜底（REPEATABLE_READ 一致读）
    |                                            |
    +─► SnapshotEventStore / ProjectionNotifier   |
                                                  v
                                        QueryWriter（CAS 水位 + 三路合并）
```

同一进程内组件全部经 SPI 解耦：替换任务存储、通知、快照缓存、数据源路由、对账策略时
只需注册对应 Spring Bean，无需改动引擎。

## 快速开始

### 环境要求

- JDK 17+
- Spring Boot 3.3.x
- Redis（任务存储与跨实例通知）
- MySQL 或 PostgreSQL（源库与查询库）
- 消息队列：内置 RocketMQ 5.x 适配；其他 MQ 可通过开放契约接入

### 引入依赖

```xml
<dependency>
    <groupId>org.cdcproj</groupId>
    <artifactId>cdc-projection-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

starter 传递引入 `cdc-projection-core`，并自带 Spring Data Redis 与 RocketMQ 5.x gRPC 客户端适配。

### 配置运行参数

投影结构不在 YAML 声明；配置文件只放运行参数：

```yaml
spring:
  data:
    redis:
      host: localhost
      port: 6379

cdc-projection:
  enabled: true
  consumer:
    mq-enabled: true
    topic: cdc-row-change
  notify:
    enabled: true
```

### 声明投影

投影由 `ProjectionDefinition` Bean 声明。下例把订单头 + 订单行投影成读宽表，
并把状态码映射成可读文本：

```java
@Configuration
public class OrderProjectionConfig {

    @Bean
    public ProjectionDefinition orderForwardQuery() {
        return ProjectionDefinition.builder("order-forward-query")
                .watermark()
                .target("order_query", "order_forward_query", root -> root
                        .uniqueKeyColumns("order_no")
                        .versionColumn("version")
                        .base("order", "orders", source -> source
                                .key("order_no")
                                .tenantColumn("tenant_id"))
                        .column("status_text", column -> column
                                .from("status")
                                .enumTransform(Map.of("1", "待发货", "2", "已发货"), "未知"))
                        .childTarget("order_query", "order_line_forward_query", line -> line
                                .foreignKeyColumn("order_no")
                                .uniqueKeyColumns("line_no")
                                .base("order", "order_lines", source -> source
                                        .key("order_no")
                                        .tenantColumn("tenant_id"))))
                .build();
    }
}

启动后框架自动合成 `ProjectionDescriptor` / `SnapshotLoader` / `QueryWriter`，
消费 CDC 消息 → 登记任务 → Worker 写读表，无需再写同步代码。

### 校验

```bash
mvn test
```

端到端示例见 `cdc-projection-verify` 模块。

## 读表要求

根目标与每张子目标读表都应具备与 `uniqueKeyColumns(...)` 对应的唯一约束；
启用水位强校验（`.watermark()`）时还需三列：

| 列 | 作用 |
 --- | --- |
| `applied_owner_version` | 源行版本 |
| `applied_revision` | 任务 revision |
| `applied_writer_epoch` | Writer epoch |

CAS 按 `(writerEpoch, revision, ownerVersion)` 固定优先序比较。水位强校验默认关闭，
不调用 `.watermark()` 时读表无需这三列，但写入不做幂等 / 乱序保护。

## 模块

| 模块 | 说明 |
|------|------|
| `cdc-projection-core` | SPI 契约、投影 DSL / IR、路由 / 登记 / 执行引擎、CAS 协议、对账框架 |
| `cdc-projection-starter` | Spring Boot Starter：自动配置、JDBC 读写器、Redis 任务存储与通知、RocketMQ 适配、观测端点 |
| `cdc-projection-verify` | 端到端验证工程与示例投影 |

## 文档

| 文档 | 内容 |
|------|------|
| [接入指南](./docs/integration-guide.md) | 接入前提、最小接入、Java DSL 详解、配置参考、常见问题 |
| [API 参考](./docs/api-reference.md) | DSL 方法、SPI 扩展点、写入语义、指标与端点 |
| [架构设计](./docs/architecture.md) | 分层架构、数据流、状态机、CAS 协议与正确性边界 |
| [同类组件对比](./docs/comparison.md) | 与 Debezium、Flink CDC、SeaTunnel、Axon 等方案的差异 |
| [核心 Review 报告](./docs/core-review-report.md) | 深度审查发现的缺陷清单与修复记录 |

第一次接入建议按「接入指南 1~3 章 → API 参考」阅读；设计评审看架构文档。

## 项目状态

当前为 **0.1.0-SNAPSHOT**，首个开源版本的定位是「可用的投影内核 + JDBC 默认实现」：

- 已提供：目标树 DSL、JDBC 全量 / 增量加载器、三路合并写入器、Redis 任务存储与通知、
  RocketMQ 消费适配、对账框架、管理端点、完整测试套件
- 明确不做：binlog 采集（由 Canal / Debezium 等承担）、投影结构 YAML 配置、跨库分布式事务

接口在 1.0 之前仍可能调整；破坏性变更会记录在 [CHANGELOG](./CHANGELOG.md)。

## 贡献

欢迎 Issue 与 PR。请先阅读 [CONTRIBUTING.md](./CONTRIBUTING.md) 了解开发规范与提交流程；
报告缺陷时请附最小可复现配置与日志。

## 许可证

[Apache License 2.0](./LICENSE)
