# CDC Projection

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/java-17+-orange.svg)](https://adoptium.net/)
[![Spring Boot](https://img.shields.io/badge/spring%20boot-3.3.4-brightgreen.svg)](https://spring.io/projects/spring-boot)

CDC 投影框架：把 Canal 行变更事件按 CAS 水位写入 CQRS 读模型。

## 简介

CDC Projection 是一个基于 Spring Boot 的 CDC（Change Data Capture）投影框架，用于将源数据库的增量变更事件实时同步到查询库的读模型。框架采用 CAS（Compare-And-Swap）水位机制保证幂等性和一致性，支持全量回溯与增量优先的混合策略。

### 核心特性

- **CAS 水位协议**：基于版本号的乐观锁机制，确保幂等写入和旧写拒绝
- **增量优先策略**：优先使用 CDC 事件快照，缺失时自动回退到全量查询
- **多模式投影**：支持 GENERIC、AGGREGATE_GENERIC、MIRROR、CUSTOM 四种投影模式
- **Schema 路由**：基于 `schema.table` 的精确路由，支持多源库同名表场景
- **跨实例通知**：基于 Redis 的即时唤醒信号 + 周期扫描保底
- **对账框架**：内置数据一致性校验能力
- **可观测性**：提供 Metrics 和 Admin Endpoint

## 架构

```text
binlog 行变更 (CdcRowChangeEvent)
    |
    v
CdcRouteEngine -> ProjectionRegistrar -> RedisProjectionTaskStore
    |                                      |
    |                                      v
    |                              ProjectionWorker
    |                                      |
    |                                      +-> IncrementalAggregateJdbcLoader
    |                                      |      1. CdcEventHolder
    |                                      |      2. SnapshotEventStore
    |                                      |      3. AggregateJdbcSnapshotLoader 回退
    |                                      |
    +-> RedisSnapshotEventStore / RedisNotifier
                                           |
                                           v
                               AggregateJdbcQueryWriter
```

## 模块说明

| 模块 | 说明 |
|------|------|
| `cdc-projection-core` | 核心能力：SPI 定义、CAS 协议、路由/登记/执行引擎、对账框架与观测骨架 |
| `cdc-projection-starter` | Spring Boot Starter：自动配置、Redis 实现、JDBC 读写器 |
| `cdc-projection-verify` | 验证模块：端到端测试与示例 |

## 快速开始

### 环境要求

- JDK 17+
- Spring Boot 3.3.x
- Redis（用于任务存储和跨实例通知）
- MySQL / PostgreSQL（源库和查询库）

### Maven 依赖

```xml
<dependency>
    <groupId>org.cdcproj</groupId>
    <artifactId>cdc-projection-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

### 基本配置

```yaml
spring:
  datasource:
    # 源库配置
    url: jdbc:mysql://localhost:3306/source_db
    username: root
    password: root
    
  data:
    redis:
      host: localhost
      port: 6379

cdc-projection:
  enabled: true
```

### 定义投影

```java
@Component
public class UserProjectionDefinition implements ProjectionDefinition {
    
    @Override
    public String projectionCode() {
        return "user_read_model";
    }
    
    @Override
    public void define(ProjectionDsl dsl) {
        dsl.base("source_db", "t_user")
          .target("read_db", "t_user_read")
          .column("id", "id")
          .column("username", "user_name")
          .column("email", "email")
          .column("created_at", "create_time");
    }
}
```

## 文档

详细文档请参考 [docs](./docs) 目录：

- [架构设计](./docs/architecture.md) - 分层架构、核心模型、CAS 水位协议与正确性边界
- [接入指南](./docs/integration-guide.md) - 完整接入步骤、Java DSL 详解与配置参考
- [同类组件对比](./docs/comparison.md) - 与 Debezium、Flink CDC、SeaTunnel、Axon 等方案的差异

## 构建

```bash
# 全量构建
mvn clean install

# 跳过测试构建
mvn clean install -DskipTests

# 运行测试
mvn test
```

## 贡献

欢迎贡献！请参阅 [CONTRIBUTING.md](./CONTRIBUTING.md) 了解开发规范和提交流程。

## 许可证

本项目采用 [Apache License 2.0](./LICENSE) 开源协议。
