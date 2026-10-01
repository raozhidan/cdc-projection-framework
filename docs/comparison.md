# CDC Projection 与同类组件对比

> 本文盘点 CDC 同步、流式物化视图与 CQRS 投影领域的主流方案，说明 CDC Projection 所处的生态位。
> 信息截至 2026-09，以各项目官方文档与仓库为准；许可证请以项目当前仓库为最终依据。

## 1. 一句话结论

同类型组件很多，但与 CDC Projection 处在同一精确交叉点上的方案基本没有：

```text
可嵌入 Spring Boot 的 Java 库      （非独立集群 / 非 SaaS）
        ×
消费业务库 binlog CDC             （非事件溯源、非 outbox 事件表）
        ×
写入团队自有的 MySQL/PG 关系读表   （不要求搬进专有存储）
        ×
CAS 水位协议                      （旧写拒绝 / 幂等 / 整树一致 + 对账自愈）
```

## 2. CDC 采集 / 解析引擎

这类组件只负责回答「哪个聚合脏了」，是 CDC Projection 的上游，而非竞品。

| 项目 | 许可证 | 形态 | 直接写目标库 | 一致性语义 |
| --- | --- | --- | --- | --- |
| [Debezium](https://debezium.io/) | Apache 2.0 | 库 / Kafka Connect 插件，覆盖 MySQL、PostgreSQL、Oracle、SQL Server 等 | 需配 JDBC sink | 源端与 JDBC sink 均 at-least-once，靠 upsert 获得幂等最终状态 |
| [Canal](https://github.com/alibaba/canal) | Apache 2.0 | 独立 Server + Client，以 MySQL 为主 | Adapter 可写 RDB | ack / 重试模型，无统一端到端 exactly-once 契约 |
| [Maxwell](https://maxwells-daemon.io/) | Apache 2.0 | 轻量 daemon，binlog → JSON → Kafka 等 | 否 | 目标写入由下游负责 |

CDC Projection 标准接入即以 Canal FlatMessage 为事件来源，采集层可替换，投影语义由本框架补齐。

## 3. 端到端数据同步管道

这类组件能把行变更写进目标表，但目标通常是数据镜像表或数仓表，而非带业务语义的 CQRS 读模型。

| 项目 | 许可证 | 形态 | 与 CDC Projection 的差别 |
| --- | --- | --- | --- |
| [Flink CDC](https://github.com/apache/flink-cdc) | Apache 2.0 | 独立 Flink 集群 + SQL / DataStream / YAML | source 可 exactly-once；JDBC sink 默认 at-least-once，XA 模式可 EO 但前置苛刻。通用流处理，运行时重 |
| [SeaTunnel](https://seatunnel.apache.org/) | Apache 2.0 | 独立集成引擎，配置驱动 | JDBC sink 支持多表、upsert、XA；最接近「CDC → 关系库」，但面向通用数据搬运 |
| [Airbyte](https://airbyte.com/) | 平台 Elastic License 2.0（连接器需逐项核验） | 调度式同步，非持续流 | ELT / 数仓复制，面向分析而非在线读模型 |
| [Kafka Connect JDBC Sink](https://github.com/confluentinc/kafka-connect-jdbc) | Confluent Community License | Connect 插件 | topic → 表、upsert 幂等；需要上游 CDC，无多表聚合 |
| [PeerDB](https://peerdb.io/) | AGPLv3 | Go 编写的独立服务 | 专精 Postgres → 数仓 / 队列 / Postgres 的 ETL，非 JVM 可嵌入库 |

## 4. CDC → 流式物化视图

这类产品以独立数据库 / 平台形态存在，要求把数据搬进其自有存储。

| 产品 | 许可证 | 物化方式 | 关键边界 |
| --- | --- | --- | --- |
| [Materialize](https://materialize.com/) | BSL 1.1（非 OSI 开源） | 增量 dataflow 维护 | 独立流式数据库，不写业务方自有的 MySQL |
| [RisingWave](https://github.com/risingwavelabs/risingwave) | Apache 2.0 | 增量物化视图，可消费 MySQL / PG CDC | 独立集群；虽可 sink 到 MySQL / PG，但读模型主要在其自有库 |
| [Estuary Flow](https://github.com/estuary/flow) | 核心 BSL 1.1，部分组件 Apache 2.0 | capture → derivation → materialize | 平台 / SaaS 形态 |
| [Apache Pinot](https://pinot.apache.org/) / [ClickHouse](https://clickhouse.com/) | Apache 2.0 | 分析库自带物化视图 | 数据进入自有存储，面向 OLAP |
| [Delta Lake](https://delta.io/) / [Apache Iceberg](https://iceberg.apache.org/) | Apache 2.0 | 数据湖表格式 + 流式写入 | 面向分析湖，非在线 CQRS 关系读模型 |

共同点：均为独立系统，不嵌入业务应用进程，也不把结果写回团队既有的 MySQL / PG 读表。

## 5. JVM 上的 CQRS 投影框架

这类框架的投影数据源决定了它们与 CDC Projection 的根本差异。

| 框架 | 许可证 | 投影数据源 | 直接消费业务表 binlog |
| --- | --- | --- | --- |
| [Axon Framework](https://developer.axoniq.io/axon-framework) | Apache 2.0 | 事件溯源 EventStore 的事件流 | 否 |
| [Eventuate / Tram CDC](https://eventuate.io/) | 主体 Apache 2.0 | Tram CDC 读取 outbox 的 `EVENTS` / `MESSAGE` 事件表 | 否 |
| [Akka Projection](https://doc.akka.io/docs/akka/current/stream/stream-projections.html) | BSL 1.1 | 持久化实体事件流 / Kafka；数据库 offset 仅为消费进度 | 否 |
| [Spring Modulith](https://docs.spring.io/spring-modulith/reference/) | Apache 2.0 | 事件外部化写入事件日志后再投递 | 否 |

主流 Java CQRS 框架都预设应用已采用事件溯源或 Transactional Outbox；没有框架直接面向「只有业务表和 binlog、没有领域事件日志」的既有系统。

## 6. CDC Projection 的差异化

| 维度 | 通用同步管道（Flink / SeaTunnel） | 流式物化视图产品 | CQRS 框架（Axon 等） | CDC Projection |
| --- | --- | --- | --- | --- |
| 形态 | 独立集群 | 独立数据库 / SaaS | 可嵌入库 | 可嵌入 Spring Boot 库 |
| 变更来源 | 任意 CDC | 任意 CDC | 领域事件 / outbox | 业务库 binlog CDC |
| 目标存储 | 任意 sink | 产品自有存储 | 由消费方实现 | 业务方自有的 MySQL / PG 读表 |
| 一致性 | 默认 at-least-once，XA 可加强 | 产品自身保证 | 取决于实现 | CAS 水位：幂等 / 旧写拒绝 / 整树事务 |
| 多源合并读模型 | 需自行开发 | 需建模 | 事件投影 | 内置 BASE / SUPPORT 源角色与目标树 |
| 自愈能力 | 依赖外部调度 | 产品内置 | 需自行实现 | 对账扫描 → 正常 Worker 重算 + 死信重放 |

核心定位表述：

> CDC Projection 面向未采用事件溯源、但需要构建 CQRS 读模型的 Spring Boot 团队：
> 消费业务库 CDC，以 CAS 水位协议把投影原子地写入自有 MySQL / PG 读表，
> 支持幂等、乱序安全、对账自愈与死信重放，无需引入独立计算集群或更换存储。

## 7. 适用与不适用

适合选择 CDC Projection：

- 业务库只有表与 binlog，没有事件溯源日志或 outbox 事件表；
- 读模型是团队自有 MySQL / PG 中的关系表，且需要多表合并、头表 + 1:N 行表；
- 希望投影能力随 Spring Boot 应用一起部署，不额外运维 Flink / Connect 集群；
- 需要明确的「旧水位拒绝、幂等收口、整树一致、对账兜底」语义。

更适合选择其他方案：

- 需要覆盖几十种异构数据源与目标、做通用 ETL：Flink CDC、SeaTunnel、Airbyte；
- 希望以独立流式数据库承载大规模增量物化视图：Materialize、RisingWave；
- 系统已全面采用事件溯源 / outbox，且团队熟悉对应模型：Axon、Akka Projection、Spring Modulith。
