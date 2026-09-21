# CDC 投影通用目标表驱动架构设计方案

## 1. 文档定位

本文记录已经落地的目标表驱动架构。它解释当前 CDC 投影框架的语义、边界和实现映射，面向框架设计者、接入方和评审人。

当前实现采用单一链路：`ProjectionDefinition` 作为 DSL 前端，`ProjectionGraph` 作为中间表示，`JdbcProjectionPlan` 作为 JDBC 运行时计划。标准投影在启动期完成图校验、schema 内省和执行计划编译。

运行时由 `IncrementalAggregateJdbcLoader`、`AggregateJdbcSnapshotLoader` 与 `AggregateJdbcQueryWriter` 执行，Redis 通知、任务缓冲、Worker 租约与跨实例快照共享保持独立的运行时职责。

## 2. 设计动机

架构已经从头表、明细表、扩展表等领域化命名，收敛到目标节点与显式源角色。每个独立读模型只对应一个根目标，根下可包含递归子目标树。

这套模型解决了三个核心问题：

1. 目标读表、唯一键、列规则和写入策略成为一等公民。
2. 源表以 `BASE`、`SUPPORT` 表达职责，关联键、优先级和列合并语义可校验；1:N 明细关系由 childTarget 树结构表达。
3. 运行时只消费 `ProjectionGraph` 和 `JdbcProjectionPlan`，不再依赖独立的投影配置模型。

## 3. 设计原则

### 3.1 目标表优先

投影首先声明要写入的读表、唯一键、租户列、水位列和列规则，再声明哪些源绑定参与构建该目标。

### 3.2 源角色显式化

| 角色 | 位置 | 默认语义 |
| --- | --- | --- |
| `BASE` | 根目标和每个 childTarget | 当前读表行的主数据来源，1:1，删除时移除对应读表行。 |
| `SUPPORT` | 根目标和每个 childTarget | 当前读表行的补充字段来源，1:1，可多个；新增或更新合并列，删除时退化全量重算并让缺失列置空。 |

父目标与 childTarget 之间是 1:N。这个关系由 `childTarget(...)` 树结构表达，而不是由源角色或基数枚举表达。每个 childTarget 自身同样必须有一个 BASE，并可拥有多个 SUPPORT 和递归 childTarget。

### 3.3 语义进入图模型

关联键、优先级、合并策略、增量策略、转换链和 childTarget 拓扑都由 `ProjectionGraph` 显式承载。BASE 与读表行固定 1:1；SUPPORT 与读表行固定 1:1；父目标到 childTarget 固定 1:N。运行时不再从表名或业务命名推断这些语义。

## 4. 当前架构

```text
ProjectionDefinition
    -> ProjectionGraph
    -> DdlIntrospectionService
    -> JdbcProjectionPlanCompiler
    -> JdbcProjectionPlan
    -> IncrementalAggregateJdbcLoader / AggregateJdbcSnapshotLoader
    -> AggregateJdbcQueryWriter
```

`ProjectionDefinitionAutoConfiguration` 扫描所有 `ProjectionDefinition` Bean，并为每个 Bean 注册 `MappingProjectionDescriptor`、增量优先 Loader 和查询库 Writer。

`DataSourceResolver` 提供源侧数据源，`QueryDataSourceResolver` 提供查询侧数据源。默认两者相同；读写分离应用通过自定义查询侧解析器拆开二者。`DdlIntrospectionService` 按同一规则分别读取源 schema 和目标 schema。

## 5. 核心对象

### 5.1 `ProjectionGraph`

一份不可变的投影图，包含投影编码、驱动、水位策略、schema 策略、根目标和运行策略。一个图只包含一个根 `TargetNode`。

### 5.2 `TargetNode`

表示一张读表，包含 schema、table、唯一键、租户列、版本列、源绑定、列规则、子目标、合并策略和增量策略。`children` 表示同一读模型内部的目标树，不代表独立任务。

### 5.3 `SourceBinding`

描述源表如何参与当前目标节点，包括 role（BASE 或 SUPPORT）、关联键、优先级和排除列。

### 5.4 `ColumnRule`

描述目标列如何由源列和转换链生成，并携带空值策略、写入策略与优先级。

## 6. DSL 到运行时的映射

| DSL | 图模型 |
| --- | --- |
| `target(...)` | 根 `TargetNode`，且一个定义只能存在一个。 |
| `childTarget(...)` | 子 `TargetNode`，可递归，可多个。每个子节点与父节点是 1:N。 |
| `base(...)` | 当前节点的 `BASE` 源绑定；根目标和每个 childTarget 都必须恰好一个。 |
| `support(...)` | 当前节点的 `SUPPORT` 源绑定；根目标和 childTarget 均可声明多个。 |
| `column(...)` | `ColumnRule`。 |
| `watermark(...)`、`schema(...)`、`runtime(...)` | 图级策略。 |

多个独立读模型通过多个 `ProjectionDefinition` Bean 表达，每个 Bean 使用独立 `projectionCode`。不再将多个根目标拆成派生编码。

## 7. 运行时语义

标准 Loader 先尝试事件快照，再在缺失时以源库只读事务构建完整目标树。Writer 在查询库事务内写根目标和全部子目标，并推进水位三元组。

`MergePolicy` 决定 BASE 与 SUPPORT 写入同名列时的冲突处理，默认 `PRIMARY_WINS`。`IncrementalPolicy` 决定节点增量动作，默认 `UPSERT_ROW`。`IncrementalRouter` 根据显式源角色和事件类型选择增量路径：BASE 变更更新当前目标行，BASE 删除删除目标行，SUPPORT 变更合并补充列，SUPPORT 删除退化全量重算。

## 8. 已实现的静态校验

构建 `ProjectionDefinition` 时会校验投影编码、唯一根目标、每个节点恰好一个 BASE、SUPPORT 可多个、关联键及 childTarget 图结构。启动期 schema 内省后，JDBC 计划编译还会依据实际源表和读表列确定可写列。

## 9. 风险与边界

1. 一个定义只承载一个独立读模型。需要不同任务、不同重建节奏或不同读表事务边界时，应拆分为多个 Bean。
2. 子目标共享根任务和事务，不能把它们当作独立异步工作单元。
3. 复杂外部富化可改用手写 SPI，但不自动获得标准增量快照路径。
4. 下游使用旧投影配置模型时需要迁移到 Java DSL，本架构不保留过渡桥接层。
