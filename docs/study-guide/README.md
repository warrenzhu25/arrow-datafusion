> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/datafusion-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/datafusion-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](datafusion-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](datafusion-study-guide-zh-CN.epub)

# Apache DataFusion 原理与核心源码深度导读

> **源码基准**：Apache DataFusion `57.0.0-dev`（commit `f0eac78`，Rust 2024 Edition，Apache Arrow `60.2.0`）。
> 本文档所有架构描述、文件路径、行号与代码片段均直接取材于本地克隆仓库，力求做到“大白话讲透原理 + 源码级精准定位”。

---

## 为什么值得精读 Apache DataFusion？

过去十年，大数据与分析型数据库圈有一个明显的演进趋势：从“大而全的单体数据库”走向“可插拔的查询引擎内核”。在 Java/JVM 生态里，Spark SQL（Catalyst + Tungsten）和 Presto/Trino 曾是绝对主角；而在云原生、Rust 与 Apache Arrow 成为新一代数据基础设施底座的今天，**Apache DataFusion** 已经成为事实上的“开源查询引擎乐高积木”。

如果你听过以下项目，它们底层或多或少都运行着 DataFusion：

- **Apache DataFusion Comet / Auron**：用 DataFusion 作为 Spark 的原生向量化执行加速层，替代 JVM 侧的 Tungsten 执行器。
- **InfluxDB 3.0 / GreptimeDB / OpenObserve**：新一代时序与可观测性数据库，直接把 DataFusion 当作 SQL 解析、优化与向量化执行内核。
- **LanceDB / Delta-rs / Iceberg-rust**：现代湖仓与向量存储引擎，通过实现 `TableProvider` 快速获得完整的 SQL 查询能力。

DataFusion 的核心定位非常清晰：**它不是一个打包好的分布式数据库，而是一个以 Apache Arrow 为原生内存格式、基于 Rust 异步流（Async Stream）构建、每一层都高度可扩展的嵌入式查询引擎库**。读懂它的源码，不仅能理解现代向量化查询引擎的完整链路（Parser -> LogicalPlan -> Optimizer -> PhysicalPlan -> Vectorized Execution），还能学到大量 Rust 在高性能系统编程中的经典范式。

---

## 阅读路线图

本系列共 6 篇深度文章 + 1 份核心术语表，建议按顺序阅读，也可以按需跳读：

| 章节 | 文件 | 核心主题 | 适合解决的问题 |
| :--- | :--- | :--- | :--- |
| 第 01 篇 | [01-query-lifecycle-sql-to-recordbatch.md](01-query-lifecycle-sql-to-recordbatch.md) | 端到端查询生命周期 | 一条 SQL 怎么变成最终的 Arrow `RecordBatch`？ |
| 第 02 篇 | [02-logical-plan-expr-and-optimizer-rules.md](02-logical-plan-expr-and-optimizer-rules.md) | 逻辑计划、表达式与优化器 | `TreeNode` 重写框架和核心逻辑优化规则如何工作？ |
| 第 03 篇 | [03-physical-plan-streams-and-partitioning.md](03-physical-plan-streams-and-partitioning.md) | 物理计划、异步流与分区调度 | Pull 模式异步流、`RepartitionExec` 和 `EnsureRequirements` 怎么协作？ |
| 第 04 篇 | [04-vectorized-operators-hash-join-and-aggregation.md](04-vectorized-operators-hash-join-and-aggregation.md) | 核心向量化算子剖析 | Hash Join、两阶段 Hash 聚合与外部归并排序底层如何实现？ |
| 第 05 篇 | [05-memory-pool-spilling-and-parquet-scan.md](05-memory-pool-spilling-and-parquet-scan.md) | 内存池、落盘与 Parquet 裁剪 | 内存不够怎么优雅 Spill？Parquet 如何跳过 99% 无关数据？ |
| 第 06 篇 | [06-extensibility-tableprovider-udf-and-lessons.md](06-extensibility-tableprovider-udf-and-lessons.md) | 扩展机制与架构取舍 | 如何通过 `TableProvider`/UDF/规则扩展 DataFusion？与 DuckDB/Spark 怎么选？ |
| 术语表 | [glossary.md](glossary.md) | 查询引擎与 Rust 异步术语表 | 遇到 Volcano、`Pin<Box<dyn Stream>>`、`Arc` 等词随时查阅 |

---

## Workspace Crate 地图：模块化设计一览

打开仓库根目录的 `Cargo.toml`（第 5–60 行），你会发现 DataFusion 并不是一个巨型单 crate，而是被拆分成 40 多个职责极其单一的 workspace member。这种拆分不仅加快了 Rust 的增量编译速度，更重要的是允许下游项目按需只引入其中几层（比如只引入 `datafusion-expr` 做表达式表示，或者只引入 `datafusion-physical-plan` 复用算子）。

核心 crate 的分层依赖关系如下：

| 分层 | 核心 Crate 路径 | 主要职责 |
| :--- | :--- | :--- |
| 基础设施层 | `datafusion/common`、`datafusion/common-runtime` | 通用错误类型 `DataFusionError`、`DFSchema`、`ScalarValue`、`TreeNode` 遍历重写框架、Tokio 运行时辅助 |
| SQL 前端层 | `datafusion/sql` | 封装 `sqlparser-rs`，通过 `SqlToRel` 将 SQL AST 翻译为 `LogicalPlan` |
| 逻辑表达层 | `datafusion/expr`、`datafusion/expr-common` | 定义 `LogicalPlan`、`Expr`、`ScalarUDF`、`AggregateUDF` 等核心逻辑抽象 |
| 逻辑优化层 | `datafusion/optimizer` | 包含 `Analyzer`（类型推导与语义校验）与 `Optimizer`（近 30 条等价重写规则） |
| 物理表达与算子层 | `datafusion/physical-expr`、`datafusion/physical-plan` | 物理表达式求值、`Partitioning` 分区定义、`ExecutionPlan` 与所有向量化执行算子 |
| 物理优化层 | `datafusion/physical-optimizer` | `JoinSelection`、`FilterPushdown`、`EnsureRequirements`（分布与排序约束）等物理改写 |
| 运行时与数据裁剪层 | `datafusion/execution`、`datafusion/pruning`、`datafusion/session` | `MemoryPool`、`DiskManager`、`SendableRecordBatchStream`、`PruningPredicate`、`TableProvider` |
| 数据源层 | `datafusion/datasource`、`datafusion/datasource-parquet`（及 csv/json/avro/arrow） | 统一的 `DataSourceExec` 抽象，以及针对 Parquet/CSV 等格式的扫描与下推实现 |
| 门面与整合层 | `datafusion/core` | 将所有模块组装成 `SessionContext`、`SessionState`、`DataFrame` 与 `DefaultPhysicalPlanner` |
| 内置函数库 | `datafusion/functions`、`functions-aggregate`、`functions-window`、`functions-nested` | 标量、聚合、窗口及嵌套类型（List/Struct/Map）内置函数集合 |

---

## 横向对比：DataFusion vs Spark vs DuckDB vs ClickHouse

为了在开始读源码前建立准确的坐标系，我们先从定位、内存格式、执行模型与扩展性四个维度，把 DataFusion 放进现代 OLAP 引擎版图中做一次横向对比：

| 对比维度 | Apache DataFusion | Apache Spark SQL (Catalyst/Tungsten) | DuckDB | ClickHouse |
| :--- | :--- | :--- | :--- | :--- |
| **核心定位** | 嵌入式、可插拔查询引擎库 | 分布式大数据批/流计算引擎 | 进程内嵌入式分析型数据库 | 分布式列式 OLAP 数据库服务 |
| **实现语言** | Rust | Scala / Java（JVM） | C++ | C++ |
| **内存数据格式** | 原生 Apache Arrow `RecordBatch` | 自定义 `UnsafeRow`（堆外二进制行存） | 自研列式 `DataChunk`（2048 行向量） | 自研列式 `Block` / `IColumn` |
| **执行模型** | Pull-based 异步流（Tokio `Stream`） | Whole-Stage Codegen + Volcano 迭代 | Push-based 向量化流水线（Morsel-Driven） | Pull/Push 混合异步图执行（Processors） |
| **分布式能力** | 内核专注单机多核；分布式由 Ballista / 上层框架扩展 | 原生分布式（Driver + Executor + Shuffle） | 单机多核为主 | 原生分布式（Shard + Replica + Distributed 表） |
| **存储引擎** | 无内置私有存储，专注开放格式（Parquet/Iceberg 等） | 无内置存储，对接 HDFS/S3/Iceberg/Delta | 自研单文件列存格式（`.duckdb`），也直读 Parquet | 自研高性能 MergeTree 家族存储引擎 |
| **扩展难度** | **极低**：Trait 清晰，几乎每一层都可替换 | 中等：扩展 Catalyst 规则容易，改 Tungsten 难 | 中等：通过 C++ Extension 机制扩展 | 较高：偏向完整数据库产品而非嵌入式库 |

**一句话总结 DataFusion 的独特生态位**：

- 如果你要做一个独立部署的实时数仓，直接上 **ClickHouse**；
- 如果你要在单机 Python/笔记本里零运维跑分析，**DuckDB** 开箱体验极佳；
- 如果你要跑跨几百台机器的超大规模 ETL，**Spark** 依然是行业标准（甚至可以挂上 DataFusion Comet 加速）；
- 如果你在构建**自己的数据库、湖仓引擎、流批工具或领域专用查询系统**，想用 Rust 直接拥有一个 Arrow 原生、可任意定制 SQL 规则和物理算子的执行内核，**Apache DataFusion 几乎是目前最好的选择**。

接下来，我们进入第一篇：[01-query-lifecycle-sql-to-recordbatch.md](01-query-lifecycle-sql-to-recordbatch.md)，从一条 SQL 字符串出发，顺着源码完整走一遍它的生命周期。
