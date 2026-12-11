# 00 为什么需要 DataFusion：现代数据引擎的“乐高底座”与竞品对比

很多工程师第一次听说 Apache DataFusion 时，脑子里冒出的第一个问题往往是：“市面上已经有 Spark、ClickHouse、DuckDB 和 Presto 了，为什么还要再造一个查询引擎？”

答案其实藏在它的定位里：**DataFusion 从一开始就不是为了和你熟悉的单体数据库抢饭碗，而是为了帮你造出下一代数据库**。

---

## 一、前置背景知识（零门槛）

在讨论 DataFusion 之前，我们先花两分钟把两个高频概念讲透：**分析型查询引擎**（OLAP Engine）和 **列式内存格式**（Apache Arrow）。

### 1. 什么是查询引擎？

你可以把一个完整的数据库拆成两半：

- **存储层**：负责把数据安全地存到磁盘或对象存储（如 S3）里，管事务、管索引、管压缩。
- **计算层**（查询引擎）：负责接住用户发来的 SQL，理解你想查什么、设计最优的执行方案、调动多核 CPU 把数据算出来。

传统数据库（比如 MySQL、PostgreSQL、ClickHouse）把这两层紧紧焊死在一起。但在云原生时代，数据越来越多地以 Parquet、Iceberg、Delta 等开放格式躺在 S3 上，计算和存储彻底解耦。大家越来越需要一个**只专注把计算层做到极致、且可以自由拆装的独立引擎**。

### 2. 什么是 Apache Arrow？

以前，如果你用 Python 读了一份数据，想交给 Spark 算，再传给 C++ 写的机器学习库，每跨一次边界都要做一次“序列化 → 网络/进程传输 → 反序列化”。CPU 经常有 70% 以上的时间都在做格式搬运，而不是做计算。

Apache Arrow 制定了一套**跨语言的统一列式内存标准**。同一列的数据在内存里连续紧挨着摆放（比如一万个整数连续排在一起），不仅天然契合现代 CPU 的缓存行和 SIMD 向量指令，还能让 Rust、C++、Python、Java 之间**零拷贝**（Zero-Copy）直接共享同一块内存。

DataFusion 正是完全生长在 Apache Arrow 这块地基上的原生查询引擎。

---

## 二、现有方案的痛点与竞品对比

假设你今天是一家初创公司的架构师，要打造一款新一代时序数据库、日志分析平台，或者想给自家的数据湖加上高性能 SQL 查询能力。摆在你面前的常见选项都有各自的痛点：

1. **拿 Spark SQL 来改**？
   Spark 基于 JVM，冷启动慢、内存开销大、GC 抖动难以控制，而且它天生为“集群级离线批处理”设计，很难作为一个轻量库嵌进一个低延迟服务进程里。
2. **直接嵌一个 DuckDB**？
   DuckDB 是极其优秀的进程内分析数据库，单机跑 Parquet 和本地文件快得惊人。但它的设计目标是“开箱即用的完整数据库产品”：它有自己私有的内存列格式（DataChunk）和单文件存储格式（`.duckdb`），底层用 C++ 编写。如果你只是想用它查数据，它非常爽；但如果你想深度替换它的优化器规则、接入自定义分布式元数据、或者用 Rust 编写自定义算子无缝嵌入自家服务，你会发现它像一辆封好引擎盖的跑车——好开，但不好拆改。
3. **用 ClickHouse 或 Velox**？
   ClickHouse 是完整的分布式 OLAP 数据库服务，偏向独立部署，几乎不可能作为库嵌进别的系统；Meta 开源的 Velox 是非常强大的 C++ 向量化执行库，但它主打“纯执行层”（不自带完整 SQL 解析器和逻辑优化器），且 C++ 生态的构建与内存安全心智负担对很多团队来说门槛不低。

把这些主流引擎放在一张表里对比，DataFusion 的独特生态位立刻清晰起来：

| 对比维度 | Apache DataFusion | DuckDB | Apache Spark SQL | Velox | ClickHouse |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 核心定位 | 可嵌入、可拆装的查询引擎工具箱 | 进程内完整分析型数据库 | 分布式大数据计算平台 | C++ 向量化执行内核 | 独立部署的分布式 OLAP 数据库 |
| 实现语言 | Rust | C++ | Scala / Java（JVM） | C++ | C++ |
| 原生内存格式 | Apache Arrow | 自研 DataChunk | 堆外行存 UnsafeRow | 自研 Velox Vector | 自研 Block / Column |
| 自带 SQL 与优化器 | 完整自带，且逐层可替换 | 完整自带 | 完整自带（Catalyst） | 无（需配合 Presto/Spark） | 完整自带 |
| 定制与二次开发难度 | 极低（模块化 Trait 设计） | 中等（C++ Extension） | 中等（改执行层较难） | 较高（需自行拼接前端） | 较高（偏向单体产品） |

正是因为“**原生 Arrow + Rust 内存安全 + 每一层都可插拔**”这三个特质，过去几年里，一大批明星基础设施项目不约而同把 DataFusion 当成了自己的计算底座：

- **InfluxDB 3.0**：彻底重写存储与查询引擎，直接内嵌 DataFusion 提供 SQL 与高频时序分析能力。
- **GreptimeDB / OpenObserve**：新一代云原生时序与可观测性平台，省去从零手写优化器和执行器的数年研发成本。
- **Apache DataFusion Comet**：直接插进 Apache Spark 内部，把 Spark 的部分算子卸载到 Rust 编写的 DataFusion 上跑，绕开 JVM 瓶颈实现显著提速。
- **LanceDB / Delta-rs / Iceberg-rust**：现代湖仓与向量格式生态，只需对接极少接口，就能立刻获得完整 SQL 引擎能力。

---

## 三、核心设计原理与架构权衡

DataFusion 最核心的架构哲学可以用一句话概括：**把查询引擎做成可自由拼装的乐高积木，而不是一体成型的封闭产品**。

一条 SQL 进入 DataFusion 后，会依次经过六个清晰解耦的阶段：

```text
  SQL 文本
     │
     ▼  1. Parser（词法/语法解析）
    AST
     │
     ▼  2. Planner（绑定表结构与类型）
  LogicalPlan ──► 3. Analyzer & Optimizer（逻辑改写与优化）
     │
     ▼  4. PhysicalPlanner（选择具体算法）
  PhysicalPlan ─► 5. PhysicalOptimizer（分区、排序与下推校验）
     │
     ▼  6. Async Execution（多核异步向量化流水线）
  Stream<RecordBatch>（Apache Arrow 列式数据流）
```

在架构设计上，DataFusion 做了三个非常克制且清醒的权衡：

1. **放弃自研私有内存格式，全面押注 Apache Arrow**
   自研内存格式（如 DuckDB 或 ClickHouse）有时能针对特定场景压榨出额外的 10% 性能，但代价是与外部生态交互时必须做数据拷贝和转换。DataFusion 选择从输入到中间算子再到输出全程使用 Arrow `RecordBatch`，换来了与 Python、Parquet、Flight RPC 及各类湖仓格式的零拷贝互通。
2. **放弃内置私有存储引擎，拥抱开放数据源抽象**
   DataFusion 不发明自己的表文件格式，而是通过极简的接口（`TableProvider` 和 `ObjectStore`）对接 Parquet、CSV、JSON、S3、GCS 乃至用户自己的内存表或远程 RPC 服务。
3. **放弃内置集群调度，专注把单机多核做到极致**
   把单机执行内核和分布式调度解耦，意味着内核代码保持干净、轻量、无状态依赖。需要分布式时，上层可以接入 Ballista、Spark（通过 Comet）或自研分布式协调层。

---

## 四、性能收益与适用边界

### 它擅长什么？

- **单机多核向量化分析**：借助 Arrow 列式布局、Rust 无 GC 的零开销抽象以及 Tokio 多线程调度，在单机读取数十 GB Parquet 数据做聚合、过滤和 Join 时，性能与 DuckDB、ClickHouse 处于同一梯队。
- **极速构建领域专用数据库**：如果你要做日志引擎、指标库、联邦查询网关或嵌入式 BI 引擎，DataFusion 能帮你省下 80% 的底层编译器与执行器工作量，而且你可以按需只替换其中某一层（例如只加一条自己的优化规则，或只写一个自定义数据源）。

### 它的适用边界在哪里？

- **不适合直接替代高并发点查 OLTP 数据库**：它没有行锁、MVCC 事务日志和 B+ 树索引，不要拿它当 MySQL 用。
- **不自带开箱即用的分布式集群运维**：如果你的数据量达到几十 TB 且需要跨几百台机器自动容错、Shuffle 和资源隔离，单靠 DataFusion 核心库不够，你需要配合分布式调度框架（如 Spark + Comet、Ballista 或自建分布式层）。
- **不是零配置终端产品**：如果你只是数据分析师，想在命令行里敲两句 SQL 查本地 CSV，DuckDB 的开箱体验会更顺手；DataFusion 的主场是“被嵌入到系统和产品中”。

---

## 五、下一步看源码

如果你想对照真实仓库看看 DataFusion 如何把 40 多个模块拆成清晰的 Cargo Workspace，以及一条 SQL 在代码里如何跑通全程，可以继续阅读：

- 源码全景地图：[../study-guide/README.md](../study-guide/README.md)
- 端到端生命周期源码导读：[../study-guide/01-query-lifecycle-sql-to-recordbatch.md](../study-guide/01-query-lifecycle-sql-to-recordbatch.md)
