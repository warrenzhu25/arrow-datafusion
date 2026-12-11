# 05 极致可扩展性与嵌入权衡：如何用 TableProvider/UDF/ObjectStore 打造自己的数据库

前四章我们走完了 DataFusion 从 SQL 解析、逻辑优化、异步流式执行到内存溢写的全部核心链路。现在，我们终于可以回答那个最根本的架构问题：

**如果你是一名系统架构师，准备基于 DataFusion 打造自己的数据库、分析引擎或查询加速层，它究竟开放了哪些插槽，又在什么时候应该跳出单机 DataFusion 转向分布式架构**？

---

## 一、前置背景知识（零门槛）

在软件架构里，“扩展性”经常是一句空话。很多系统号称支持插件，但只允许你写个简单的自定义函数；一旦你想接入新的存储格式、改写优化规则，就得去 Fork 整个仓库改内核代码。

DataFusion 在 Rust 里通过 **Trait**（接口契约）把引擎的每一层都做成了可替换的插槽。作为嵌入式开发者，你最常打交道的四个核心插槽是：

1. **`ObjectStore`**（对象存储抽象）：屏蔽底层文件到底存在本地磁盘、AWS S3、Google Cloud Storage、Azure Blob 还是 HTTP 服务里，统一提供异步分片读取能力。
2. **`TableProvider`**（数据源提供者）：告诉引擎“我这张表有哪些列（Schema）、怎么把过滤条件和列裁剪传给我、以及如何吐出 Arrow 数据流”。无论底层是 Parquet、Kafka、PostgreSQL 还是你自研的时序存储引擎，只要实现它，就能直接被 SQL 查询。
3. **`UDF`**（用户自定义函数：标量、聚合、窗口、表函数）：让你用纯 Rust 写领域专属计算逻辑（比如地理围栏计算、日志正则解析、向量余弦相似度），直接以向量化方式原生跑在 Arrow 数组上，零序列化损耗。
4. **`OptimizerRule` 与自定义 `ExecutionPlan`**：允许你往逻辑优化器、物理优化器里塞入自己的改写规则，甚至发明全新算子（例如向量近邻检索算子、时间序列降采样算子）。

---

## 二、现有方案的痛点与竞品对比

很多团队在构建数据产品时，都曾经历过痛苦的“自研 vs 魔改”拉锯战：

- **从零手写查询引擎**：光是写完完整的 SQL 解析、子查询去关联、类型推导、谓词下推、Hash Join 和外排溢写，就需要一个 5–10 人的资深团队干 2–3 年，业务窗口期早就错过了。
- **Fork 一个大型单体数据库（如 ClickHouse / PostgreSQL / DuckDB）来魔改**：前期上手快，但一旦你为了私有存储格式改了内核代码，后续跟进上游社区升级就会变成一场维护噩梦。

看看不同方案作为“数据库底座”的对比：

| 方案 | 接入自有存储的成本 | 定制优化器与算子的能力 | 跨生态数据互通 | 长期维护与升级成本 |
| :--- | :--- | :--- | :--- | :--- |
| 嵌入 Apache DataFusion | 极低：实现 `TableProvider` 即可获得完整 SQL 与下推 | 极强：每一层都是公开 Trait，无需 Fork 内核 | 原生 Arrow，零拷贝对接 Python/Parquet/Flight | 低：以标准 Cargo 依赖形式升级 |
| 嵌入 DuckDB | 中等：可通过 Table Function 或 C++ Extension 接入 | 较弱：优化器与核心算子不面向深度替换 | 需通过 Arrow C Data Interface 转换 | 中等：适合“原样使用”，不适合深度拆改 |
| 集成 Velox | 较高：需自行搭配 SQL 前端与逻辑优化器 | 强：专注 C++ 向量化算子与执行层 | 需在 Velox Vector 与 Arrow 间转换 | 较高：C++ 依赖链与编译体系较重 |
| 基于 Spark SQL 扩展 | 中等：DataSource V2 接口成熟，但受限于 JVM | 强（Catalyst 规则丰富），但改 Tungsten 执行难 | 跨语言/跨进程序列化开销较大 | 中等：集群运维和 JVM 调优负担重 |

这就是为什么 InfluxDB 3（时序）、GreptimeDB（时序/分析）、OpenObserve（日志/链路）、LanceDB（多模态向量）、Apache Comet（Spark 加速）全部选择了同一个模式：**自己只专注把核心差异化存储与索引做到极致，把 SQL 解析、优化和向量化计算全部交给 DataFusion**。

---

## 三、核心设计原理与架构权衡

把这些扩展点串起来，你会看到一幅极其清晰的“可插拔架构分层图”：

```text
  ┌──────────────────────────────────────────────────────────┐
  │  用户查询入口：SQL / DataFrame / InfluxQL / PromQL / Substrait │
  └─────────────────────────────┬────────────────────────────┘
                                ▼
  ┌──────────────────────────────────────────────────────────┐
  │  [插槽 1] 自定义 Catalog & SchemaProvider（对接外部元数据）  │
  │  [插槽 2] 自定义 OptimizerRule（领域专属下推与改写）         │
  └─────────────────────────────┬────────────────────────────┘
                                ▼
  ┌──────────────────────────────────────────────────────────┐
  │  [插槽 3] 自定义 ScalarUDF / AggregateUDF / WindowUDF      │
  │  [插槽 4] 自定义 ExecutionPlan（如向量检索、时序插值算子）    │
  └─────────────────────────────┬────────────────────────────┘
                                ▼
  ┌──────────────────────────────────────────────────────────┐
  │  [插槽 5] 自定义 TableProvider（接管过滤下推、列裁剪、Limit）  │
  │  [插槽 6] 自定义 ObjectStore（S3 / GCS / 自研分布式存储）    │
  └──────────────────────────────────────────────────────────┘
```

在实际把 DataFusion 嵌入自家系统时，有三个最关键的架构权衡必须提前想清楚：

### 权衡 1：`TableProvider` 的下推协商机制（`supports_filters_pushdown`）

当优化器把一个 `WHERE` 条件推给你的自定义数据源时，你的数据源未必都能处理（比如你的存储索引只支持 `timestamp > X`，不支持复杂的正则匹配）。

DataFusion 设计了一套优雅的三态协商协议：
- **Exact**（完全支持）：数据源保证自己过滤得干干净净，引擎可以把上层的 `FilterExec` 彻底删掉。
- **Inexact**（粗粒度支持）：数据源只能做粗筛（比如按块或布隆过滤器跳过大部分数据，但仍有少量漏网之鱼），引擎会在上方保留 `FilterExec` 做二次精确过滤。
- **Unsupported**（不支持）：数据源直接忽略，全部交给引擎上层处理。

这个小小设计，让下游存储引擎可以用极少代码安全地实现渐进式下推优化，绝不会因为漏过滤而算错数据。

### 权衡 2：纯单机嵌入 vs 分布式扩展（何时该引入 Ballista / Spark / 自研分布式层？）

DataFusion 内核刻意不绑死任何一种分布式协议，因为不同系统的分布式形态天差地别：
- **轻量级多节点扇出**（Scatter-Gather）：很多时序和日志系统（如 OpenObserve、InfluxDB 3）把查询按时间片或租户拆成子任务，用 Apache Arrow Flight（基于 gRPC 的高速零拷贝流协议）分发给多个无状态 DataFusion Worker 并行算 Partial 聚合，最后在 Coordinator 节点汇总 Final 聚合。架构极简、延迟极低，不需要重型 Shuffle 集群。
- **完整分布式 Shuffle 执行**：如果你需要跑跨百台机器的 TB 级大表 Join 和复杂多阶段 ETL，单靠 Scatter-Gather 不够，此时需要引入分布式调度器——例如 **Apache DataFusion Ballista**（原生 Rust 分布式调度器），或者在已有的 **Apache Spark** 集群里挂载 **Apache DataFusion Comet** 插件（用 Spark 管调度与容错，用 DataFusion 跑单机向量化计算）。

### 权衡 3：版本演进速度与 API 稳定性

DataFusion 是一个非常活跃的社区项目，几乎每个月都在发新版本，内部 Trait 签名偶有演进。工程实践上，建议在你的系统与 DataFusion 之间包一层薄薄的适配层（Adapter），集中管理 `TableProvider`、UDF 注册与 `SessionConfig`，既能持续享受到社区带来的性能红利，又能把版本升级的改动面控制在最小范围。

---

## 四、性能收益与适用边界

### 核心收益总结

- **研发效率的降维打击**：几百行代码实现 `TableProvider` 和几个核心 UDF，就能让一个自研存储引擎在几周内拥有工业级 SQL、窗口函数、CTE、自动并行和防 OOM 溢写能力。
- **全链路零拷贝红利**：从对象存储读取 Parquet，到 DataFusion 向量化计算，再到通过 Arrow Flight RPC 发给下游 Python/BI 客户端，全程保持 Arrow 列式内存格式，CPU 真正花在计算上而不是序列化上。

### 适用边界（选型避坑指南）

- **如果你只是想做个人或团队单机 Ad-hoc 数据分析**：不需要嵌入开发，直接用 **DuckDB** 更省事。
- **如果你需要开箱即用的分布式高可用数仓产品**：直接部署 **ClickHouse**、**StarRocks** 或 **Trino**，不要为了用 DataFusion 而从头造一套分布式运维平台。
- **如果你正在用 Rust（或通过 Python/FFI 绑定）构建新一代数据基础设施、湖仓引擎、流批工具或 Spark 加速层**：**Apache DataFusion 就是当下最值得押注的开源查询引擎底座**。

---

## 五、下一步看源码

至此，你已经完整掌握了 Apache DataFusion 从顶层定位到底层执行与扩展的全部核心原理。接下来，你可以带着这张清晰的架构地图，直接切入扩展机制的源码导读，或从头精读整个源码系列：

- 扩展机制（`TableProvider` / UDF / 规则）与架构取舍源码导读：[../study-guide/06-extensibility-tableprovider-udf-and-lessons.md](../study-guide/06-extensibility-tableprovider-udf-and-lessons.md)
- 完整源码导读首页与术语表：[../study-guide/README.md](../study-guide/README.md) · [../study-guide/glossary.md](../study-guide/glossary.md)
