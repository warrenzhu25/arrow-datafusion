> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](datafusion-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](datafusion-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”

> 面向普通软件工程师的原理与架构设计系列。不需要数据库编译器背景，也不需要熟悉 Rust 异步编程——在打开源码之前，先把每一层的“为什么”和“怎么权衡”讲透。

---

## 为什么要先看这组原理博客？

如果你曾经写过 SQL、跑过 Spark 任务，或者用过 DuckDB 分析本地文件，你大概率对查询引擎的内部世界既熟悉又陌生：

- 同样一条 `SELECT ... JOIN ... GROUP BY ...`，为什么加一个过滤条件就能快上百倍？
- 为什么传统数据库一行一行处理数据会慢，而现代分析引擎偏爱按列分批处理？
- 为什么 InfluxDB 3、GreptimeDB、OpenObserve、Apache Comet 这些定位完全不同的系统，底层却不约而同选择了同一个内核——Apache DataFusion？

直接一头扎进几万行 Rust 源码，很容易迷失在 Trait 定义、泛型约束和 `Pin<Box<dyn Stream>>` 里。本系列博客旨在充当**源码前的原理导游**：用生活化的类比、清晰的 ASCII 架构图和横向竞品对比，先把现代 OLAP 查询引擎的通用套路与 DataFusion 的独特取舍讲明白。

---

## 阅读路线图

本系列共 6 篇，每篇都严格遵循同一条认知路径：**零门槛前置背景 → 现有方案痛点与竞品对比 → 核心设计原理与架构权衡 → 性能收益与适用边界 → 下一步源码入口**。

| 章节 | 文件 | 核心主题 | 你将搞懂的问题 |
| :--- | :--- | :--- | :--- |
| 第 00 篇 | [00-why-datafusion.md](00-why-datafusion.md) | 为什么需要 DataFusion | 为什么它是“数据库构建者的乐高底座”？与 DuckDB、Spark、Velox、ClickHouse 的本质差异 |
| 第 01 篇 | [01-sql-to-logical-plan.md](01-sql-to-logical-plan.md) | 从 SQL 到逻辑计划 | 词法与语法解析、AST、类型绑定、逻辑计划与表达式树如何协作 |
| 第 02 篇 | [02-query-optimizer-magic.md](02-query-optimizer-magic.md) | 查询优化器的魔法 | 谓词下推、列裁剪、常量折叠、Join 重排与 Parquet 分区剪枝如何让查询快百倍 |
| 第 03 篇 | [03-physical-plan-and-vectorized-streams.md](03-physical-plan-and-vectorized-streams.md) | 物理执行与异步流式管线 | 火山模型 vs 向量化流式执行、Arrow RecordBatch、多核并行与 Repartitioning |
| 第 04 篇 | [04-joins-aggregations-and-spilling.md](04-joins-aggregations-and-spilling.md) | Hash Join、分组聚合与内存溢写 | Hash Join vs Sort-Merge Join、两阶段聚合、MemoryPool 与防 OOM 的外部溢写机制 |
| 第 05 篇 | [05-extensibility-and-embedding-tradeoffs.md](05-extensibility-and-embedding-tradeoffs.md) | 极致可扩展性与嵌入权衡 | 如何靠 `TableProvider`、UDF、自定义规则和 `ObjectStore` 拼出自己的数据库，以及何时需要分布式 |

---

## 全链路全景图（先建立直觉）

贯穿本系列的核心主线，就是一条 SQL 从纯文本变成高速流式结果数据的完整旅程：

```text
  SQL 字符串
      │
      ▼  [第 01 篇] 词法/语法解析
  AST (抽象语法树)
      │
      ▼  [第 01 篇] 绑定 Schema & 类型推导
  LogicalPlan (逻辑计划：表达“要算什么”)
      │
      ▼  [第 02 篇] Analyzer + Optimizer 规则改写
  Optimized LogicalPlan (更轻、更早过滤、更少列)
      │
      ▼  [第 03/04 篇] 物理规划 + 物理优化
  PhysicalPlan (物理计划：决定“具体怎么算”)
      │
      ▼  [第 03/04 篇] 多核异步拉取执行
  Stream<RecordBatch> (Apache Arrow 列式内存批流)
```

读完这 6 篇后，你可以无缝衔接配套的源码导读 [../study-guide/README.md](../study-guide/README.md)，带着清晰的架构地图逐层验证每一处实现细节。
