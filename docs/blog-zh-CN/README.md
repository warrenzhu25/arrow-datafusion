> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](datafusion-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](datafusion-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”

> 一本面向软件工程师的 **独立成书版**（Standalone Book）技术专著。无需数据库编译器背景，也不需要翻开几万行 Rust 源码——只读这一本书，就能从第一性原理彻底掌握 Apache DataFusion 的整体架构、SQL 编译、逻辑与物理优化、异步向量化流、Hash Join / 分组聚合 / 外部溢写、内存治理、Trait 扩展体系以及生产调优与排障实战。

---

## 为什么写这本独立专著？

如果你写过 SQL、跑过 Spark 任务，或者用过 DuckDB 分析本地文件，你大概率对现代查询引擎的内部世界既熟悉又好奇：

- 同样一条 `SELECT ... JOIN ... GROUP BY ... ORDER BY ... LIMIT`，为什么经过优化器和 Parquet 五级裁剪后能快 **数十倍甚至上百倍**？
- 为什么默认批大小选在 **8192 行**？这与 CPU L2 缓存容量、缓存行和 SIMD 指令有什么权衡关系？
- 为什么 `HashJoinExec` 要用开放寻址加扁平 `next` 数组而不是 `HashMap<Key, Vec<usize>>`？`FairSpillPool` 如何靠一行公平除法公式防止多核排序互相饿死？
- 为什么 InfluxDB 3.0、GreptimeDB、OpenObserve、LanceDB 和 Apache Spark 加速层 Comet，都不约而同选择了同一个内核——**Apache DataFusion**？

本书以 **Apache DataFusion 57.0.0-dev**（Apache Arrow 60.2.0）为事实基准，用零门槛的硬件直觉、精确的容量与复杂度算术、严格的 ASCII 架构图以及贯穿全书的真实电商分析 SQL 追踪，把 DataFusion 每一层的核心数据结构、算法权衡与线上避坑经验彻底讲透。

---

## 全书阅读路线图（7 章核心专著 + 分类术语表）

| 章节 | 文件 | 核心主题 | 读完你将彻底掌握 |
| :--- | :--- | :--- | :--- |
| 第 00 章 | [00-why-datafusion.md](00-why-datafusion.md) | 为什么需要 DataFusion | 列存硬件物理学、Arrow `RecordBatch`/`Utf8View`、六大引擎全景对比、40+ Crate 模块化乐高架构与选型决策树 |
| 第 01 章 | [01-sql-to-logical-plan.md](01-sql-to-logical-plan.md) | 从 SQL 到逻辑计划 | `sqlparser-rs`、`SqlToRel` 与 `ContextProvider` 解耦、`LogicalPlan` 封闭枚举、`DFSchema`、`Expr`、`OuterReferenceColumn` 与 `Analyzer` 类型强转 |
| 第 02 章 | [02-query-optimizer-magic.md](02-query-optimizer-magic.md) | 查询优化器的魔法 | `TreeNode` 零拷贝重写、RBO 不动点调度器、27 条规则顺序兵法、六大核心改写规则与 Parquet 五级裁剪漏斗（`PruningPredicate`） |
| 第 03 章 | [03-physical-plan-and-vectorized-streams.md](03-physical-plan-and-vectorized-streams.md) | 物理执行与异步流式管线 | 8192 行 L2 缓存算术、`ExecutionPlan` 与 `SendableRecordBatchStream`、`EquivalenceProperties` 等价属性、三大搬运算子、DataFusion 57 `EnsureRequirements` 与双 Tokio Runtime 隔离 |
| 第 04 章 | [04-joins-aggregations-and-spilling.md](04-joins-aggregations-and-spilling.md) | Hash Join、分组聚合与内存溢写 | `JoinHashMapU32`、`OnceAsync`、动态过滤下推、`GroupValues`/`GroupsAccumulator`、`SkipAggregationProbe`、`ExternalSorter` 归并安全垫与 `FairSpillPool` 公平防饿死公式 |
| 第 05 章 | [05-extensibility-and-embedding-tradeoffs.md](05-extensibility-and-embedding-tradeoffs.md) | 极致可扩展性与嵌入权衡 | 六大 Trait 插槽、`TableProvider` 三态下推协议、`ScalarUDF`/`AggregateUDF` 性能陷阱、`ObjectStore` 缓存装饰器、五大工业界案例与三级分布式演进阶梯 |
| 第 06 章 | [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) | 生产调优、排障实战与深度 FAQ | 内存/并行度/溢写盘容量公式、15 项核心参数调优矩阵、`EXPLAIN ANALYZE` 逐项解读、六大线上故障根治与 Top 10 面试架构深度问答 |
| 术语表 | [glossary.md](glossary.md) | 核心术语分类速查 | 覆盖查询引擎、优化器、向量化执行、内存溢写与 Rust 异步习语的中英文对照、示例与章节索引 |

---

## 全链路架构全景图

贯穿本书的核心主线，是一条多表分析 SQL（`JOIN + WHERE + GROUP BY + COUNT(DISTINCT) + ORDER BY + LIMIT`）从纯文本蜕变为多核异步流式结果的完整旅程：

```text
  SQL 字符串 / DataFrame / Substrait / PromQL / InfluxQL
       │
       ▼  [第 01 章] DFParser (sqlparser-rs) → SqlToRel → Analyzer
  类型完备的 LogicalPlan (带 DFSchema 与 Expr 表达式树)
       │
       ▼  [第 02 章] TreeNode + Optimizer (27 条 RBO 规则不动点迭代)
  精瘦 LogicalPlan (列裁剪 + 谓词下推 + 去相关 + Distinct 改写)
       │
       ▼  [第 03 章] DefaultPhysicalPlanner + PhysicalOptimizer
       │             (JoinSelection / FilterPushdown / EnsureReq)
  多核并行 ExecutionPlan (自动补齐 Repartition / Parallel Sort / TopK)
       │
       ▼  [第 03/04 章] ExecutionPlan::execute(partition, TaskContext)
       │               FairSpillPool + DynamicFilter + Parquet 5级裁剪
  SendableRecordBatchStream (Tokio 异步流，8192 行/批 Arrow 列式数据)
```

---

## 推荐阅读方式

- **系统通读（推荐）**：按 `00 → 01 → 02 → 03 → 04 → 05 → 06` 顺序完整精读，建立自顶向下、环环相扣的现代查询引擎知识体系。
- **架构选型与嵌入式开发速查**：重点精读第 `00`、`05`、`06` 章，快速掌握竞品边界、Trait 扩展契约与生产容量规划。
- **线上调优与排障应急**：直奔第 `06` 章的容量公式、`EXPLAIN ANALYZE` 指标解读与六大故障清单，再按需回查第 `02`–`04` 章底层原理。

读完本书后，如果你希望进一步逐行对照真实 Rust 仓库代码验证实现细节，可以无缝衔接配套的源码导读系列：[../study-guide/README.md](../study-guide/README.md)。
