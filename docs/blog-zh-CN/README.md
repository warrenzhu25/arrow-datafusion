> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](datafusion-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](datafusion-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”

> 一本面向软件工程师的 **独立成书版**（Standalone Book）技术专著。无需数据库编译器背景，也不需要翻开几万行 Rust 源码——只读这一本书，就能从第一性原理彻底掌握 Apache DataFusion 的整体架构、SQL（结构化查询语言，Structured Query Language）编译、逻辑与物理优化、异步向量化流、Hash Join（哈希连接，借内存哈希表匹配关联键的算法）/ 分组聚合 / 外部溢写、内存治理、Trait（Rust 的接口/特性机制）扩展体系以及生产调优与排障实战。

---

## 为什么写这本独立专著？

如果你写过 SQL、跑过 Apache Spark（主流分布式大数据计算框架）任务，或者用过 DuckDB（轻量级进程内嵌入式分析数据库）分析本地文件，你大概率对现代查询引擎的内部世界既熟悉又好奇：

- 同样一条 `SELECT ... JOIN ... GROUP BY ... ORDER BY ... LIMIT`，为什么经过优化器和 Apache Parquet（主流开源列式存储文件格式）五级裁剪后能快 **数十倍甚至上百倍**？
- 为什么默认批大小选在 **8192 行**？这与 CPU L2（二级）缓存容量、缓存行和 SIMD（单指令多数据，Single Instruction Multiple Data，一条指令并行处理多份数据）指令有什么权衡关系？
- 为什么 `HashJoinExec`（哈希连接物理算子）要用开放寻址加扁平 `next` 数组而不是标准库 `HashMap<Key, Vec<usize>>`？`FairSpillPool`（公平溢写内存池）如何靠一行公平除法公式防止多核排序互相饿死？
- 为什么 InfluxDB 3.0、GreptimeDB、OpenObserve、LanceDB 和 Apache Spark 加速层 Comet，都不约而同选择了同一个内核——**Apache DataFusion**？

本书以 **Apache DataFusion 57.0.0-dev**（基于跨语言列式内存标准 **Apache Arrow 60.2.0**）为事实基准，用零门槛的硬件直觉、精确的容量与复杂度算术、严格的 ASCII 架构图以及贯穿全书的真实电商分析 SQL 追踪，把 DataFusion 每一层的核心数据结构、算法权衡与线上避坑经验彻底讲透。

---

## 全书阅读路线图（7 章核心专著 + 分类术语表）

| 章节 | 文件 | 核心主题 | 读完你将彻底掌握 |
| :--- | :--- | :--- | :--- |
| 第 00 章 | [00-why-datafusion.md](00-why-datafusion.md) | 为什么需要 DataFusion | 列存硬件物理学、Arrow `RecordBatch`（列式数据批次）/`Utf8View`（短串内联字符串视图）、六大引擎全景对比、40+ Crate（Rust 代码包）模块化乐高架构与选型决策树 |
| 第 01 章 | [01-sql-to-logical-plan.md](01-sql-to-logical-plan.md) | 从 SQL 到逻辑计划 | `sqlparser-rs`（SQL 解析库）、`SqlToRel`（语法树转关系代数器）与 `ContextProvider`（元数据上下文接口）解耦、`LogicalPlan`（逻辑计划）封闭枚举、`DFSchema`（带表名限定的列模式）、`Expr`（表达式树）、`OuterReferenceColumn`（关联子查询外层列引用）与 `Analyzer`（语义分析与类型强转器） |
| 第 02 章 | [02-query-optimizer-magic.md](02-query-optimizer-magic.md) | 查询优化器的魔法 | `TreeNode`（通用树重写接口）零拷贝重写、RBO（基于规则的优化，Rule-Based Optimization）不动点调度器、27 条规则顺序兵法、六大核心改写规则与 Parquet 五级裁剪漏斗（`PruningPredicate`，区间统计裁剪引擎） |
| 第 03 章 | [03-physical-plan-and-vectorized-streams.md](03-physical-plan-and-vectorized-streams.md) | 物理执行与异步流式管线 | 8192 行 L2 缓存算术、`ExecutionPlan`（物理执行计划）与 `SendableRecordBatchStream`（跨线程异步列式数据流）、`EquivalenceProperties`（等价与排序属性）、三大搬运算子、DataFusion 57 `EnsureRequirements`（分区与排序约束补齐规则）与双 Tokio（Rust 异步运行时）Runtime 隔离 |
| 第 04 章 | [04-joins-aggregations-and-spilling.md](04-joins-aggregations-and-spilling.md) | Hash Join、分组聚合与内存溢写 | `JoinHashMapU32`（紧凑哈希连接表）、`OnceAsync`（多核共享一次异步构建原语）、动态过滤下推、`GroupValues`/`GroupsAccumulator`（分组键表与向量化累加器）、`SkipAggregationProbe`（自动跳过局部聚合探测）、`ExternalSorter`（外部溢写排序器）归并安全垫与 `FairSpillPool` 公平防饿死公式 |
| 第 05 章 | [05-extensibility-and-embedding-tradeoffs.md](05-extensibility-and-embedding-tradeoffs.md) | 极致可扩展性与嵌入权衡 | 六大 Trait 插槽、`TableProvider`（自定义表接口）三态下推协议、`ScalarUDF`/`AggregateUDF`（标量/聚合用户自定义函数）性能陷阱、`ObjectStore`（统一对象存储接口）缓存装饰器、五大工业界案例与三级分布式演进阶梯 |
| 第 06 章 | [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) | 生产调优、排障实战与深度 FAQ | 内存/并行度/溢写盘容量公式、15 项核心参数调优矩阵、`EXPLAIN ANALYZE`（实测各算子耗时与行数的诊断命令）逐项解读、六大线上故障根治与 Top 10 面试架构深度问答 |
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

> **图注（首次出现术语速览）**：`DataFrame`（链式编程表操作 API）；`Substrait`（跨引擎的标准化查询计划序列化协议）；`PromQL` / `InfluxQL`（Prometheus 与 InfluxDB 的时序查询语言）；`DFParser`（DataFusion 封装的 SQL 解析器）；`DefaultPhysicalPlanner` / `PhysicalOptimizer`（逻辑转物理规划器与物理优化器）；`JoinSelection` / `FilterPushdown`（连接算法选择与过滤下推规则）；`Repartition`（数据重分区算子）；`TopK`（仅保留前 K 条结果的堆排序算子）；`TaskContext`（单次执行上下文）；`DynamicFilter`（运行时动态生成的过滤条件）。

---

## 推荐阅读方式

- **系统通读（推荐）**：按 `00 → 01 → 02 → 03 → 04 → 05 → 06` 顺序完整精读，建立自顶向下、环环相扣的现代查询引擎知识体系。
- **架构选型与嵌入式开发速查**：重点精读第 `00`、`05`、`06` 章，快速掌握竞品边界、Trait 扩展契约与生产容量规划。
- **线上调优与排障应急**：直奔第 `06` 章的容量公式、`EXPLAIN ANALYZE` 指标解读与六大故障清单，再按需回查第 `02`–`04` 章底层原理。

读完本书后，如果你希望进一步逐行对照真实 Rust 仓库代码验证实现细节，可以无缝衔接配套的源码导读系列：[../study-guide/README.md](../study-guide/README.md)。
