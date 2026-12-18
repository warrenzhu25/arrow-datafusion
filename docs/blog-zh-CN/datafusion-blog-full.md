# Apache DataFusion 原理与架构设计（完整单页版）

> 本文件由分章原理博客自动汇总，适合在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [datafusion-blog-zh-CN.epub](datafusion-blog-zh-CN.epub)；理解原理后可继续阅读 [源码导读系列](../study-guide/README.md)。

## 目录

- [Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”](#part-0)
- [00 为什么需要 DataFusion：现代数据引擎的“乐高底座”与架构全景](#part-1)
- [01 从 SQL 到逻辑计划：词法语法解析、Schema 绑定与表达式树](#part-2)
- [02 查询优化器的魔法：RBO 不动点引擎、核心改写规则与 Parquet 五级裁剪](#part-3)
- [03 物理执行与异步流式管线：RecordBatch 流水线、等价属性与多核分区调度](#part-4)
- [04 Hash Join、分组聚合、外部排序与内存溢写：如何在有限内存下安全跑完大表查询](#part-5)
- [05 极致可扩展性与嵌入权衡：如何用 TableProvider、UDF 与 ObjectStore 打造自己的数据库](#part-6)
- [06 生产调优、排障实战与深度 FAQ：容量算账、EXPLAIN ANALYZE 与架构十问](#part-7)
- [术语表：查询引擎、优化器、向量化执行与 DataFusion 核心术语速查](#part-8)

---

<a id="part-0"></a>

## Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”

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


---

<a id="part-1"></a>

## 00 为什么需要 DataFusion：现代数据引擎的“乐高底座”与架构全景

很多软件工程师第一次听说 Apache DataFusion 时，脑子里冒出的第一个问题往往是：“市面上已经有 Apache Spark、ClickHouse（开源分布式列式分析数据库）、DuckDB、Trino（分布式联邦 SQL 查询引擎）和 Polars（Rust 编写的极速 DataFrame 处理库）了，为什么还要再造一个查询引擎？”

答案藏在它与众不同的定位里：**DataFusion 从一开始就不是为了和你熟悉的单体数据库抢饭碗，而是为了帮你造出下一代数据库。**

如果你要开一家餐厅，DuckDB 是一辆随时能上路的精致餐车，ClickHouse 是一座装修完备的连锁中央厨房，而 DataFusion 是一套工业级标准化的商用厨电模块——炉灶、冷链、排风、切菜机全部按统一接口拆好，你可以直接拎走整套，也可以只挑出“智能排单系统”和“高速切配流水线”，焊进你自己独创的烹饪工艺里。

本章我们从零开始，先把现代分析型查询引擎的底层硬件直觉讲透，再横向对比主流引擎的架构取舍，最后把 DataFusion 的模块化全景图摊开在你面前。

---

## 一、从零建立前置直觉：存储与计算解耦、列存物理学与 Apache Arrow

在讨论 DataFusion 之前，我们需要先夯实三个现代数据系统的底层基石：计算与存储解耦、列式内存的硬件红利，以及 Apache Arrow 的零拷贝内存标准。哪怕你从未接触过数据库内核，只要理解了 CPU 缓存和数组内存布局，就能彻底看懂后面所有设计。

### 1. 数据库是如何被拆成两半的？

传统数据库（如 MySQL、PostgreSQL、Oracle）把**存储层**和**计算层**紧紧焊死在同一个进程里：

- **存储层**：负责把字节安全地写进磁盘页、维护 B+ 树（主流数据库用于有序检索的多路平衡树）索引、记录 WAL（Write-Ahead Logging，预写日志，先写日志再落盘以保证崩溃恢复）、处理事务锁与 MVCC（多版本并发控制，Multi-Version Concurrency Control）。
- **计算层（查询引擎）**：负责接住用户发来的 SQL，做语法解析、逻辑改写、代价估算、调动多核 CPU 跑过滤、连接和聚合。

在过去二十年里，这种紧耦合设计非常合理，因为数据都躺在本地昂贵的硬盘上，计算引擎必须贴近磁盘页。但进入云原生和对象存储时代后，格局彻底变了：海量分析数据不再锁在某台数据库的私有二进制文件里，而是以 **Apache Parquet**、**Apache Iceberg**、**Delta Lake**（后两者为主流开源湖仓表格式）、**Vortex**（Linux Foundation 旗下的新一代可扩展列式文件格式）等开放列式格式，安静地躺在 AWS S3（亚马逊云对象存储服务，Simple Storage Service）、Google Cloud Storage（简称 GCS，谷歌云对象存储）或本地对象存储上。

当存储变成开放标准后，行业立刻冒出一个迫切需求：**我们需要一个不绑定任何私有存储格式、只专注把 SQL 编译与多核向量化计算做到极致的独立内核，而且它必须足够轻量、模块化，能够像标准库一样直接嵌入任何系统。**

### 2. 为什么分析型查询偏爱“列存”？用硬件数字说话

假设我们有一张电商订单表 `orders`，共有 **1 亿行**、**20 个字段**（每行平均占 160 字节，整表约 16 GB）。现在业务方跑一条极其常见的分析查询：

```sql
SELECT SUM(amount) FROM orders WHERE region_id = 7;
```

这条查询只用到了 20 个字段里的 **2 个字段**：`region_id`（4 字节 `Int32`，32 位有符号整数）和 `amount`（8 字节 `Float64`，64 位双精度浮点数）。我们用现代 x86-64 / ARM64 CPU 的物理参数算一笔硬账：

- CPU 的 **L1 缓存行（Cache Line）** 大小固定为 **64 字节**。CPU 从主内存读数据时，最小搬运单位是 64 字节，哪怕你只要其中 4 个字节，内存控制器也必须把整条 64 字节缓存行拉进缓存。
- 访问 L1 缓存只需约 **1 ns**，L2 约 **4 ns**，L3 约 **15 ns**，而主内存（DRAM，动态随机存取存储器）访问高达 **80–100 ns**——差了两个数量级。

现在对比两种内存/存储布局：

```text
【行式布局（Row-Oriented）】每行 160 字节，20 列紧挨在一起
Row 0: [id|user|region_id|...|amount|...|note]  <-- 160 B
Row 1: [id|user|region_id|...|amount|...|note]  <-- 160 B
Row 2: [id|user|region_id|...|amount|...|note]  <-- 160 B
-> 读 1 亿行的 region_id + amount，每行跨越 1–2 条缓存行，
   硬件预取几乎把整张 16 GB 表拉进内存！
   总有效字节比仅 12 / 160 ≈ 7.5%。

【列式布局（Columnar）】同一列的所有值在内存中连续紧密排列
region_id 列: [7, 3, 7, 1, 7, 2, 9, 7, ...]     <-- 连续 400 MB
amount 列:    [99.5, 12.0, 45.0, ...]           <-- 连续 800 MB
-> 只需读取 400 MB + 800 MB = 1.2 GB，直接省去 92.5% 内存带宽！
   每条 64 B 缓存行装满 16 个连续 Int32，缓存利用率 100%！
```

更显著的加速来自 **SIMD**。现代 x86 CPU 普遍支持 256 位（AVX2）或 512 位（AVX-512）高级向量扩展指令集；ARM 平台中 NEON 为 128 位定长向量指令集，SVE/SVE2（可扩展向量扩展）支持 128–2048 位可变长向量寄存器。在列式连续数组上，CPU 一条指令就能同时比较 4、8 甚至 16 个 `Int32` 是否等于 `7`，生成位掩码（Bitmask，用 1 个比特标记一行是否命中），再直接对命中的 `Float64` 做向量化累加。加上连续内存触发硬件预取器（Hardware Prefetcher）提前把后续缓存行拉进 L1，列式向量化扫描的吞吐往往比传统逐行解释执行快 **10× 到 50×**。

### 3. 什么是 Apache Arrow？为什么它是 DataFusion 的“地基”？

在 Apache Arrow 诞生之前，数据生态面临严重的**序列化税（Serialization Tax）**：

- Spark 内部用自己的 `UnsafeRow`（紧凑二进制行格式）；
- Python Pandas（表格分析库）内部用 NumPy（数值数组库）和 Python 对象；
- 数据库客户端通过 JDBC/ODBC（Java 与通用数据库连接标准协议）逐行解包；
- C++ 机器学习框架又有自己的 Tensor（多维张量数组）布局。

数据每跨越一次进程或语言边界，就要经历一次“拷贝 → 序列化 → 传输 → 反序列化 → 重新分配内存”。据 Apache Arrow 早期设计文档与社区调研估算，在许多跨系统数据管道里，CPU 甚至有 **70%–80%** 的时间消耗在格式搬运与序列化上，而不是业务计算。

**Apache Arrow** 制定了一套跨语言的**统一列式内存规范**。在 Arrow 里，一批数据叫做一个 **`RecordBatch`**，由一个 `Schema`（列元数据）和一组等长的列数组 `Vec<ArrayRef>` 组成。每一列在内存中只由几块对齐的连续字节缓冲区（Buffer）构成：

```text
Arrow Int32Array（例如 [10, NULL, 30, 40]）：
  ├── Validity Bitmap（位图，1 bit/行）: [1, 0, 1, 1]  (第 1 行是 NULL)
  └── Values Buffer（64 字节对齐连续内存）: [10, 0, 30, 40]

Arrow Utf8View / StringView（现代变长字符串，每行固定 16B 视图）：
  ├── 短串 (≤ 12B): [len:4B | 内联字节直接存此:12B] (零指针跳转)
  └── 长串 (> 12B): [len:4B | 4B 前缀 | buf_idx:4B | offset:4B]
```

特别注意上面的 **`Utf8View`（StringView）**：在 DataFusion 57 中，SQL 字符串类型默认映射为 `Utf8View`（`sql_parser.map_string_types_to_utf8view = true`），Parquet 读取也默认启用视图类型（`parquet.schema_force_view_types = true`）。因为 12 字节以内的短字符串（如国家码、状态码、日期串）直接内联在 16 字节定长槽位里，而长字符串保留 4 字节前缀，做字符串比较和排序时绝大部分情况看一眼前 4 字节就能分出胜负，无需跳转访问主内存缓冲区，且切片/过滤时可以直接共享底层数据块而无需拷贝字节！

**Apache DataFusion 完全生长在 Arrow 之上**：从 Parquet 解码出的 `RecordBatch`，经过过滤、连接、聚合、排序，直到通过 Arrow Flight RPC（基于 Arrow 与 gRPC 的高性能列式网络传输协议）发给下游客户端，全程不换格式（免除跨组件格式序列化税），在进程内算子间与 FFI（外部函数接口，Foreign Function Interface，用于跨语言互调）边界可实现零拷贝共享（注：Parquet 磁盘解码及 Filter/Join 等算子产出新结果时仍需物化新数组）。

---

## 二、现有方案的痛点与主流查询引擎全景对比

假设你是一家技术公司的架构师，准备打造一款云原生时序数据库、实时日志分析平台、湖仓查询引擎，或者给自家数据平台加上嵌入式 SQL 计算能力。摆在你面前的常见方案各有痛点：

1. **拿 Apache Spark SQL 来改？**
   Spark 基于 JVM（Java 虚拟机，Java Virtual Machine），冷启动动辄数秒，内存占用高且面临 GC（垃圾回收，Garbage Collection）停顿抖动。它的 Catalyst（Spark 查询优化器框架）与分布式容错调度在百节点离线 ETL（数据抽取、转换与加载，Extract-Transform-Load）上无可替代，但它根本不是为了“作为轻量库嵌入一个低延迟微服务进程”而设计的。
2. **直接嵌一个 DuckDB？**
   DuckDB 是单机进程内分析的王者，C++ 编写，单机跑本地 Parquet 和 `.duckdb` 文件快得惊人。但它的定位是**开箱即用的完整数据库产品**：内部使用私有列格式 `DataChunk` 和私有单文件存储，其规则化多 Pass 优化器（配合 DPhyp，一种基于超图的动态规划多表连接重排算法）和执行管线高度紧耦合在 C++ 内核里。如果你只想“原样使用它查数据”，体验极佳；但如果你想用 Rust 深入替换优化器规则、把自家分布式索引下推协议嵌进扫描器、或者只复用它的逻辑优化层而不带存储层，就会发现它像一辆封好引擎盖的跑车——好开，但很难拆改。
3. **集成 Meta Velox？**
   Meta Velox 是极其强悍的 C++ 向量化执行库（驱动着 Prestissimo 与 Gluten 等原生加速引擎），但它的定位是**纯执行层**——不自带 SQL 解析器，也没有完整的逻辑优化器（需要外部系统传入 Substrait 或 Presto 计划），且 C++ 的依赖管理、内存安全与构建体系对很多团队而言心智负担较重。
4. **用 ClickHouse 或 Polars？**
   ClickHouse 是独立的分布式 OLAP（联机分析处理，Online Analytical Processing，面向大批量扫描聚合的分析型负载）数据库产品，围绕 MergeTree（日志结构合并树存储引擎家族）深度优化，几乎不可能作为嵌入式库拆开使用；Polars 是极速 DataFrame 库，主打 Python/Rust 数据科学交互体验，其 SQL 支持与多源扩展性（如任意自定义 Catalog 元数据目录、外部元数据、细粒度算子替换）并非面向“构建数据库产品”的底座定位。

把这六大引擎拆成两张清晰对照表（先看定位与内存格式，再看执行与扩展能力），DataFusion 的独特生态位立刻跃然纸上：

| 引擎 | 核心定位 | 实现语言 | 内部内存格式 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 可嵌入、可拆装的查询引擎底座 | Rust | 原生 Apache Arrow `RecordBatch` |
| DuckDB | 进程内完整分析数据库 | C++ | 自研 `DataChunk` |
| Apache Spark SQL | 分布式大数据批/流平台 | Scala / Java（JVM） | 二进制行格式 `UnsafeRow`（扫描侧支持列式向量化读取） |
| Meta Velox | C++ 向量化执行内核 | C++ | 自研 `Velox Vector` |
| ClickHouse | 独立部署分布式 OLAP 服务 | C++ | 自研 `Block` / `IColumn` |
| Polars | 极速 DataFrame 处理库 | Rust（Python 主入口） | Apache Arrow（自有封装） |

| 引擎 | 执行模型 | SQL 与优化器 | 内置存储与二次开发 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | Pull-based（下游按需拉取）异步向量化流（Tokio） | 完整自带，每层皆可替换 | 无私有存储；Trait 插槽定制极易 |
| DuckDB | Push-based Morsel-Driven（上游按数据块主动推送） | 完整自带，高度集成 | 自研 `.duckdb` + 开放格式；C++ Extension |
| Apache Spark SQL | Whole-Stage Codegen（全阶段代码生成）+ Volcano（经典逐行火山模型） | 完整自带（Catalyst） | 对接 HDFS（Hadoop 分布式文件系统）/S3/湖仓；改执行层较难 |
| Meta Velox | 同步向量化管线 | 无（依赖外部前端） | 无；需自行拼接前端 |
| ClickHouse | 异步有向图 Processors | 完整自带 | 自研 MergeTree 家族；偏向成品服务 |
| Polars | 流式/Push 向量化引擎 | DataFrame 主导，轻量 SQL | 无（直读 Parquet/CSV）；UDF（用户自定义函数）与 IO 插件 |

正是凭借 **“原生 Arrow + Rust 零 GC 内存安全 + 每一层都开放 Trait 插槽”** 这三张王牌，过去几年里，一大批基础设施明星项目不约而同把 DataFusion 选为计算内核：

- **InfluxDB 3.0**：彻底用 Rust 重写时序数据库内核，直接内嵌 DataFusion 提供标准 SQL 与高频时序分析，甚至把自家的 InfluxQL 也编译成 DataFusion `LogicalPlan` 复用全套后端。
- **GreptimeDB / OpenObserve**：新一代云原生时序与可观测性平台，分别把 PromQL 翻译器和自研日志倒排索引挂载在 DataFusion 的前端与存储下推接口上，省去 3–5 年的查询引擎研发成本。
- **Apache DataFusion Comet / Auron**：直接插进 Apache Spark 内部，把 Spark 的物理执行计划卸载到 Rust 编写的 DataFusion 向量化内核上执行，通过 Arrow C Data Interface（Arrow 的 C 语言级零拷贝内存交换标准）零拷贝回传 JVM，绕开 JVM GC 与行存瓶颈。
- **LanceDB / Delta-rs / Iceberg-rust**：现代湖仓与多模态向量存储生态，只需实现 `TableProvider` 与 `CatalogProvider`（目录管理接口），即可立刻拥有完整的 SQL 引擎与多级裁剪能力。

---

## 三、DataFusion 的核心架构哲学与模块化全景

DataFusion 最核心的架构哲学可以用一句话概括：**把查询引擎做成可自由拼装的乐高积木，而不是一体成型的黑盒成品。**

### 1. 端到端六阶段编译与执行流水线

一条 SQL 字符串进入 DataFusion 后，会依次穿越六个职责单一、边界清晰的阶段（后续第 01–04 章将逐层拆解其内部数据结构与算法）：

```text
  SQL 字符串 / DataFrame API / Substrait / 自定义 DSL
       │
       ▼  [阶段 1] 词法与语法解析 (datafusion-sql / sqlparser-rs)
  SQL AST (抽象语法树：仅关心语法合法性)
       │
       ▼  [阶段 2] 关系代数绑定 (SqlToRel + ContextProvider)
  未校验的 LogicalPlan (带 Expr 表达式树)
       │
       ▼  [阶段 3] 语义分析与逻辑优化 (datafusion-optimizer)
       │   ├── Analyzer: 类型强转、分组校验、子查询合法性检查
       │   └── Optimizer: 27 条 RBO 规则多轮不动点迭代
  Optimized LogicalPlan (更少列、更早过滤、子查询已去相关)
       │
       ▼  [阶段 4] 初始物理规划 (DefaultPhysicalPlanner)
  Initial ExecutionPlan (选择具体算子：HashJoin / Aggregate / Scan)
       │
       ▼  [阶段 5] 物理优化 (datafusion-physical-optimizer)
       │   ├── JoinSelection / FilterPushdown / DynamicFilter
       │   └── EnsureRequirements (自动补齐分区与排序约束)
  Optimized ExecutionPlan (多核并行可执行蓝图)
       │
       ▼  [阶段 6] 异步向量化流式执行 (Tokio + Arrow)
  SendableRecordBatchStream (默认 8192 行/批，Pull 模式背压拉取)
```

> **图注（首次出现术语速览）**：`DSL`（领域特定语言，Domain-Specific Language）；`AST`（抽象语法树，Abstract Syntax Tree）；背压（Backpressure，下游消费变慢时自动放缓上游生产的流控机制）。

### 2. Cargo Workspace 的分层乐高设计

打开 DataFusion 仓库（以 57.0.0-dev 为例），你会发现它并不是一个几十万行挤在一起的巨型单体库，而是被拆分成 **40 多个职责极其单一的 Rust Crate**。这种拆分带来两大工程红利：一是加快增量编译速度；二是允许下游项目**按需裁剪依赖**——比如 Comet 主要复用物理执行层，跳过 SQL 解析器；而某些 SQL 静态分析工具只引入 `datafusion-sql` 和 `datafusion-expr`，连 Tokio 和执行器都不需要。

核心分层地图如下：

```text
  ┌──────────────────────────────────────────────────────────────────┐
  │ 门面整合层: datafusion/core                                      │
  │   SessionContext / SessionState / DataFrame / PhysicalPlanner    │
  ├───────────────────────────────┬──────────────────────────────────┤
  │ 前端与逻辑层                  │ 物理与执行层                     │
  │  datafusion/sql               │  datafusion/physical-expr        │
  │   (DFParser, SqlToRel)        │  datafusion/physical-plan        │
  │  datafusion/expr              │   (ExecutionPlan, HashJoin,      │
  │   (LogicalPlan, Expr, UDF)    │    Aggregate, Sort, Repartition) │
  │  datafusion/optimizer         │  datafusion/physical-optimizer   │
  │   (Analyzer, Optimizer)       │   (EnsureRequirements, JoinSel)  │
  ├───────────────────────────────┴──────────────────────────────────┤
  │ 运行时、裁剪与数据源层                                           │
  │  datafusion/execution  (MemoryPool, DiskManager, Stream)         │
  │  datafusion/pruning    (PruningPredicate 区间裁剪引擎)           │
  │  datafusion/datasource + datasource-parquet/csv/json/avro        │
  │  datafusion/functions* (标量/聚合/窗口/嵌套内置函数库)           │
  ├──────────────────────────────────────────────────────────────────┤
  │ 基础设施层: datafusion/common & common-runtime                   │
  │   DataFusionError, DFSchema, ScalarValue, TreeNode, ConfigOptions│
  └──────────────────────────────────────────────────────────────────┘
```

> **图注（首次出现术语速览）**：`SessionContext` / `SessionState`（用户入口会话与底层配置状态）；`MemoryPool` / `DiskManager`（内存池配额管理器与临时溢写盘管理器）；`Avro`（开源行式二进制数据格式）；`ScalarValue`（单个标量常量值枚举）；`ConfigOptions`（引擎运行时配置项集合）。

### 3. 三个清醒且克制的架构取舍

优秀架构的精髓，往往不在于“做了什么”，而在于“克制地拒绝了什么”。DataFusion 做了三个非常清醒的边界取舍：

1. **放弃自研私有内存格式，全面押注 Apache Arrow**
   自研私有格式（如 DuckDB 的压缩向量或 ClickHouse 的列块）在某些单机微基准里可以多压榨出 10%–20% 的极限吞吐，但代价是跨系统数据交换必须反复拷贝转换。DataFusion 选择全程坚持 Arrow `RecordBatch`，换来了与 Parquet、Arrow Flight、Python/PyArrow、Spark（Comet）和湖仓生态的零拷贝无缝互通。
2. **放弃内置私有存储引擎，拥抱开放数据源与对象存储抽象**
   DataFusion 不发明新的 `.dfdb` 表文件格式，也不写 B+ 树或 WAL。它通过 `TableProvider`、`DataSource`（物理数据源抽象）和 `ObjectStore` 把“怎么存数据”完全交给下游，自己专心把针对 Parquet/CSV/JSON 及自定义数据源的列裁剪、谓词下推、Page Index（Parquet 页级最小/最大值索引）裁剪和动态过滤做到极致。
3. **放弃内置集群调度与容错，把单机多核做到极致**
   不同系统的分布式需求千差万别：可观测性日志系统需要轻量级的无状态 Scatter-Gather（先将查询扇出到多节点并行计算，再汇总结果）查询；数仓 ETL 需要跨百节点的 Shuffle（节点间按分区键重新洗牌分发数据）容错重试。把单机执行内核与分布式调度解耦，让 DataFusion 核心保持干净、毫秒级启动、无外部集群依赖；需要分布式时，上层可以接入 **Apache DataFusion Ballista**（基于 DataFusion 的分布式查询调度引擎）、**Spark + Comet**，或者基于 **Arrow Flight** 用几百行代码自建领域专属分布式协调层。

---

## 四、贯穿全书的实战案例：一条多表分析 SQL 的鸟瞰旅程

为了让后续每一章的原理都不流于纸面空谈，我们约定一条贴近真实生产业务的电商分析 SQL，作为贯穿全书的“解剖标本”：

```sql
SELECT
    u.region,
    COUNT(DISTINCT o.order_id) AS order_cnt,
    SUM(o.amount * (1.0 - o.discount)) AS net_revenue
FROM orders o
JOIN users u ON o.user_id = u.id
WHERE o.order_date >= DATE '2026-01-01'
  AND o.status = 'PAID'
  AND u.tier = 'VIP'
  AND o.amount > 10 * 5
GROUP BY u.region
ORDER BY net_revenue DESC
LIMIT 10;
```

假设 `orders` 是躺在 S3 上按天分区的 500 GB Parquet 大表（50 列，10 亿行），`users` 是一张 20 MB 的 Parquet 维表（30 列，20 万行），运行在一台 16 核、32 GB 内存的云主机上。

在接下来的章节里，你会亲眼看到这条 SQL 如何一步步脱胎换骨：

- **第 01 章（SQL 到逻辑计划）**：`sqlparser-rs` 把它切分为 AST；`SqlToRel` 查 Catalog 绑定 `orders` 与 `users` 的 `DFSchema`；`Analyzer` 自动补齐 `Int64` 与 `Float64` 的隐式类型转换，确保算术表达式类型严丝合缝。
- **第 02 章（查询优化器的魔法）**：`SimplifyExpressions`（常量折叠与表达式化简规则）把 `10 * 5` 折算为常量 `50`；`PushDownFilter`（过滤谓词下推规则）把四个 `WHERE` 谓词拆开（3 个推入 `orders`，1 个推入 `users`）；`OptimizeProjections`（列裁剪规则）把 80 列砍到必需的 9 列（`orders` 6 列 + `users` 3 列，其中过滤列在过滤后即被投影裁掉）；`SingleDistinctToGroupBy`（单列去重改写规则）把 `COUNT(DISTINCT o.order_id)` 改写为两层高效分组；`ListingTable`（基于目录文件列表的开放表抽象）分区剪枝先跳过 2026 年以前的全部目录文件，随后 Parquet 的 `PruningPredicate` 利用 Row Group（Parquet 水平行组切分单元）与 Page 统计信息继续裁剪。
- **第 03 章（物理计划与异步流）**：`JoinSelection` 发现过滤后的 `users` 估算体积远小于 `4 MiB`（或 `131,072` 行）广播阈值，果断选定 `CollectLeft`（将左表全量收集并广播给各分区的连接模式），并将 `users` 放在左表（Build 端，即构建内存哈希表的一侧）；`EnsureRequirements` 为 `orders` 扫描开启 16 核并行流，为聚合与排序自动补齐最小代价的 `RepartitionExec` 和并行 TopK 归并。
- **第 04 章（重型算子与内存溢写）**：`HashJoinExec` 用 `OnceAsync` 让 16 个核共享同一份 `JoinHashMapU32`，建完左表瞬间把 VIP `user_id` 边界通过 `DynamicFilter` 下推给 `orders` 的 Parquet 扫描器；两阶段 `AggregateExec` 用 `GroupValues` + `GroupsAccumulator` 向量化累加；`SortExec` 走空间 O(K)、时间 O(N log K) 的 TopK 堆路径（本例聚合后大区数极少，TopK 压力很小）；若显式配置 `FairSpillPool`（默认是 `UnboundedMemoryPool`，即不限制内存上限的内存池），Sort/Aggregate 等可溢写算子超限时优雅落盘，而 Hash Join Build 端不可溢写，超限时仍会返回 `ResourcesExhausted`（内存耗尽错误）。
- **第 05 章（极致可扩展性）**：如果 `orders` 不是 Parquet 而是你自研的分布式时序存储，或者你需要自定义 `net_revenue` 折扣 UDF，如何通过 `TableProvider`、`ScalarUDFImpl`（标量自定义函数实现接口）、`OptimizerRule`（逻辑优化规则扩展接口）和 `ObjectStore` 无缝嵌入。
- **第 06 章（生产调优、排障与深度 FAQ）**：在真实线上跑这条查询时，如何给 `target_partitions`、`batch_size`、`FairSpillPool` 算账定容量，如何读懂 `EXPLAIN ANALYZE` 揪出倾斜与 OOM（内存溢出，Out of Memory）陷阱，以及架构选型与面试级高频深度问答。

---

## 五、性能收益、适用边界与选型决策树

在投入时间深入细节之前，先把 DataFusion 的能力边界划清楚，避免“拿着锤子看什么都像钉子”：

### 它的甜点区（什么时候强烈推荐 DataFusion？）

- **构建数据库、湖仓引擎或可观测性平台**：你用 Rust（或通过 FFI/Python 绑定）开发自己的数据基础设施，需要工业级 SQL 编译器、向量化执行引擎和开放格式读取能力，且希望深度定制存储下推、自定义算子或方言。
- **云原生对象存储上的高并发分析**：数据以 Parquet/Iceberg/Delta 躺在 S3/GCS 上，需要利用 Rust 异步运行时并发预取分片、结合多级元数据裁剪实现亚秒级到秒级交互查询。
- **给既有大数据平台做原生加速**：类似 Comet/Auron，用 DataFusion 替换 JVM/Python 等慢速执行层，利用 Arrow 零拷贝实现数倍性能提升。

### 它的明确边界（什么时候不该只用 DataFusion？）

- **高并发点查与事务型 OLTP（联机事务处理，Online Transaction Processing，面向高并发短事务的业务库负载）**：它没有行级锁、B+ 树主键索引和事务日志，不要拿它替代 PostgreSQL/MySQL 处理每秒上万次单行订单更新。
- **分析师个人本地探索**：如果你只是数据分析师，想在笔记本终端里敲两句 SQL 查本地 CSV/Parquet，不需要写 Rust 嵌入代码，直接用 **DuckDB** 开箱体验更省心。
- **开箱即用的百节点分布式数仓**：如果你的团队需要直接部署一套带分布式容错、权限管理、副本同步的成品数仓，直接选 **ClickHouse**、**StarRocks**、**Trino** 或 **Snowflake**（均为成熟的分布式分析型数仓产品），不要为了用 DataFusion 而从头造一套分布式运维平台。

- **API 演进与升级规划（资深架构师必问）**：DataFusion 主版本迭代极快（几乎每月发版），且经常演进内部 Trait 签名并同步推进 Rust MSRV（Minimum Supported Rust Version，最低支持编译器版本）。生产嵌入团队务必在业务代码和 DataFusion 之间隔离一层薄适配层（Adapter crate），并在 CI（持续集成，Continuous Integration）中引入 `sqllogictest`（通过比对 SQL 输入与预期输出验证语义一致性的测试框架）回归套件守住核心 SQL 语义兼容性。

用一棵简洁的决策树收尾本章：

```text
你的核心诉求是什么？
  ├── 需要高并发事务点查 (OLTP) ────────► PostgreSQL / MySQL
  ├── 单机即开即用分析，无需深度定制 ───► DuckDB / Polars
  ├── 独立部署的成品分布式数仓服务 ─────► ClickHouse / StarRocks / Trino
  └── 嵌入自家系统 / 打造新数据库 / 定制引擎
        ├── 需完整 SQL+优化器+Arrow+Rust ► Apache DataFusion
        └── 已有 C++ 前端，只要纯执行层 ─► Meta Velox
```

建立好全局坐标系后，下一章 [01-sql-to-logical-plan.md](01-sql-to-logical-plan.md) 我们将正式推开 DataFusion 前端的大门，拆解一条 SQL 如何从纯文本变成类型严密、语义完备的 `LogicalPlan` 与 `Expr` 树。


---

<a id="part-2"></a>

## 01 从 SQL 到逻辑计划：词法语法解析、Schema 绑定与表达式树

当你把一条 SQL 字符串交给数据库时，在计算机眼里它只是一串毫无意义的 UTF-8 字节流。查询引擎做的第一件大事，就是把这串“人类自然语言风格的愿望单”，翻译成机器能够精确校验、等价推理和自动化改写的**结构化编译中间表示（IR，Intermediate Representation）**。

这一章，我们把 DataFusion 的整个前端链路彻底拆开：从 `SessionContext::sql` 接住字符串开始，经历 `sqlparser-rs` 词法语法解析、`SqlToRel` 关系代数翻译、`DFSchema` 元数据绑定、`Expr` 表达式树构建，直到 `Analyzer` 完成语义校验与隐式类型转换。读完本章，你将不用打开源码也能在脑海里还原出每个核心数据结构的真实模样。

---

## 一、零门槛前置背景：用编译器视角看懂 SQL 前端

哪怕你没有学过《编译原理》，也可以用“餐厅点菜与厨房派单”的直觉，迅速掌握四个高频核心概念。

### 1. 词法分析、语法分析与 AST（抽象语法树）

假设你在餐厅写了一张点菜单：“要一份微辣的宫保鸡丁，不要花生，再来两碗米饭。”
服务员的大脑会瞬间完成两步：

1. **词法分析（Tokenizing / Lexing）**：把连续字符切分成有意义的单词（Token），如 `SELECT`（关键字）、`user_id`（标识符）、`>`（运算符）、`100`（数字字面量）。
2. **语法分析（Parsing）**：按照 SQL 语法文法（Grammar）检查这些 Token 的排列顺序合不合法，并组装成一棵树——这就是 **AST（Abstract Syntax Tree，抽象语法树）**。

**AST 的核心特点是“只看语法，不懂语义”**。哪怕你写下：

```sql
SELECT age + 'hello' FROM non_existent_table WHERE 1 = 2;
```

只要括号配对、关键字顺序正确，AST 就能顺利生成。它根本不知道 `non_existent_table` 存不存在，也不知道 `age` 是整数而 `'hello'` 不能和整数相加。

### 2. 关系代数与 `LogicalPlan`（逻辑计划）

拿到语法树后，查询引擎必须把“怎么写出来的句子”翻译成“数学上要算什么”——这就是埃德加·科德（Edgar F. Codd）在 1970 年奠定的**关系代数（Relational Algebra）**。

SQL 的写法千奇百怪（子查询、CTE 即 `WITH` 公用表表达式、视图、别名、不同方言），但落到关系代数上，绝大多数分析查询都可以归约成少数几个标准算子的组合：

- **TableScan（扫描）**：从某张表读出原始数据。
- **Filter（选择 / σ）**：按布尔谓词筛掉不满足条件的行（对应 `WHERE` / `HAVING`）。
- **Projection（投影 / π）**：挑选需要的列，或计算派生表达式列（对应 `SELECT`）。
- **Join（连接 / ⋈）**：按连接条件把两张表拼在一起。
- **Aggregate（分组聚合 / γ）**：按 `GROUP BY` 键分组并计算 `SUM`/`COUNT`/`AVG` 等聚合值。
- **Sort / Limit**：按指定列排序并截取前 K 行。

由这些抽象节点拼成的树，就是 **LogicalPlan（逻辑计划）**。它严格只表达 **“要算什么（What）”**，绝不掺杂 **“怎么算（How）”**——它不关心底层文件是 Parquet 还是 CSV，也不关心 Join 到底走 Hash 还是排序归并，更不关心机器有 4 核还是 64 核。

### 3. `Expr`（表达式树）

`LogicalPlan` 搭的是“表级流水线骨架”，而挂在每个骨架节点内部的列级/行级计算公式，就是 **Expr（表达式树）**。例如 `o.amount * (1.0 - o.discount) > 50 AND o.status = 'PAID'` 本身就是一棵嵌套的树：

```text
                AND
               /   \
             >       =
           /   \   /   \
          *    50 status 'PAID'
        /   \
    amount   -
           /   \
         1.0  discount
```

叶子节点是列引用（`Column`）或字面量（`Literal`），内部节点是二元运算（`BinaryExpr`）或函数调用（`ScalarFunction`）。把公式也表示成树，优化器就能用同一套树遍历框架去折叠常量、化简布尔逻辑、甚至提取公共子表达式。

### 4. `SessionContext`、`SessionState` 与懒求值 `DataFrame`

在 DataFusion 里，用户写代码通常从三行开始：

```rust
let ctx = SessionContext::new();
let df = ctx.sql("SELECT ...").await?;   // 注意：此时尚未真正执行！
let batches = df.collect().await?;       // 此时才触发优化与流式执行
```

这三个角色分工极清晰：

- **`SessionContext`**：对外暴露的轻量会话句柄，内部通过 `Arc<RwLock<SessionState>>`（`Arc` 为多线程原子引用计数指针，`RwLock` 为并发读写锁）持有会话状态。它负责管理注册表、UDF、配置项和对象存储。
- **`SessionState`**：某次查询执行时的**不可变状态快照**（包含 `CatalogProviderList` 多目录列表、`ConfigOptions`、`Analyzer`、`Optimizer`、`QueryPlanner` 物理规划器接口、`RuntimeEnv` 持有内存池与磁盘/对象存储的运行时环境）。每次调用 `ctx.sql()` 时，会快速拍一份 `SessionState` 快照，确保查询执行过程中即使其他并发请求修改了会话配置或注册了新表，也不会干扰当前查询的确定性。
- **`DataFrame`**：懒求值（Lazy Evaluation）的查询构造器。调用 `ctx.sql(...)` 返回 `DataFrame` 时（除 `CREATE TABLE`、`SET` 等立即生效的 DDL 数据定义语言语句外），DataFusion **连优化器都还没跑，更没有读任何文件**——`DataFrame` 里只是安静地存着一份 `SessionState` 和未优化的 `LogicalPlan`。用户可以继续链式追加 `.filter(...)`、`.limit(...)`，直到真正调用 `.collect().await` 或 `.execute_stream().await` 时，整套优化与执行流水线才会被点燃。

---

## 二、现有方案的痛点与前端架构竞品对比

很多业务团队在自研查询引擎或 DSL 解释器时，最容易踩两个致命的架构坑：

1. **把语法解析与执行揉成一团**：拿到 AST 后直接一边递归遍历 AST 一边查表过滤。结果一旦业务需要支持 CTE（`WITH` 语句）、相关子查询、作用域别名消歧，或者想加一条“谓词下推”优化规则，整个代码瞬间沦为无法维护的意大利面条。
2. **SQL 与编程式 API（DataFrame）各自为政**：如果 SQL 走一套解析逻辑，DataFrame 走另一套执行逻辑，很快就会出现“同一个类型转换在 SQL 里能过，在 DataFrame 里报错”的割裂。

对比四大主流查询引擎在“前端到逻辑计划”的设计哲学：

| 引擎 | SQL 解析方案 | 逻辑计划层设计 | 多前端/自定义 DSL 扩展难度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 独立开源库 `sqlparser-rs`，通过 `SqlToRel` 翻译 | 独立 `datafusion-expr` crate（`LogicalPlan` + `Expr`），SQL 与 DataFrame 共享 | 极易：只需翻译出 `LogicalPlan`，即可 100% 复用后续优化与执行 |
| Apache Spark SQL | ANTLR4（开源语法解析器生成工具）生成 SQL Parser | Catalyst `LogicalPlan`（Scala Case Class 树），SQL 与 DataFrame 统一 | 较易：Catalyst 设计成熟，但强绑定 JVM 与 Scala 生态 |
| DuckDB | 改造自 PostgreSQL 的 C++ Parser（`libpg_query` 演进） | 内部 Bound Logical Plan，高度集成在 C++ 内核中 | 中等：PostgreSQL 方言兼容性极佳，但逻辑层不作为独立库对外暴露 |
| Meta Velox | 无内置 SQL 解析器 | 无独立逻辑计划层，直接接收外部引擎编译好的执行计划 | 需自行搭建前端与优化器（如配合 Presto 或 Substrait） |

DataFusion 前端最精妙的战略布局在于：**它把 `LogicalPlan` 做成了整个引擎的“通用普通话”**。无论是 SQL 文本、Rust DataFrame API、Python 接口、跨引擎标准协议 Substrait，还是 InfluxDB 3 的 **InfluxQL**、GreptimeDB 的 **PromQL**，只要上游写一个轻量翻译器吐出 `LogicalPlan`，后面的类型检查、近 30 条逻辑优化、物理规划和异步向量化执行全部“白嫖”复用！

---

## 三、核心内部结构与五步翻译流水线深度剖析

下面我们沿着一条 SQL 进入前端的真实轨迹，把五个关键组件的内部数据结构和设计权衡彻底讲透。

### 1. 词法与语法解析：`DFParser` 与 `sqlparser-rs`

DataFusion 没有把 SQL 解析器写死在核心库里，而是把通用 SQL 语法解析拆成了独立开源项目 **`sqlparser-rs`**，自身仅在 `datafusion/sql` 中做了一层薄包装 `DFParser`（用于支持 DataFusion 专属扩展语法，如 `CREATE EXTERNAL TABLE`、`COPY TO`、`EXPLAIN ANALYZE`）。

`SqlParserOptions` 中有几个在工程实践中非常关键的默认行为：

- **14 种内置方言（`sql_parser.dialect`）**：默认为 `Generic`，同时支持 `PostgreSQL`、`MySQL`、`Hive`、`SQLite`、`Snowflake`、`Redshift`、`MsSQL`、`ClickHouse`、`BigQuery`、`Ansi`、`DuckDB`、`Databricks`、`Spark`。切换方言会影响引号规则（反引号 vs 双引号）、标识符大小写折叠和特定语法糖。
- **递归深度防爆栈（`sql_parser.recursion_limit = 51`）**：面对机器生成的超深嵌套 SQL（例如几百层 `((...))` 或 `UNION`），解析器在递归深度超过阈值时直接返回语法错误，防止恶意查询把服务端线程栈打爆（Stack Overflow）。
- **字符串默认映射 `Utf8View`（`sql_parser.map_string_types_to_utf8view = true`）**：SQL 里的 `VARCHAR`、`TEXT`、`CHAR` 在规划期默认映射为 Arrow 的 `Utf8View` 而非传统的 `Utf8`，享受 12 字节内联与 4 字节前缀比较的加速红利。
- **默认 NULL 排序语义（`sql_parser.default_null_ordering = "nulls_max"`）**：遵循 PostgreSQL 惯例——升序（`ASC`）时 `NULL` 排在最后，降序（`DESC`）时 `NULL` 排在最前；同时可配置为 `nulls_min`、`nulls_first`、`nulls_last`。

### 2. 关系代数翻译：`SqlToRel` 与 `ContextProvider` 解耦

拿到 AST（`DFStatement`）后，`SessionState::statement_to_plan` 会构造 `SqlToRel`（意为 SQL to Relational Algebra，致敬 Java 生态著名的开源 SQL 优化框架 Apache Calcite），把语法树翻译成初始 `LogicalPlan`。

这里藏着一个极干净的解耦设计：**`datafusion/sql` 这个 crate 完全不依赖 `datafusion/core`，也不依赖任何物理执行代码！** 它是怎么做到的？

`SqlToRel` 并不直接持有 `SessionState`，而是只接收一个轻量级只读接口 **`ContextProvider`**。在翻译过程中，`SqlToRel` 只需要向 `ContextProvider` 提三个问题：

1. `get_table_source(name: TableReference)`：这张表（或视图）存在吗？它的 `TableSource`（提供 Arrow `Schema` 和下推能力声明）是什么？
2. `get_function_meta` / `get_aggregate_meta` / `get_window_meta`：SQL 里调用的 `SUM`、`COALESCE` 或自定义函数对应哪个 UDF 定义？
3. `options()`：当前会话的解析与类型配置是什么？

当遇到表名时，DataFusion 按三层命名空间 **`catalog.schema.table`** 解析（默认 `catalog = "datafusion"`，`schema = "public"`）。如果查到的是一个视图（View），`SqlToRel` 会直接把视图对应的子逻辑计划内联展开为 `SubqueryAlias`；对于 `WITH` CTE 和递归查询 `WITH RECURSIVE`，则分别展开为子查询或专门的 `LogicalPlan::RecursiveQuery`；如果是普通表，则生成一个 `LogicalPlan::TableScan` 节点。若 SQL 中出现未限定表名的歧义列（如 `SELECT id FROM orders JOIN users`），规划期会直接抛出 `SchemaError::AmbiguousReference` 错误；对于 `ORDER BY` 引用了未在 `SELECT` 中投影的列，`SqlToRel` 会先补齐该列再在外层投影裁掉。

值得一提的是，DataFusion 的 SQL 路径与 DataFrame API 底层共享同一套 **`LogicalPlanBuilder`** 构造器（通配符 `*` 也是在这一阶段展开为具体列清单）；同时社区还提供了反向的 **`Unparser`**（位于 `datafusion-sql`），可以把 `LogicalPlan` 重新反编译回不同方言的 SQL 文本——这正是多源联邦查询网关（把子计划下推给远端 PostgreSQL/MySQL/Snowflake 执行）的核心基础设施。

### 3. `LogicalPlan` 枚举与 `DFSchema`：为什么不用普通 Arrow Schema？

与 Spark Catalyst 采用 Scala Case Class（ADT 代数数据类型）树不同，DataFusion 把 `LogicalPlan` 设计为一个**封闭的 Rust `enum`**，核心变体一览：

```text
pub enum LogicalPlan {
    Projection(Projection),       // 选列与派生表达式计算
    Filter(Filter),               // WHERE / HAVING 过滤谓词
    Window(Window),               // 窗口函数 (OVER PARTITION/ORDER)
    Aggregate(Aggregate),         // GROUP BY + 聚合函数
    Sort(Sort),                   // ORDER BY 排序
    Join(Join),                   // Inner/Left/Right/Full/Semi/Anti
    Repartition(Repartition),     // 逻辑重分区提示
    Union(Union),                 // UNION / UNION ALL
    TableScan(TableScan),         // 表扫描 (projection/filters/fetch)
    EmptyRelation(EmptyRelation), // 空关系 (0/1 行, 如 SELECT 1+1)
    Subquery(Subquery),           // 子查询
    SubqueryAlias(SubqueryAlias), // 表/子查询别名包装
    Limit(Limit),                 // LIMIT / OFFSET
    Distinct(Distinct),           // SELECT DISTINCT
    Unnest(Unnest),               // 展开数组/List 列为多行
    RecursiveQuery(RecursiveQuery), // WITH RECURSIVE 递归 CTE
    Extension(Extension),         // 第三方自定义逻辑算子逃生舱
    // 此外还有 Values / Explain / Analyze / Dml / Ddl / Copy 等变体
}
```

这个设计有三大显著优势：
1. **编译期完备性检查**：Rust 编译器强制每个 `match` 处理所有变体，内核新增一种算子时，优化器里任何遗漏分支都会立刻编译报错，杜绝静默 Bug。
2. **`Arc<LogicalPlan>` 写时共享零拷贝**：每个节点的子节点都用 `Arc<LogicalPlan>`（原子引用计数指针）包裹。优化器只改写树的局部节点时，未改动的子树只需 `Arc::clone` 增加引用计数，完全不深拷贝整棵子树。
3. **`Extension` 逃生舱**：通过 `Arc<dyn UserDefinedLogicalNode>`，第三方项目（如 GreptimeDB 的时序降采样算子）可以无缝把自定义逻辑节点插进树里，同时完全享受 `TreeNode` 遍历框架。

**另一个关键结构是 `DFSchema`（DataFusion Schema）**。为什么逻辑层不直接用 Arrow 的 `arrow::datatypes::Schema`，而要专门封装一个 `DFSchema`？

想象下面这条极其普通的自连接查询：

```sql
SELECT o.id, u.id FROM orders o JOIN users u ON o.user_id = u.id;
```

在 Arrow `Schema` 里，字段只有名字 `id` 和数据类型 `Int64`，如果把两张表的字段拼在一起，就会出现两个完全同名的 `id`，根本分不清哪个属于 `orders`、哪个属于 `users`！

`DFSchema` 专门解决了三个逻辑编译期难题：
- **表限定名（Qualifier）**：每个字段都附带可选的 `Option<TableReference>`，因此 `o.id` 和 `u.id` 在 `DFSchema` 中是两个清晰可区分的合法列。
- **元数据与可空性追踪**：精确记录每列是否允许 `NULL`（`nullable`），供后续优化器做空值消除（例如若列非空，则 `col IS NOT NULL` 直接化简为 `true`）。
- **函数依赖（`FunctionalDependencies`）**：当表在 DDL 中显式声明了 `PRIMARY KEY`/`UNIQUE` 约束，或自定义数据源通过 `TableProvider::constraints()` 上报唯一键约束时（DataFusion 不会自动猜测推断），`DFSchema` 会追踪主键/唯一键决定关系（例如 `users.id → users.region`），让优化器允许在 `GROUP BY u.id` 时合法引用函数依赖列并简化分组键。

### 4. `Expr` 表达式树与相关子查询占位符

逻辑计划节点内部的计算公式由 `Expr` 枚举承载，核心变体包括：

- **基础项**：`Column(Column)`（带可选表限定名的列引用）、`Literal(ScalarValue, Option<FieldMetadata>)`（常量字面量）、`Placeholder(Placeholder)`（参数化查询占位符如 `$1`，用于 `PREPARE`/`EXECUTE`）、`Alias(Alias)`（如 `SUM(...) AS net_revenue`）。
- **运算与控制流**：`BinaryExpr`（`+`、`*`、`>`、`AND`、`OR` 等）、`Not`、`IsNull`、`IsNotNull`、`Between`、`Case`（`CASE WHEN ... THEN ... ELSE ... END`）、`InList`、`GroupingSet`（`ROLLUP`/`CUBE`）、`Unnest`。
- **类型转换**：`Cast`（转换失败报错）与 `TryCast`（转换失败返回 `NULL`，绝不中断查询）。
- **函数调用**：`ScalarFunction`、`AggregateFunction`、`WindowFunction`。
- **子查询与外层引用**：`Exists`、`InSubquery`、`ScalarSubquery`、`SetComparison`，以及极为精妙的 **`OuterReferenceColumn(FieldRef, Column)`**。

为什么要专门发明 `OuterReferenceColumn`？看一条相关子查询：

```sql
SELECT u.name FROM users u
WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id);
```

在翻译内层子查询 `FROM orders o WHERE o.user_id = u.id` 时，`u.id` 并不在 `orders` 的 `DFSchema` 里。如果找不到列就直接报错，相关子查询就无法编译；于是 `SqlToRel` 会向上查找外层作用域，发现 `u.id` 属于外层 `users` 表，便把它专门标记为 `OuterReferenceColumn(Arc::new(Field::new("id", Int64, false)), Column::from("u.id"))`。这个标记就像一面醒目的小红旗，第 02 章的去相关优化规则（`DecorrelatePredicateSubquery`）看到它，就能精准识别外层依赖，把 O(M × N) 的嵌套循环彻底改写成 O(M + N) 的 `LeftSemi HashJoin`（左半连接，只返回左表中在右表存在匹配的行且不重复输出）！

### 5. `Analyzer`（语义分析器）：为什么与 `SqlToRel` 拆成两阶段？

很多初学者会疑惑：既然 `SqlToRel` 已经查了 Catalog 拿到了每列的类型，为什么不顺手把 `o.amount * (1.0 - o.discount)` 的隐式类型转换（比如把 `Int64` 和 `Float64` 统一转成 `Float64`）也做了？

DataFusion 刻意把 **翻译（`SqlToRel`）** 和 **语义分析（`Analyzer`）** 拆成严格分离的两阶段，核心原因有两个：

1. **多入口绝对一致**：记住 DataFusion 不仅接受 SQL，还接受 Rust DataFrame API、Python API 和 Substrait 反序列化。如果把类型检查和隐式强转写在 `SqlToRel` 里，那通过 DataFrame 拼出来的 `LogicalPlan` 就会绕过这些检查！把它们统一收口到 `Analyzer` 后，无论 `LogicalPlan` 从哪条路进来，都必须经过同一道“安检门”。
2. **正确性（Analyzer）与性能（Optimizer）解耦**：`Analyzer` 负责**语义正确性**，所有规则必须全部执行成功，不允许跳过；而后面的 `Optimizer` 负责**等价性能优化**。

`Analyzer` 内置的默认规则非常精炼（注意：通配符 `*` 展开已提前在 `SqlToRel` / `LogicalPlanBuilder` 完成）：
- **`ResolveGroupingFunction`**：解析并校验 `GROUPING(...)` 函数与 `GROUP BY` / `GROUPING SETS` / `ROLLUP` / `CUBE` 的列合法性。
- **`TypeCoercion`（核心）**：按照统一的类型提升矩阵，在算术、比较、`UNION`、`IN`、`CASE WHEN` 和函数调用中自动插入 `Expr::Cast`。例如当一侧为 `Int64`（或 128 位高精度定点数 `Decimal128`）而另一侧为 `Float64` 时，`TypeCoercion` 会自动插入 `Cast(... AS Float64)`，保证下游向量化内核永远拿到类型严格对齐的 Arrow 数组。
- **函数重写（`ApplyFunctionRewrites`）**：若会话注册了扩展语法重写器（如特定操作符映射为内置函数），在此阶段统一展开。
- **内置计划合法性巡检（`check_plan` / `check_subquery_expr`）**：在所有 Analyzer 规则跑完后自动执行，校验标量子查询是否只返回 1 列、聚合函数是否被错误嵌套（如 `SUM(COUNT(x))`）、`WHERE` 子句是否非法包含了聚合函数。

提示：在任意 SQL 前加上 **`EXPLAIN VERBOSE`**（详细计划诊断命令），DataFusion 会把 `initial_logical_plan`、每一条 `Analyzer` 与 `Optimizer` 规则改写后的中间计划逐一打印出来，是理解前端编译与排障的最佳显微镜。

---

## 四、全链路手把手追踪：解剖贯穿全书的实战 SQL

现在，让我们把第 00 章约定好的电商分析 SQL 放进 DataFusion 前端，一步步看它如何“脱水变身”：

```sql
SELECT
    u.region,
    COUNT(DISTINCT o.order_id) AS order_cnt,
    SUM(o.amount * (1.0 - o.discount)) AS net_revenue
FROM orders o
JOIN users u ON o.user_id = u.id
WHERE o.order_date >= DATE '2026-01-01'
  AND o.status = 'PAID'
  AND u.tier = 'VIP'
  AND o.amount > 10 * 5
GROUP BY u.region
ORDER BY net_revenue DESC
LIMIT 10;
```

假设表结构如下：
- `orders`（50 列）：`order_id: Int64`, `user_id: Int64`, `amount: Int64`, `discount: Float64`, `status: Utf8View`, `order_date: Date32`（32 位整型天数日期）, ...
- `users`（30 列）：`id: Int64`, `region: Utf8View`, `tier: Utf8View`, ...

### 第 1 步：`DFParser` 解析为 AST

`sqlparser-rs` 把 SQL 文本拆解成 `Statement::Query`，其中 `SetExpr::Select` 里按 SQL 书写顺序原样挂着 `projection`（3 个表达式）、`from`（`orders o JOIN users u`）、`selection`（4 个 `AND` 连接的 `WHERE` 表达式）、`group_by`（`u.region`），外层 `Query` 挂着 `order_by`（`net_revenue DESC`）和 `limit`（`10`）。注意此时 `10 * 5` 仍是未计算的二元表达式，`net_revenue` 在 `ORDER BY` 中还是一个未绑定的标识符。

### 第 2 步：`SqlToRel` 查 Catalog 翻译为未校验 `LogicalPlan`

`SqlToRel` 按照 SQL 标准的逻辑求值顺序（`FROM/JOIN` → `WHERE` → `GROUP BY/AGG` → `SELECT` → `ORDER BY` → `LIMIT`），自底向上拼出初始逻辑计划树：

```text
Limit: skip=0, fetch=10
  └── Sort: net_revenue DESC NULLS FIRST
        └── Projection: u.region,
              COUNT(DISTINCT o.order_id) AS order_cnt,
              SUM(o.amount * (1.0 - o.discount)) AS net_revenue
              └── Aggregate: groupBy=[[u.region]],
                    aggr=[[COUNT(DISTINCT o.order_id),
                           SUM(o.amount * (1.0 - o.discount))]]
                    └── Filter: o.order_date >= DATE '2026-01-01'
                          AND o.status = 'PAID' AND u.tier = 'VIP'
                          AND o.amount > 10 * 5
                          └── Inner Join: o.user_id = u.id
                                ├── SubqueryAlias: o
                                │     └── TableScan: orders (50 列)
                                └── SubqueryAlias: u
                                      └── TableScan: users  (30 列)
```

仔细看这棵刚翻译出来的朴素逻辑树，有两个极其值得注意的细节：
1. **虽然 `SELECT` 写在 SQL 第一行，但在树里 `Projection` 在 `Aggregate` 之上、`Sort` 之下**。并且 `ORDER BY net_revenue` 引用了 `SELECT` 里的别名，所以 `Sort` 必须位于 `Projection` 之上。
2. **极其臃肿**：此刻 `orders` 和 `users` 还是全量 50 列和 30 列扫描，过滤条件高高挂在 `Join` 之上，`10 * 5` 也没化简。但没关系——这正是前端“只求语义忠实、不管优化”的职责所在。

### 第 3 步：`Analyzer` 补齐类型强转与语义校验

当 `SessionState::optimize` 启动 `Analyzer` 后，树上发生三处关键变化：

1. **算术与比较类型对齐（`TypeCoercion`）**：
   - `o.amount` 是 `Int64`，而 `1.0 - o.discount` 是 `Float64`，因此自动改写为：`CAST(o.amount AS Float64) * (Float64(1.0) - o.discount)`。
   - `o.status = 'PAID'` 中，左侧是 `Utf8View`，右侧字符串字面量自动对齐为 `Utf8View("PAID")`。
   - `10 * 5` 中两个整数字面量对齐为 `Int64(10) * Int64(5)`，与 `o.amount: Int64` 类型一致。
2. **明确每层 `DFSchema`**：
   - `Join` 节点输出 80 列（50 列带限定名 `o`，30 列带限定名 `u`）；
   - `Aggregate` 节点输出 3 列（`u.region: Utf8View`, `COUNT(DISTINCT o.order_id): Int64`, `SUM(...): Float64`）；
   - `Projection` 将后两列重命名为别名 `order_cnt` 和 `net_revenue`。
3. **语义安全通过**：校验确认 `u.region` 在 `GROUP BY` 中，聚合函数未嵌套，无未定义列。

至此，一棵**100% 合法、类型严丝合缝、但尚未瘦身**的 `LogicalPlan` 就正式交棒给了下一站——查询优化器。

---

## 五、性能收益、工程实践与适用边界

### 设计带来的核心收益

- **极低编译延迟**：相比 JVM 引擎（如 Spark）首次解析与类加载动辄数百毫秒的预热抖动，Rust 实现的 `sqlparser-rs` + `SqlToRel` + `Analyzer` 对常规分析 SQL 的编译耗时通常在 **0.2–2 ms**（注：包含十余张表 Join 或深层 CTE 的 TPC-DS（业界标准的决策支持型数仓基准测试集）级超复杂查询可能需要数十毫秒，可通过 `EXPLAIN ANALYZE` 精确观测），非常适合高并发短查询场景。
- **零成本接入多查询语言**：因为 `LogicalPlan` 与 SQL 彻底解耦，团队可以轻松在 DataFusion 之上嫁接 PromQL、InfluxQL、GraphQL（开源图式 API 查询语言）或业务专属 JSON 查询 DSL，直接继承整套后端优化器与向量化执行引擎。
- **编译期防错**：`DFSchema` 限定名机制与独立 `Analyzer` 阶段，把大量可能引起运行时崩溃的类型不匹配与歧义列问题提前拦截在编译期。

### 生产落地时的四个常见边界与避坑点

1. **外部 Catalog 元数据网络延迟**：DataFusion 默认内置的是轻量级内存目录（`MemoryCatalogProvider`）。如果你的表元数据存在远程 Hive Metastore、AWS Glue 或 Iceberg REST Catalog（三大主流数据湖元数据目录服务），每次 `SqlToRel` 查表都发一次远程 RPC 会把 1 ms 的编译拖成 200 ms。生产环境必须在自定义 `CatalogProvider` / `SchemaProvider` 中加上带 TTL（生存时间，Time To Live，即缓存过期时长）的本地元数据缓存。
2. **SQL 方言差异与标识符大小写**：默认 `enable_ident_normalization = true` 会把未加双引号的标识符全部转成小写（遵循 PostgreSQL 风格）。如果你的 Parquet 文件或上游系统列名是大小写敏感的驼峰命名（如 `userId`），在 SQL 中需要写成 `"userId"`，或在配置中显式关闭归一化。
3. **`Utf8View` 与老旧 UDF 的兼容性**：DataFusion 57 默认将字符串映射为 `Utf8View`。如果你自己编写的自定义 `ScalarUDFImpl` 只匹配了 `DataType::Utf8` 而没处理 `DataType::Utf8View`，运行时会报类型不匹配——务必在 UDF 签名中优先支持 `Utf8View` 或使用 `Coercion` 声明。
4. **超复杂机器生成 SQL 的解析上限**：某些 BI（商业智能，Business Intelligence，如报表分析工具）工具会生成包含数百层嵌套 `OR` / `UNION` 的 SQL，可能触发默认的 `sql_parser.recursion_limit = 51`。按需调大该参数，并确保开启了 `recursive_protection` feature 防止栈溢出。

---

拿到类型完备的 `LogicalPlan` 后，真正的“百倍加速魔法”才刚刚拉开帷幕。下一章 [02-query-optimizer-magic.md](02-query-optimizer-magic.md) 我们将深入 DataFusion 的逻辑优化器（RBO 不动点引擎）、`TreeNode` 零拷贝树重写框架以及 Parquet `PruningPredicate` 区间裁剪魔法。


---

<a id="part-3"></a>

## 02 查询优化器的魔法：RBO 不动点引擎、核心改写规则与 Parquet 五级裁剪

SQL 是一门声明式语言——你只负责告诉引擎“我要什么结果”，而不用操心“先过滤还是先连接、先读哪几列、要不要跳过无关文件”。如果引擎老老实实照着 SQL 的字面结构执行，一条查询扫描 500 GB 数据、跑上十分钟是家常便饭；但经过**查询优化器**的一连串等价变换，同一条 SQL 往往只需读取几百 MB 数据、几百毫秒就能出结果——性能差距高达 **100× 甚至 1000×**。

这种百倍加速几乎不靠换更快的 CPU，全靠优化器把“无效工作”在执行前就彻底砍掉。这一章，我们深入 DataFusion 的逻辑优化引擎（`datafusion-optimizer`）和数据裁剪引擎（`datafusion-pruning`），把 `TreeNode` 重写框架、不动点迭代调度器、六大王牌改写规则以及 Parquet 五级裁剪漏斗的内部机理彻底讲透。

---

## 一、零门槛前置背景：RBO、CBO 与千倍 I/O 缩减算术

### 1. RBO（基于规则）vs CBO（基于代价）

现代查询优化器按决策方式分为两大流派：

- **RBO（Rule-Based Optimizer，基于规则的优化器）**：手握几十条“永远成立的数学等价定律”（例如先过滤再连接一定比先连接再过滤处理的行更少、只读 4 列一定比读 50 列快），按规则反复改写逻辑计划树。它不依赖复杂的数据分布直方图，极其稳健、预测性强。
- **CBO（Cost-Based Optimizer，基于代价的优化器）**：根据表的行数、列直方图、NDV（Number of Distinct Values，唯一值基数）和 CPU/IO 代价模型，枚举多种等价执行计划（尤其是多表 Join 顺序和物理算法），估算每种方案的综合成本，挑出理论代价最低的一个。

很多工程师以为“CBO 一定比 RBO 高级”，但在云原生数据湖场景下，纯 CBO 面临一个极其现实的痛点：**维护精准统计信息的成本极高，且统计信息极易过期**。当数据以 Parquet 文件形式随时在 S3 上增删时，根本没有传统数据库那种集中维护的精确直方图；一旦基数估算（Cardinality Estimation）偏差一个数量级，激进的 CBO 反而会选出灾难性的执行计划。

因此，DataFusion 走了一条非常务实的路线：**逻辑层以极致扎实、高度模块化的 RBO 为核心，辅以基于文件统计信息的轻量级物理代价决策（如 `JoinSelection`、`join_reordering`）**。

### 2. 四大瘦身魔法的精确 I/O 算术

回到我们贯穿全书的 500 GB `orders` 表（50 列，10 亿行，按天分区，存有 2024–2026 年共 3 年数据）：

1. **列裁剪（Projection Pushdown）**：SQL 只用到 `orders` 里的 **6 列**（`order_id`、`user_id`、`amount`、`discount`、`status`、`order_date`），其余 44 列完全不读不解压。扫描量立刻从 **500 GB → 约 60 GB**（缩减 8.3×）。
2. **谓词下推（Predicate Pushdown）+ 分区剪枝**：把 `o.order_date >= DATE '2026-01-01'` 推到 `TableScan` 层，直接跳过 2024 和 2025 两年的分区目录（3 年留 1 年）。扫描量从 **60 GB → 约 20 GB**（再缩减 3×）。
3. **常量折叠（Constant Folding）**：把 `o.amount > 10 * 5` 在查询规划期提前算成 `o.amount > 50`，避免对 10 亿行重复计算乘法，同时使该条件可以被底层的统计信息裁剪器直接识别。
4. **Parquet 统计信息与页级裁剪（Statistics & Page Index Pruning）**：利用每个 Row Group 和 Data Page 的 `min`/`max` 跳过大量不满足 `status = 'PAID'` 或 `amount > 50` 的数据块，再加上第 04 章会讲到的运行时动态过滤，实际网络读取量常可压到几百 MB——总 I/O 缩减轻松达到 **数百倍**！

---

## 二、主流查询引擎优化器路线对比

| 引擎 | 优化器核心架构 | 多表 Join 重排与代价模型 | 自定义规则扩展难度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | RBO 不动点引擎 + 轻量统计信息 + 独立物理优化器 | 支持基础 `join_reordering` 与基于统计的物理选型，保持架构克制 | 极易：实现 `OptimizerRule` 或 `PhysicalOptimizerRule`（物理优化规则接口）插入管线 |
| Apache Spark SQL | Catalyst（RBO）+ 可选 CBO（需手动 `ANALYZE TABLE`） | RBO 极成熟；CBO 依赖 Hive Metastore 统计信息 | 较易：支持注入自定义 Catalyst Rule |
| DuckDB | 规则化多 Pass 优化器 + DPhyp 超图动态规划 | 单机多表 Join 顺序搜索（DPhyp + 贪心回退）极强，针对本地列存深度调优 | 较难：优化器紧耦合在 C++ 内核中 |
| ClickHouse | 新版 Analyzer + RBO 优化器 | 强项在单宽表 MergeTree 主键索引与稀疏索引裁剪 | 较难：偏向完整单体数据库产品 |

DataFusion 作为“数据库底座”，面对的数据源千奇百怪（有的带完整 Parquet 统计信息，有的只是实时内存队列或外部 RPC 接口）。把 RBO 做到极度干净、模块化，并允许数据库厂商（如 GreptimeDB、InfluxDB）往优化流水线里插拔自己的领域规则，正是它最聪明的工程取舍。

---

## 三、逻辑优化器内核架构深度剖析

不讲“请自行翻看源码”，我们直接把 DataFusion 优化器最核心的三大引擎拆开来看。

### 1. `TreeNode`：驱动整座引擎的零拷贝树重写发动机

在查询引擎里，优化规则本质上就是“遍历一棵树，找到符合模式的子树，替换成更优的新子树”。如果每条规则都手写几十行递归 `match`，不仅极易漏掉子节点，还会在没有命中改写时制造大量无意义的 `clone`。

DataFusion 在 `datafusion/common` 中抽象了一套统一的 **`TreeNode` Trait**，被引擎里四大核心树结构共同实现：`LogicalPlan`、`Expr`、`Arc<dyn ExecutionPlan>`、`Arc<dyn PhysicalExpr>`（物理层直接对 Arrow 数组求值的表达式接口）。它的核心机制由三个精巧原语构成：

1. **所有权驱动的写时共享重写（`Transformed<T>`）**：
   改写方法（`transform_down` 自顶向下、`transform_up` 自底向上、`rewrite`）接管节点的所有权，返回一个包装结构体 `Transformed { data: T, transformed: bool, tnr: TreeNodeRecursion }`。如果某棵子树完全没有命中优化规则（`transformed == false`），框架直接把原节点原样归还，不发生分配；当节点需要修改且其 `Arc` 引用计数唯一时，通过 `Arc::unwrap_or_clone` 原地复用（仅在共享引用时克隆）。
2. **精细的遍历流控制（`TreeNodeRecursion`）**：
   每个回调可以返回三个信号之一：
   - `Continue`：继续遍历子节点或兄弟节点；
   - `Jump`：跳过当前节点的全部子树（例如发现某个 `Filter` 已经是 `WHERE false`，直接整棵子树换成空表，无需再往下遍历）；
   - `Stop`：立刻终止整棵树的遍历。
3. **防爆栈保护（`recursive_protection` feature）**：
   在 `TreeNode::visit` 等递归入口上挂有 `#[cfg_attr(feature = "recursive_protection", recursive::recursive)]` 宏（默认开启，可按需配置）。当遇到机器生成的超深嵌套 `AND` / `OR` 表达式时，如果当前线程栈剩余空间不足，运行时会自动在堆上动态扩展栈帧，有效防护 Stack Overflow 崩溃。

### 2. `Optimizer` 与 `OptimizerRule`：不动点迭代调度器

每条逻辑优化规则只需实现 `OptimizerRule` Trait 的三个方法：

- `name(&self) -> &str`：规则名（运行 `EXPLAIN VERBOSE` 时，每一条规则改写前后的计划都会按此名字打印出来，极利于排障）。
- `apply_order(&self) -> Option<ApplyOrder>`：
  - 返回 `Some(ApplyOrder::TopDown)` 或 `Some(ApplyOrder::BottomUp)` 时，`Optimizer` 调度器自动调用 `TreeNode` 帮你递归遍历每个节点，规则作者只需写“单个节点怎么改”（例如 `PushDownFilter` 返回 `Some(ApplyOrder::TopDown)`，并在单个节点内部自行处理跨层下推）；
  - 返回 `None` 时，表示规则自己接管整棵树的遍历（例如 `OptimizeProjections` 需要携带跨层列需求上下文自顶向下传播，因此返回 `None`）。
- `rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>>`：核心改写逻辑。

**为什么需要多轮“不动点迭代（Fixed-Point Iteration）”？**
因为优化规则之间存在连锁反应！例如：
- 第 1 轮：`SimplifyExpressions` 把 `WHERE a = 1 AND 1 = 2` 化简为 `WHERE false`；
- 紧接着：`EliminateFilter` 把它改写为 `EmptyRelation`；
- 再紧接着：`PropagateEmptyRelation` 把空表向上穿过 `Join`，把整棵 `Inner Join` 子树直接消灭！
- 又比如：`DecorrelatePredicateSubquery` 把 `EXISTS` 子查询改写成 `LeftSemi Join` 之后，原本藏在子查询里的过滤条件暴露了出来，下一轮 `PushDownFilter` 就能把它继续推到底层 `TableScan`！

`Optimizer::optimize` 会按预设顺序依次跑完所有规则；只要某一轮里有任意规则返回 `Transformed::yes`，就开启下一轮，直到整轮没有任何变化（达到**不动点**），或达到 `optimizer.max_passes` 上限（**默认值为 `3`**）。并且，每条规则执行完毕后，调度器还会自动执行 **Schema 不变性断言校验**（`optimizer.skip_failed_rules` 默认为 `false`）：一旦自定义规则写出破坏输出 Schema 的 Bug，会在查询优化阶段立即返回 `Err`，而不会悄悄算错数据。

### 3. 内置规则流水线的排兵布阵（为什么顺序如此讲究？）

DataFusion 57 的默认逻辑优化流水线按严格顺序排列了约 27 条规则，大致分为五个逻辑梯队：

```text
梯队 1：结构归一化与表达式化简
  RewriteSetComparison → OptimizeUnions → UnionsToFilter →
  SimplifyExpressions (常量折叠/布尔化简) → ReplaceDistinctWithAggregate

梯队 2：子查询去相关与等值连接提取
  EliminateJoin → DecorrelatePredicateSubquery → ScalarSubqueryToJoin →
  DecorrelateLateralJoin → ExtractEquijoinPredicate

梯队 3：死分支剪枝、笛卡尔积消除与外连接降级
  EliminateDuplicatedExpr → EliminateFilter → EliminateCrossJoin →
  EliminateLimit → PropagateEmptyRelation → FilterNullJoinKeys →
  EliminateOuterJoin

梯队 4：下推黄金组合（单轮内最大化收敛效率）
  PushDownLimit  ──► 先推 Limit，为后续 Filter 下推留出更简洁结构
  PushDownFilter ──► 拆分 AND 谓词，一路推向 TableScan

梯队 5：聚合重写、公共子表达式消除与最终列裁剪
  EliminateAggregateDistinct → SingleDistinctToGroupBy →
  EliminateGroupByConstant → CommonSubexprEliminate (CSE) →
  ExtractLeafExpressions → PushDownLeafProjections →
  OptimizeProjections (放末尾：把前面所有改写后不再需要的列一网打尽!)
```

> **图注（首次出现术语速览）**：`Equijoin`（等值连接，如 `a.id = b.id`）；`LateralJoin`（横向关联连接，允许右表子查询引用左表当前行）；`CSE`（Common Subexpression Elimination，公共子表达式消除，下文详述）。

每条优化规则本身都是严格保语义的，规则顺序影响的是**收敛速度与有限轮次（`max_passes = 3`）内的最终计划质量**，而非正确性：
- **为什么把 `EliminateOuterJoin` 放在 `PushDownFilter` 之前？** 假设 SQL 是 `SELECT * FROM orders o LEFT JOIN users u ON o.user_id = u.id WHERE u.tier = 'VIP'`。对于左外连接，未匹配行的 `u.tier` 一定是 `NULL`，而 `NULL = 'VIP'` 为假，所以未匹配行最终都会被 `WHERE` 扔掉——这意味着该 `LEFT JOIN` 在数学上等价于 `INNER JOIN`。先降级成 `INNER JOIN`，同一轮里的 `PushDownFilter` 就能直接把 `u.tier = 'VIP'` 推到右表扫描层，不必等到下一轮迭代。
- **为什么把 `PushDownLimit` 放在 `PushDownFilter` 之前？** 因为 `Filter` 不能越过 `Limit` 下推，先让 `PushDownLimit` 把能下沉的 `Limit` 归位，可以减少无谓的迭代轮次。

### 4. 六大王牌逻辑优化规则精讲

1. **`SimplifyExpressions`（表达式化简与常量折叠）**
   - 常量折叠：`10 * 5` → `50`，`DATE '2026-01-01' + INTERVAL '7 days'` → `DATE '2026-01-08'`。
   - 布尔代数化简：`x AND true` → `x`、`x AND false` → `false`、`NOT (a > 5)` → `a <= 5`。
   - 区间与保证分析（Guarantee Analysis）：发现 `a > 5 AND a > 10` 直接合并为 `a > 10`；若 `DFSchema` 标明某列不可为空，直接把 `col IS NOT NULL` 化简为 `true`。
2. **`PushDownFilter`（谓词下推）**
   - 先把 `WHERE` 谓词按 `AND` 拆成多个独立合取子句，逐一向下试探：
     - 穿过 `Projection`：把别名替换回原始表达式；
     - 穿过 `Join`：只引用左表列的条件推给左子树，只引用右表列的推给右子树，同时引用两侧列的留在 `Join.filter`（若为等值条件则由 `ExtractEquijoinPredicate` 提进 `Join.on`）；
     - 穿过 `Aggregate`：只引用 `GROUP BY` 键的 `HAVING` 条件直接下推到聚合之前，提前砍掉原始行；
     - 抵达 `TableScan`：调用 `TableProvider::supports_filters_pushdown`，根据数据源返回的三态结果决定去留——`Exact`（数据源保证精确过滤，删掉外层 `Filter`）、`Inexact`（数据源仅能粗筛，既塞进 `TableScan.filters` 又保留外层 `Filter` 兜底）、`Unsupported`（保留外层 `Filter`）。
3. **`OptimizeProjections`（投影下推与死列裁剪）**
   - 自顶向下维护每个节点向上游索要的列索引集合 `required_indices`。
   - 不仅把不用的列一路剪到底层 `TableScan.projection`，还会合并连续的 `Projection` 节点、消除只做原样透传的空投影，使 `Join` 输出只保留必要列（到了物理优化阶段，物理规则 `ProjectionPushdown` 会进一步把投影嵌入 `HashJoinExec.projection`，避免连接后先拼出宽表再丢弃）。
4. **`CommonSubexprEliminate`（CSE，公共子表达式消除）**
   - 面对 `SELECT a * (1 - d), a * (1 - d) * 0.1 FROM orders`，CSE 为每个子表达式生成结构哈希，统计出现频次。对出现超过 1 次的表达式，在下方插入一层 `Projection` 先算好并赋予临时列别名，上层直接引用该列。
   - **安全铁律**：严格检查函数的易变性（`Volatility`），绝不会合并 `Volatile` 函数（如 `random()`、`uuid()`）；同时对 `CASE`、`AND`/`OR` 等短路求值分支内的子表达式不做盲目提取，防止原本不会执行的除零分支被提前求值报错。
5. **`DecorrelatePredicateSubquery` & `ScalarSubqueryToJoin`（子查询去相关）**
   - 相关子查询如果按嵌套循环执行，复杂度是灾难性的 O(M × N)。去相关规则识别第 01 章标记的 `OuterReferenceColumn`，把子查询拉平为向量化集合连接：
     - `EXISTS` / `IN` → `LeftSemi Join`
     - `NOT EXISTS` / `NOT IN` → `LeftAnti Join`（左反连接，仅保留左表中在右表无匹配的行；针对 `NOT IN` 棘手的 SQL 三值 NULL 语义——只要子查询结果里含一个 `NULL`，`x NOT IN (...)` 恒不为真——配合 `HashJoinExec` 的 NULL-aware 机制精确处理）
     - 标量子查询（如 `SELECT (SELECT MAX(x) FROM b WHERE b.id = a.id) FROM a`）→ 按关联键聚合后转为 `Left Join`。
6. **`SingleDistinctToGroupBy`（单列 `COUNT(DISTINCT)` 改写）**
   - 我们的实战 SQL 里有一项 `COUNT(DISTINCT o.order_id)`。如果直接跑单层分组聚合，必须在内存里为每个 `region` 维护一个巨大的 `HashSet<order_id>`，且无法有效做两阶段局部压缩。
   - `SingleDistinctToGroupBy` 会把它巧妙改写成**两层 `Aggregate`**：
     - 内层先按 `(u.region, o.order_id)` 做分组去重（同时顺带算出部分 `SUM`）；
     - 外层再按 `u.region` 对去重后的行直接做普通 `COUNT(o.order_id)`！
   - 这样一来，昂贵的去重工作就可以通过两阶段 `Partial → FinalPartitioned`（先各分区局部预聚合，再按分组键重分区汇总最终结果）在 16 个 CPU 核心上完全并行化，还能享受溢写落盘保护！

---

## 四、Parquet 五级裁剪漏斗与 `PruningPredicate` 黑科技

逻辑优化器把过滤条件下推到 `TableScan` 后，接力棒交给了底层数据源扫描器（`DataSourceExec` + `ParquetSource`）。

一个 Parquet 文件并不是一整块铁板，而是按层级切分的：**文件（File） → 行组（Row Group，通常几十万到 100 万行） → 列块（Column Chunk） → 数据页（Data Page，默认约 20,000 行或 1 MB）**。文件末尾的 Footer（元数据尾区）记录了每个 Row Group 的 `min`、`max`、`null_count` 以及指向文件主体中 **Page Index（ColumnIndex/OffsetIndex）** 和可选 **Bloom Filter**（布隆过滤器，一种极省内存的概率型数据结构，可快速判定某值“一定不存在”以跳过整个数据块）的字节偏移。

DataFusion 的 `ParquetOpener` 与 `ParquetAccessPlan` 沿着**五级漏斗**层层拦截无效数据：

```text
下推谓词: order_date >= '2026-01-01' AND status = 'PAID' AND amount > 50
   │
   ▼ [第 1 级] 分区目录与文件级裁剪 (ListingTable / FilePruner)
   │  直接跳过 order_date < '2026-01-01' 的全部 Hive 分区目录和文件
   ▼ [第 2 级] Row Group 统计信息裁剪 (RowGroupAccessPlanFilter)
   │  读 Footer 中每个 Row Group 的 min/max/null_count，整块跳过无关行组
   ▼ [第 3 级] Row Group Bloom Filter 裁剪 (bloom_filter_on_read=true)
   │  高基数等值查询 (如 user_id=42891)，布隆过滤器判否直接整块跳过
   ▼ [第 4 级] Page Index 页级裁剪 (enable_page_index=true)
   │  读 ColumnIndex/OffsetIndex 生成 RowSelection，仅发命中 Range GET
   ▼ [第 5 级] 行级过滤与延迟物化 (RowFilter / pushdown_filters)
      先只解码过滤列算出布尔掩码，再按掩码只解码命中行的其他投影列！
```

> **图注（首次出现术语速览）**：`Hive 分区`（按目录路径如 `order_date=2026-01-01/` 组织的分区布局）；`RowSelection`（记录哪些行需解码、哪些行需跳过的行选择掩码）；`Range GET`（仅拉取对象存储特定字节区间的 HTTP 请求）。

### 核心引擎：`PruningPredicate` 如何把任意 SQL 谓词变成向量化区间公式？

你可能会问：用户写的 `WHERE` 条件千变万化，比如 `amount > 50 AND (status = 'PAID' OR discount IS NULL)`，而 Parquet 只存了每个块的 `min`、`max`、`null_count`，引擎怎么自动判断一个块“绝对不可能包含匹配行”？

答案就是 `datafusion-pruning` crate 里的 **`PruningPredicate`**。它在查询规划期把用户输入的布尔表达式自动改写成**关于 `min`、`max`、`null_count` 的等价区间判定公式**：

| 原始 SQL 谓词 | `PruningPredicate` 自动改写后的统计判定公式 | 返回 `false` 时的数学含义 |
| :--- | :--- | :--- |
| `amount > 50` | `amount_max > 50 AND amount_null_count != row_count` | 整块全为空或最大值 ≤ 50，安全跳过 |
| `amount = 50` | `amount_min <= 50 AND 50 <= amount_max` | 50 落在 `[min, max]` 之外，绝无匹配行 |
| `status IN ('PAID', 'SHIPPED')` | `(status_min <= 'PAID' AND 'PAID' <= status_max) OR (...)` | 列表不超过 20 项时展开区间判断；均不落入则跳过 |
| `discount IS NULL` | `discount_null_count > 0` | 整块空值数为 0，绝无 NULL 行 |
| `discount IS NOT NULL` | `discount_null_count < row_count` | 整块全为 NULL，绝无非空行 |
| 无法分析的复杂 UDF（如 `my_udf(x) = 1`） | 恒为 `true` | 保守策略：宁可不剪，绝不误剪，保证 100% 正确性 |

补充几条实战中极重要的 Parquet 裁剪边界：
- **Bloom Filter 仅在写入端显式启用时生效**：`parquet.bloom_filter_on_write` 默认是 `false`，且布隆过滤器只支持 `=` 与 `IN` 等值谓词；
- **Page Index 仅处理单列谓词**：因为不同列的 Data Page 边界并不对齐，多列组合条件（如 `a + b > 10`）无法在页级直接剪枝；
- **长 `IN` 列表与截断字符串统计**：当 `IN` 列表超过 `parquet.max_in_list_size`（默认 `20`）时不会展开为统计公式；若字符串统计信息被截断或缺失，则退化为保守判定。

更惊艳的是它的求值方式：**`PruningPredicate::prune` 本身就是一次 Arrow 向量化计算！** 哪怕一个 Parquet 文件有 1000 个 Row Group，引擎把 1000 个 Row Group 的 `min`/`max` 拼成一个 1000 行的 Arrow `RecordBatch`，一次性向量化算出一个长度为 1000 的 `Vec<bool>`，**几十微秒**就能完成全部行组筛选。

同样的 `PruningPredicate` 机制还会被直接复用在第 4 级的 **Page Index 页级裁剪** 中：筛选出存活的 Data Page 后，生成精确的 `RowSelection`，底层的 `ObjectStore` 读取器会合并相邻的字节区间，向 S3 只发起命中字节范围的 HTTP Range GET 请求，连多余的网络流量都一并省掉。

> **一个重要的生产细节（第 5 级延迟物化默认关闭）**：
> 细心的读者可能注意到，第 2、3、4 级裁剪在 DataFusion 57 中都是**默认开启**的（`parquet.pruning = true`、`parquet.bloom_filter_on_read = true`、`parquet.enable_page_index = true`），但第 5 级行级过滤 **`parquet.pushdown_filters` 默认是 `false`**。原因在于：行级延迟物化可能导致过滤列被解码两次，且当过滤条件**命中率高 / 过滤性弱**（例如 80%–90% 的行都命中）时，`RowSelection` 高度碎片化，额外开销反而比直接顺序批量解码更高；只有在**命中率低 / 过滤性强（如命中率 < 10%）+ 宽表查询**时，显式开启 `parquet.pushdown_filters = true` 和 `parquet.reorder_filters = true` 才能收获显著提速。

---

## 五、实战 SQL 的优化前后全追踪

现在我们把第 01 章经过 `Analyzer` 后的电商分析逻辑计划送入 `Optimizer`，亲眼见证它如何经历三轮以内的不动点迭代彻底脱胎换骨：

```text
【优化前】臃肿逻辑树（读 80 列，先大表 Join 再过滤）：

Limit: fetch=10
  └── Sort: net_revenue DESC
        └── Projection: u.region, order_cnt, net_revenue
              └── Aggregate: groupBy=[u.region],
                    aggr=[COUNT(DISTINCT o.order_id),
                          SUM(CAST(o.amount) * (1.0 - o.discount))]
                    └── Filter: o.order_date >= '2026-01-01'
                          AND o.status = 'PAID' AND u.tier = 'VIP'
                          AND o.amount > 10 * 5
                          └── Inner Join: o.user_id = u.id
                                ├── TableScan: orders (全部 50 列)
                                └── TableScan: users  (全部 30 列)

         │
         ▼  DataFusion Optimizer (多轮不动点改写)
         │  1. SimplifyExpressions: 10 * 5 → 50
         │  2. PushDownFilter: 拆解 AND，推入 orders/users TableScan
         │     (非分区列 Parquet 返回 Inexact，保留外层 Filter 兜底!)
         │  3. SingleDistinctToGroupBy: COUNT(DISTINCT) 拆为两层聚合
         │  4. OptimizeProjections: 80 列 → 只留 8 列 (+分区列共 9 列)
         ▼

【优化后】精瘦逻辑树（只读必要列，过滤下沉，聚合可高度并行）：

Limit: fetch=10
  └── Sort: net_revenue DESC
      └── Projection: u.region, COUNT(o.order_id) AS order_cnt,
                      SUM(partial_rev) AS net_revenue
          └── Aggregate (外层): groupBy=[u.region],
                aggr=[COUNT(o.order_id), SUM(partial_rev)]
              └── Aggregate (内层): groupBy=[u.region, o.order_id]
                    aggr=[SUM(CAST(o.amount)*(1.0-o.discount))]
                  └── Inner Join: o.user_id = u.id
                      ├── Projection: [order_id,user_id,amt,disc]
                      │   └── Filter: status='PAID' AND amt>50
                      │       └── TableScan: orders (5 列)
                      │           proj=[order_id,user_id,amt,
                      │                 disc,status]
                      │           filters=[date>='2026-01-01',
                      │                    status='PAID',amt>50]
                      └── Projection: [id, region]
                          └── Filter: tier='VIP'
                              └── TableScan: users (3 列)
                                  proj=[id, region, tier]
                                  filters=[tier='VIP']
```

注意看 `orders` 与 `users` 的 `TableScan`：由于 Parquet 对非分区列（`status`、`amount`、`tier`）返回的是 **`Inexact`**（仅做块级粗筛），优化器既把它们塞进 `TableScan.filters` 用于 Row Group/Page 剪枝，又严格在扫描上方保留了精确的 `Filter` 节点；过滤完成后，紧接着的 `Projection` 立刻将 `status` 和 `tier` 裁掉，使后续 `Join` 与 `Aggregate` 仅流转最精简的 6 列宽数据！而 `order_date` 作为 Hive 分区目录列属于 `Exact` 裁剪，无需再进入文件列投影。

---

## 六、常见优化失效盲区与 SQL 编写避坑指南

优化器虽强，但并非万能。在生产中，以下四种写法最容易让百倍优化瞬间“哑火”：

1. **在普通数据列上套函数，破坏 `PruningPredicate` 统计信息剪枝**
   - 反模式：`WHERE EXTRACT(YEAR FROM created_at) = 2026` 或 `WHERE LOWER(status) = 'paid'`。
   - 后果：需要区分两种列——如果该列是 Hive 分区目录列，目录剪枝会直接对分区值求值，仍可跳过目录；但对于文件内的普通数据列，`PruningPredicate` 无法把 `EXTRACT`/`LOWER` 反向推导到 Parquet 的 `min`/`max` 上，只能保守返回 `true`，导致 Row Group 与 Page 级剪枝全部失效！
   - 正解：改写为半开区间范围查询 `WHERE created_at >= DATE '2026-01-01' AND created_at < DATE '2027-01-01'`。
2. **类型不匹配触发隐式 `Cast` 包裹列本身**
   - 如果 `user_id` 在 Parquet 里是 `Utf8View`，你却写了 `WHERE user_id = 42891`（整数），`TypeCoercion` 可能会生成 `CAST(user_id AS Int64) = 42891`，同样可能干扰部分统计信息或布隆过滤器下推。始终保证字面量类型与列类型一致。
3. **复杂多表（6 表以上）星型/雪花型 Join**
   - 虽然 DataFusion 57 已提供 `optimizer.join_reordering = true`，但在缺乏精确多列直方图的湖仓场景下，多表连接顺序仍高度依赖文件统计信息。如果某张表是无统计信息的外部数据源，务必在 SQL 中把过滤最狠的事实表与小维表合理组织，并通过 `EXPLAIN` 确认最终物理计划的 Build（构建哈希表侧）/Probe（流式扫描探测侧）方向。
4. **机器生成超巨型 SQL 的优化耗时**
   - 当 SQL 包含上千个 `CASE WHEN` 或几十层 `UNION` 时，多轮规则迭代可能消耗数百毫秒。此时可针对该会话调低 `optimizer.max_passes`（如设为 `1` 或 `2`），或通过 `EXPLAIN VERBOSE` 定位耗时最长的单条规则。

---

至此，逻辑层已经把查询树打磨到极致精瘦。但它依然只是一张“静态的逻辑蓝图”——还没决定跑在几个 CPU 核心上、数据怎么分区流转、以及如何把网络 I/O 和多核计算重叠起来。下一章 [03-physical-plan-and-vectorized-streams.md](03-physical-plan-and-vectorized-streams.md)，我们将正式踏入物理执行层，揭秘 Pull 模式异步向量化流、`ExecutionPlan` 契约以及 `EnsureRequirements` 物理优化器。


---

<a id="part-4"></a>

## 03 物理执行与异步流式管线：RecordBatch 流水线、等价属性与多核分区调度

拿到优化后的 `LogicalPlan` 后，我们终于知道“要算什么”是最精简的了，但还没回答“在 16 核云主机上，怎么把这棵树跑飞”：

- 底层 S3 上有 64 个 Parquet 文件，怎么调动 16 个 CPU 核心并行读、同时不把网络 I/O 和 CPU 计算互相卡死？
- 过滤算子把每批 8192 行筛得只剩 200 行时，怎么防止下游算子退化成低效的“小批抖动”？
- `HashAggregateExec` 要求相同 `region` 必须落在同一个分区，而 `SortExec` 要求全局有序——谁来检查上游数据分布和排序属性是否已经满足，避免画蛇添足地重复 Shuffle 或重复排序？

这一章，我们彻底拆解 DataFusion 的物理执行层：从向量化批大小的硬件缓存算术出发，讲透 `ExecutionPlan` 与 `SendableRecordBatchStream` 的异步拉取机制、`EquivalenceProperties` 等价属性推理、三大数据搬运算子，以及 DataFusion 57 最新的 `EnsureRequirements` 四阶段物理优化器。

---

## 一、零门槛前置背景：火山模型、向量化与 8192 行的缓存算术

### 1. 经典火山模型（Volcano）为什么在 OLAP 上跑不动？

传统关系型数据库（如早期 PostgreSQL、MySQL）采用经典的 **Volcano 迭代器模型**：每个算子实现一个 `next() -> Option<Row>` 函数，最顶层算子不断调用子节点的 `next()`，每次向下游吐出**一行数据**。

这套模型抽象极其优雅，但在扫描 1 亿行大表时，CPU 开销触目惊心：

- 假设执行链条有 5 个算子（Scan → Filter → Projection → HashJoin → Aggregate），处理 1 亿行需要执行 **5 亿次虚函数调用**。即使单次虚函数分发加分支预测失误仅耗时 4 ns，光算子间“递纸条”就白白烧掉 **2 秒纯 CPU 时间**，而且完全无法触发 SIMD 指令。

**向量化执行**（Vectorized Execution）把“一次吐一行”改成“一次吐一批列”——在 DataFusion 里，这批数据就是一个 Arrow `RecordBatch`（默认 **`batch_size = 8192` 行**）：

- 处理 1 亿行，单个算子只需 **1 亿 ÷ 8192 ≈ 12,207 次**流拉取（5 个算子合计约 **6.1 万次**，相比逐行 5 亿次虚函数调用缩小了 **8192×**），调度开销几乎归零；
- 算子内部拿到的是 8192 个连续排列的 `Int64` 或 `Float64`，一个紧凑的 `for` 循环直接吃满 CPU 的 AVX2 / AVX-512 / NEON SIMD 向量寄存器。

### 2. 为什么默认批大小是 8192 行，而不是 128 行或 100 万行？

这背后是一道经典的 **CPU 缓存容量经验权衡**：

- 现代服务器 CPU 每个核心独享的 **L1d 缓存**（一级数据缓存，Level-1 Data Cache）通常为 **32–48 KiB**，**L2 缓存**主流为 **512 KiB–2 MiB**。
- 当 `batch_size = 8192`（经大量基准测试调优的经验默认值）时：
  - 一列 `Int32`（4 字节）占 **32 KiB**，接近 L1d 缓存量级；
  - 一列 `Int64` / `Float64`（8 字节）占 **64 KiB**，即使算子同时操作 4–6 个定长数值列（256–384 KiB），也稳稳待在高速 L2 缓存里（访问延迟仅 ~4 ns），无需反复访问慢 20 倍的主内存（~80–100 ns）。注：变长字符串或大 JSON 宽表不适用此数值估算，第 06 章会专门给出调低 `batch_size` 的公式。
- **如果批太小（如 128 行）**：调度次数放大 64×，异步 `Stream` 轮询和批次元数据分配占比飙升，SIMD 流水线还没热身就结束了。
- **如果批太大（如 100 万行）**：单列 `Float64` 就高达 8 MB，直接打穿 L1 和 L2 缓存甚至挤占共享 L3，CPU 沦为“等主内存送数据”，同时 `LIMIT` 提前终止和 `MemoryPool` 内存记账的粒度都会变得极其粗糙。

**配套机制：小批合并（`coalesce_batches = true`）**
经过高选择性 `FilterExec`（比如筛掉 95% 的行）后，原本 8192 行的批次会碎裂成仅剩 ~400 行的“碎片批”。如果直接把碎片批送进下游 `HashJoinExec` 或 `AggregateExec`，向量化优势就会丧失。因此 DataFusion 默认开启 `execution.coalesce_batches = true`——在 DataFusion 57 中，批合并能力已直接内建进 `FilterExec` 与 `RepartitionExec` 等算子内部（取代了早期单独插 `CoalesceBatchesExec` 的物理优化规则），把碎片小批重新拼回接近 `batch_size`（8192 行）的饱满批次再向下传递。

### 3. Pull（拉取）模型 vs Push（推送）模型

- **Pull 模型（DataFusion 采用）**：下游需要数据时才向上游调用 `poll_next()`。最大优点是 **天然背压**（Backpressure）与**零浪费提前终止**——遇到 `LIMIT 10`，下游攒够 10 行直接丢弃（Drop）上游流，整个上游计算链和正在进行的 S3 网络读取会立刻取消停工。
- **Push 模型（DuckDB 采用）**：上游把数据块（Morsel）主动推给下游流水线。最大优点是在纯本地内存/SSD（固态硬盘）场景下更容易做动态任务窃取（Work Stealing）应对数据倾斜，但实现跨异步网络 I/O 的背压与 `LIMIT` 协同取消会更复杂。

---

## 二、物理执行模型竞品深度对比

| 引擎 | 执行模型 | 数据传输单位 | 并发调度方式 | 是否使用 JIT Codegen（即时代码生成） |
| :--- | :--- | :--- | :--- | :--- |
| Apache DataFusion | Pull-based 异步向量化流 | Arrow `RecordBatch`（默认 8192 行） | Rust Tokio 多线程工作窃取运行时 | 否（依靠 Rust 泛型特化 + Arrow SIMD 内核） |
| DuckDB | Push-based 向量化流水线 | `DataChunk`（2048 行） | 自研 Morsel-Driven 线程池 | 否（C++ 模板向量化执行） |
| Apache Spark SQL | Whole-Stage Codegen + Volcano | `UnsafeRow`（逐行堆外字节） | JVM 线程池 + 跨节点 Shuffle | 是（借 Janino 运行时动态生成 Java 字节码） |
| ClickHouse | 异步有向图（Pipeline Processors） | `Block` / `Chunk`（列式） | 自研线程池调度器 | 可选（对部分热点表达式启用 LLVM 编译器 JIT） |

为什么 DataFusion 刻意**不做运行时 JIT Codegen**（不像 Spark 生成字节码或部分数据库生成 LLVM IR）？
因为在工程实践中，JIT 编译有三大代价：短查询的编译延迟（几十毫秒起步，往往比查询本身还长）、极高的维护与调试复杂度，以及跨架构（x86/ARM）稳定性风险。事实证明，借助 Rust 的零开销编译期单态化、Apache Arrow 的手写 SIMD 内核以及 8192 行 L2 缓存友好批处理，纯向量化解释执行在绝大多数分析查询上已经能追平甚至超越 JIT 引擎，同时保持毫秒级冷启动！

---

## 三、物理计划核心抽象与异步流架构深度剖析

### 1. 初始物理规划：`DefaultPhysicalPlanner`

逻辑计划优化完毕后，`DefaultPhysicalPlanner::create_initial_plan` 自底向上递归把每个 `LogicalPlan` 变体翻译成初始的 `Arc<dyn ExecutionPlan>`：

- `LogicalPlan::TableScan` → 调用 `TableProvider::scan(...)`，对 Parquet/CSV/JSON 而言生成统一的 **`DataSourceExec`**；
- `LogicalPlan::Filter` → `FilterExec`；
- `LogicalPlan::Projection` → `ProjectionExec`；
- `LogicalPlan::Aggregate` → 默认直接生成**两阶段聚合**：底层 `AggregateExec(Partial)` + 顶层 `AggregateExec(FinalPartitioned)`（若物理优化后两者之间没有插入 Exchange 算子，再由 `CombinePartialFinalAggregate` 合并为单阶段 `Single` / `SinglePartitioned`）；
- `LogicalPlan::Join` → 等值连接默认生成 `HashJoinExec`（初始模式设为 `PartitionMode::Auto`，留给物理优化器拍板；若配置 `prefer_hash_join = false` 则生成 `SortMergeJoinExec` 排序归并连接），笛卡尔积生成 `CrossJoinExec`，纯非等值连接生成 `NestedLoopJoinExec`（嵌套循环连接，特定范围连接可启用 `PiecewiseMergeJoinExec` 分段归并范围连接）；
- `LogicalPlan::Sort` → `SortExec`；
- `LogicalPlan::Extension` → 遍历注册的 `ExtensionPlanner`（自定义物理算子翻译扩展接口），交给第三方自定义物理算子。

### 2. `ExecutionPlan` Trait：静态蓝图 vs 动态流实例

理解 DataFusion 物理执行层最关键的一条心智边界是：**`ExecutionPlan` 树本身是不可变的“静态蓝图”，并不持有查询运行期数据；只有调用 `execute(partition, task_ctx)` 时，它才会为该分区实例化一条独立的异步数据流状态机。**

它的核心接口契约精炼而强大（节选核心方法，省略了 `as_any`、`children`、`with_new_children` 等树结构方法）：

```rust
pub trait ExecutionPlan: Any + Debug + DisplayAs + Send + Sync {
    // 1. 返回算子名称（用于 EXPLAIN 打印）
    fn name(&self) -> &str;

    // 2. 缓存输出物理属性 (Schema/Partitioning/Equivalence/Bounded)
    fn properties(&self) -> &Arc<PlanProperties>;

    // 3. 声明对每个子节点的数据分布要求 (另有简写 required_input_distribution)
    fn input_distribution_requirements(&self)
        -> InputDistributionRequirements;

    // 4. 声明对每个子节点的局部排序要求 (None 或 LexRequirement)
    fn required_input_ordering(&self)
        -> Vec<Option<OrderingRequirements>>;

    // 5. 核心执行入口：为第 partition 号分区返回跨线程异步流
    fn execute(&self, partition: usize, context: Arc<TaskContext>)
        -> Result<SendableRecordBatchStream>;
}
```

三个细节体现了极高的 Rust 系统设计水准：
1. **`Send + Sync` 约束**：整棵物理树被 `Arc<dyn ExecutionPlan>` 包裹，驱动层会同时为 `partition = 0..N` 并发调用 `execute`，因此算子蓝图必须支持多线程安全共享。
2. **缓存 `Arc<PlanProperties>`**：等价属性和分区推导在优化期会被频繁查询，算子在构造时一次性算好并缓存在 `Arc` 中，优化器读取 `properties()` 几乎零开销。
3. **拆解 `SendableRecordBatchStream`**：它的真实类型定义是 `Pin<Box<dyn RecordBatchStream + Send>>`。不熟悉 Rust 异步的读者可以这样拆解理解：
   - `RecordBatchStream` 本质就是异步迭代器 `Stream<Item = Result<RecordBatch>>`（外加一个 `schema()` 方法），每次被 `.poll_next()` 驱动时，要么立刻吐出一批 `RecordBatch`（`Poll::Ready(Some(Ok(batch)))`），要么因为正在等 S3 网络回包而交出线程控制权（`Poll::Pending`），让 Tokio 线程立刻切去算其他就绪分区！
   - `dyn ... + Send` 表示任意具体算子流实现，且允许在 Tokio 多线程工作池之间安全迁移；
   - `Box<...>` 把编译期大小未知的具体流状态机放到堆上；
   - `Pin<...>` 向 Rust 编译器保证这个异步状态机的堆内存地址永远固定不变，防止状态机内部自引用指针悬垂。

### 3. `EquivalenceProperties`（等价属性系统）：如何省掉昂贵的重复排序与重分区？

很多初级查询引擎只记录“当前输出按哪列排过序”，但这远远不够。DataFusion 专门构建了一套数学严谨的 **`EquivalenceProperties`**（挂在 `PlanProperties` 里），能够追踪三大关系：

1. **列等价类（Equivalence Classes）**：
   经过 `INNER JOIN ON o.user_id = u.id` 后，对于输出中的每一行，数学上必然恒成立 `o.user_id == u.id`。`EquivalenceProperties` 会把 `{o.user_id, u.id}` 放进同一个等价类。于是如果上游数据已经按 `o.user_id` 哈希分区或排好序，下游算子声明“我需要按 `u.id` 排序/分区”时，引擎查询等价类发现两者等价，**直接零成本满足，省掉一次全量重排或 Shuffle！**
2. **常量列追踪（Constants）**：
   经过 `WHERE u.region = 'APAC'` 过滤后，`u.region` 的值在所有输出行中恒为常量 `'APAC'`。如果上游原本按 `order_date ASC` 有序，那么它自动同时满足 `(u.region ASC, order_date ASC)` 和 `(order_date ASC, u.region DESC)`——引擎据此可以消除大量冗余排序！
3. **单调函数与多组等价排序（Orderings）**：
   如果某列 `ts` 已经升序排列，对它应用单调递增函数（如 `date_trunc('day', ts)`）后，结果列依然保持升序！`EquivalenceProperties` 支持记录一个算子同时满足的多组排序顺序，让物理优化器拥有极强的排序复用能力。

### 4. `Partitioning`（现状）vs `Distribution`（需求）

DataFusion 刻意把“数据实际怎么分的”和“算子想要怎么分的”拆成两个清晰概念：

- **`Partitioning`（实际输出分布，挂在 `PlanProperties`）**：
  - `UnknownPartitioning(N)`：有 N 个分区，但各分区内键分布规律未知（例如刚并行扫完 N 个普通 Parquet 文件）；
  - `RoundRobinBatch(N)`：按 `RecordBatch` 轮询均匀打散成 N 个分区（不拆批，只做负载均衡）；
  - `Hash(exprs, N)`：相同 `exprs` 哈希值的行保证落在同一分区；
  - `Range(RangePartitioning)`：按有序切分点做范围分区。
- **`Distribution`（算子输入需求，由 `input_distribution_requirements()` 声明）**：
  - `UnspecifiedDistribution`：无所谓，上游来几路我就开几路并发算（如 `FilterExec`、`ProjectionExec`、`AggregateExec(Partial)`）；
  - `SinglePartition`：必须把所有数据汇成 1 个分区（如全局 `LIMIT`、`AggregateExec(Final)`、`CollectLeft` 的左表建表端）；
  - `HashPartitioned(exprs)`：相同 Key 必须进入同一分区（如 `AggregateExec(FinalPartitioned)`、`Partitioned` 模式的 `HashJoinExec`）。

---

## 四、三大数据搬运算子与 `EnsureRequirements` 四阶段物理优化器

当子节点的 `Partitioning` / `Ordering` 满足不了父节点的 `Distribution` / `OrderingRequirements` 时，物理优化器自动插入三大“搬运工（Exchange）”算子搭桥：

### 1. 三大核心数据搬运算子

| 算子名称 | 分区变换 | 是否保序 | 内部机制与背压设计 |
| :--- | :--- | :--- | :--- |
| `RepartitionExec` | M → N | `preserve_order=false` 乱序；`true` 保序 | 首次 `execute()` 时为每个输入分区启动后台 `SpawnedTask`，通过 **distributor channels（门控式背压：所有输出通道均非空时阻塞发送端）** 分发，并配合 `SharedMemoryReservation` 对缓冲批次记账 |
| `CoalescePartitionsExec` | N → 1 | 否（显式清空排序属性） | 并发拉取 N 个上游流，谁先吐出 `RecordBatch` 就立刻透传给下游，**零拷贝、零归并开销** |
| `SortPreservingMergeExec` | N → 1 | 是（全局有序） | 针对 K 个各自内部有序的上游流，用 **K 路败者树（Loser Tree）** 以 O(log K) 比较代价流式归并；支持 `fetch = n`（LIMIT）——吐满 n 行立刻短路取消全部上游流！ |

### 2. 物理优化器流水线与 `EnsureRequirements` 架构演进

`PhysicalOptimizer` 在执行前依次跑过一系列关键规则：

1. **`OutputRequirements`**：在树顶加临时哨兵，锁住最终查询需要的全局排序或单分区要求，防止中间规则破坏顶层契约。
2. **`AggregateStatistics`**：遇到 `SELECT COUNT(*) FROM parquet_table` 或 `SELECT MIN(id), MAX(id) FROM t` 这类纯靠文件统计信息就能直接算出精确答案的查询时，直接替换成常量结果，**连一个数据页都不扫！**
3. **`JoinSelection`**：把 `HashJoinExec(PartitionMode::Auto)` 拍板定案——检查左右表统计大小，若较小一侧满足 `hash_join_single_partition_threshold`（默认 **4 MiB**）或 `hash_join_single_partition_threshold_rows`（默认 **131,072 行**），直接选 **`CollectLeft`**（并自动把小表换到左端建表，大表免重分区并发探测）；若两表均超阈值或统计信息缺失，则默认选 **`Partitioned`**（双边哈希重分区）。（注：`SortMergeJoinExec` 是在物理规划阶段由 `optimizer.prefer_hash_join = false` 显式选定，而非 `JoinSelection` 自动切换。）
4. **`FilterPushdown`**：把物理过滤条件与动态过滤占位符（Dynamic Filter）继续下推到 `DataSourceExec` / `ParquetSource`。
5. **`EnsureRequirements`（核心大管家）**：统一满足整棵树的分布与排序要求！另外，物理优化管线末尾还包括 `TopKAggregation`（将 `GROUP BY ... ORDER BY agg LIMIT n` 转为流式 TopK 聚合）、`LimitPushdown`、`ProjectionPushdown`、`EnsureCooperative`（为纯 CPU 算子注入协作式异步让出检查点，缓解 Tokio 饥饿）以及文件扫描切分（`repartition_file_scans = true` 会按字节范围将 64 个文件均衡切分给 `target_partitions = 16` 个并发分区）。

> **DataFusion 57 架构演进亮点：为什么把 `EnforceDistribution` 和 `EnforceSorting` 合二为一？**
> 在早期版本的 DataFusion 中，分布校验（`EnforceDistribution`）和排序校验（`EnforceSorting`）是两条独立先后运行的规则。社区在实践中发现了一个棘手的**非幂等冲突**：后执行的 `EnforceSorting` 为了优化性能，会把 `SortExec` 往下推（`pushdown_sorts`），结果无意间破坏了前面 `EnforceDistribution` 刚刚建立好的哈希分区不变量！
> 因此在 DataFusion 57 中，两条规则被彻底重构成一个单一、严格幂等的 **`EnsureRequirements`**，按严谨的四阶段推进：
>
> - **Phase 0（自顶向下归一化）**：归一化 `InterleaveExec` 并兜底解析残留的 `Auto` Join 模式。
> - **Phase 1（自顶向下 Join Key 重排）**：对多列 Join（如 `ON a.x = b.x AND a.y = b.y`），调整哈希键顺序以尽量复用上游已有的 `Hash` 分区，避免无谓重分区（`top_down_join_key_reordering = true`）。
> - **Phase 2（自底向上统一约束）**：先执行分布校验（插入最少的 `RepartitionExec` / `CoalescePartitionsExec`），紧接着在分布已固定的节点上执行排序校验（插入必要的 `SortExec`，或利用 `EquivalenceProperties` 消除冗余排序）。
> - **Phase 3（并行化与部分排序收尾）**：
>   - **3a `parallelize_sorts`**：把低效的“先 `CoalescePartitions` 合 1 路 → 单核 `SortExec`”自动改写成“**16 核并行局部 `SortExec` → `SortPreservingMergeExec`**”，让排序阶段充分多核并行（最终的 `SortPreservingMergeExec` 归并仍为单线程），整体吞吐显著提升！
>   - **3b `replace_with_partial_sort`**：若输入已按前缀列有序（如已按 `a` 排好序，查询要求 `ORDER BY a, b`），自动替换为更轻量的 `PartialSortExec`，只需在每个相同 `a` 的小分组内部局部排序，内存占用骤降！

---

## 五、实战 SQL 的多核物理执行全景图

现在，把第 02 章优化后的电商分析逻辑树交到 16 核机器的物理规划与 `EnsureRequirements` 手里，最终生成的 16 核并行物理流水线如下（为便于阅读，图中以 4 路示意 16 核并行）：

```text
【左支: users (< 4 MiB)】         【右支: orders (64 个 Parquet 文件)】
DataSourceExec: users (3 列)      DataSourceExec: orders (5 列, 16 分区)
  │ (Parquet 裁剪 + tier='VIP')     │ (5 级裁剪 + DynamicFilter 埋伏)
  ▼                                 ▼
FilterExec: tier='VIP'            FilterExec: status='PAID' AND amt>50
  │ (内建小批合并 + 投影留 2 列)    │ (内建小批合并至 8192 行 + 留 4 列)
  ▼                                 │
CoalescePartitionsExec (N → 1)      │
  │ (满足 SinglePartition 要求)     │
  └────────────────┐   ┌────────────┘
                   ▼   ▼
  HashJoinExec (CollectLeft, left=users, right=orders, 16 分区并行探测)
    │ (16 核无锁共享左表哈希表，输出 [region, order_id, amt, disc])
    ▼
  AggregateExec (内层 Partial: groupBy=[region, order_id], 16 核本地)
    │
    ▼ [RepartitionExec: Hash([region, order_id], 16)] ◄─ EnsureReq 插入
    │
  AggregateExec (内层 FinalPartitioned: 16 核并行去重与局部汇总)
    │
    ▼
  AggregateExec (外层 Partial: groupBy=[region], 16 核压至几十行)
    │
    ▼ [RepartitionExec: Hash([region], 16)]           ◄─ EnsureReq 插入
    │
  AggregateExec (外层 FinalPartitioned: 16 核产出最终 region 指标)
    │
    ▼
  ProjectionExec (重命名 order_cnt, net_revenue)
    │
    ▼ [SortExec: net_revenue DESC, fetch=10] (16 核并行 TopK 堆)
    │
    ▼ [SortPreservingMergeExec: fetch=10] (败者树归并 16×10 行取前 10)
    ▼
  SendableRecordBatchStream (仅输出 10 行最终结果！)
```

请细细品味这张图里的每一处精妙配合：
1. `users` 表极小，`JoinSelection` 自动把它翻到左端走 `CollectLeft`，大表 `orders` 完全不用为了 Join 做全表哈希重分区，省掉数十 GB 跨核内存搬运！
2. 哪怕 `orders` 文件大小分布不均，DataFusion 57 默认开启 **`execution.enable_file_stream_work_stealing = true`**，空闲的读取分区会动态窃取尚未扫描的文件组，彻底避免“15 个核干完等 1 个核”的尾部拖尾。
3. 顶层排序经过 `parallelize_sorts` + `fetch=10` 下推，每个核只需维护一个容量为 10 的小堆，最后用败者树归并 160 行输出 10 行——全程连一个完整大排序都没发生！

---

## 六、性能收益、异步运行时隔离陷阱与适用边界

### 核心收益

- **云原生对象存储 I/O 与计算无缝重叠**：在 S3/GCS 延迟 20–50 ms 的网络环境下，Tokio 异步流让少量线程即可并发挂起几十个文件预取请求，同时持续驱动 CPU 跑已到达批次的 SIMD 向量化计算，实现“网络打满、CPU 也打满”。
- **开发自定义算子极度省心**：开发者只需在 `ExecutionPlan` 上诚实声明 `properties()` 和 `input_distribution_requirements()`，剩下的分区对齐、并发排序、小批合并全部由 `EnsureRequirements` 自动兜底。

### 生产必须警惕的头号陷阱：Tokio 异步运行时混用与线程饿死

这是把 DataFusion 嵌入线上 Rust 服务（如 Axum/Tonic 等异步 HTTP/gRPC 微服务框架）时**最容易踩中的致命生产事故**：

Tokio 的默认多线程运行时是按**I/O 密集型短轮询**设计的——它假设每个异步任务的 `poll()` 只需几微秒就会返回 `Pending` 或 `Ready`。但 DataFusion 里的一个向量化计算批次（如对 8192 行做复杂正则匹配、或建一个千万行哈希表），单次 `poll_next()` 可能会连续占用 CPU 线程 **数毫秒甚至数十毫秒**！

如果你直接把 DataFusion 查询丢进处理业务 HTTP/gRPC 心跳和健康检查的**同一个 Tokio Runtime**，几条并发重查询瞬间就能占满全部 Tokio Worker 线程，导致：
- 业务接口响应超时、Kubernetes Liveness Probe（容器存活健康检查探针）心跳失败被误杀重启；
- 更隐蔽的是**死锁/饥饿风险**：负责从 S3 读取网络包的 I/O 回调迟迟抢不到线程，反过来把正在等数据的查询也卡死。

**工业界标准解法（InfluxDB 3 / GreptimeDB 最佳实践）**：
为服务严格拆分两个独立的 Tokio Runtime：
1. **I/O 与控制面 Runtime**：专门运行 HTTP/gRPC 接口、心跳探针以及 `ObjectStore` 的底层网络 I/O；
2. **CPU 专用计算 Runtime（Dedicated Compute Pool）**：专门运行 DataFusion 查询执行流，线程数严格绑定到分配给计算的物理核数（并与 `target_partitions` 对齐）。

---

理顺了多核异步流如何把数据送进每个算子后，下一章 [04-joins-aggregations-and-spilling.md](04-joins-aggregations-and-spilling.md) 我们将钻进最吃 CPU 和内存的三大有状态重型算子内部——`HashJoinExec`、`AggregateExec`、`SortExec`——以及保护引擎绝不 OOM 的 `MemoryPool` 与外部溢写体系。


---

<a id="part-5"></a>

## 04 Hash Join、分组聚合、外部排序与内存溢写：如何在有限内存下安全跑完大表查询

在查询引擎的众多算子里，`FilterExec` 和 `ProjectionExec` 属于“过路流水线算子”——上游来一批 8192 行、算完、吐给下游、立刻释放，哪怕扫描 1 TB 数据，常驻内存也只有几 MB。

真正决定 OLAP 引擎性能上限、同时也是线上 **OOM（Out of Memory）头号元凶** 的，是三大必须攒住中间状态的**有状态重型算子（Stateful / Blocking Operators）**：

1. **连接（`HashJoinExec` / `SortMergeJoinExec`）**
2. **分组聚合（`AggregateExec`）**
3. **全局排序（`SortExec` / `ExternalSorter`）**

这一章，我们直接钻进这三大算子以及 **`MemoryPool` 内存治理体系** 的内部数据结构与算法细节里，看清 DataFusion 如何在单机多核上把吞吐榨到极致，又如何在内存见底时优雅地落盘（Spill to Disk）保命。

---

## 一、零门槛前置背景：复杂度算术与防 OOM 直觉

### 1. 三种物理 Join 算法的核心权衡

假设我们要把左表 M 行和右表 N 行按等值条件 `o.user_id = u.id` 连接：

- **Hash Join（哈希连接）**：
  - 先把较小一侧（**Build 端**，M 行）全量读入内存建哈希表，再流式扫描较大一侧（**Probe 端**，N 行）逐行 O(1) 探测匹配。
  - 时间复杂度 **O(M + N)**；内存占用约为小表有效数据体积的 **1.5×–2.5×**（含哈希桶与链式索引）。只要小表能装进内存，它几乎总是最快的。
- **Sort-Merge Join（排序归并连接）**：
  - 先把两张表各自按连接键排好序，再用两个游标像拉拉链一样同步从头扫到尾。
  - 时间复杂度 **O(M log M + N log N)**；若输入已经按连接键有序，则退化为线性 **O(M + N)**，且仅需极小内存缓冲相同 Key 的窗口行，非常适合双超内存大表连接。
- **Nested Loop Join（嵌套循环连接）**：
  - 对非等值连接（如 `a.ts BETWEEN b.start AND b.end`）无法建哈希表，只能两层循环逐对比较，复杂度高达 **O(M × N)**，大表场景应极力避免。

### 2. 两阶段分组聚合（Partial + Final）的跨核搬运算术

假设在 16 核机器上对 **10 亿行**订单表执行 `SELECT region, SUM(amount) FROM orders GROUP BY region`（全球共有 200 个大区）：

- **笨办法（直接重分区再聚合）**：先按 `region` 对 10 亿行做哈希拆分、跨核拷贝、走异步 Channel 发给 16 个聚合分区——中间需要跨核搬运 **10 亿行**！
- **聪明办法（两阶段聚合）**：
  1. **第一阶段（`Partial` 局部聚合）**：16 个核心各自在本地先把 6250 万行压缩成 200 行局部汇总状态；
  2. **第二阶段（`FinalPartitioned` 最终聚合）**：只需把 `16 × 200 = 3200` 行按 `region` 重分区并合并累加！
  - 跨核搬运数据量从 **10 亿行骤降到 3200 行——整整缩小 312,500×！**

### 3. 为什么必须内置 `MemoryPool` 与外部溢写（Spill）？

操作系统不会温柔地提醒你的查询“内存还剩 5% 请慢点算”。一旦进程实际占用触碰容器 cgroup（Linux 控制组，用于限制容器 CPU/内存上限的内核机制）内存上限，Linux OOM Killer（内存耗尽内核杀手）会直接发出 `SIGKILL`（不可拦截的强制终止信号）把整个数据库服务进程瞬间杀死，正在运行的几十个其他租户查询全军覆没。

现代嵌入式引擎必须内置一套 **协作式内存账本**（`MemoryPool`）和**外存溢写机制（Out-of-Core Spill）**：算子在申请大块状态内存前先向账本记账；配额触顶时，可溢写算子主动把当前内存里的中间状态序列化成临时磁盘文件、释放内存继续算，最后再流式多路归并输出。

---

## 二、主流引擎有状态算子与防 OOM 能力对比

| 引擎 | 核心 Join 与聚合数据结构 | 内存管控与 Spill（落盘）体系 | 架构取舍 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 扁平链式 `JoinHashMapU32/U64` + 向量化 `GroupsAccumulator` + 动态过滤 | 统一 `MemoryPool`（支持 `FairSpillPool`）+ Sort / Grouped Agg / SMJ（排序归并连接）Arrow IPC（Arrow 进程间/落盘零反序列化二进制格式）落盘（HashJoin Build 端不可溢写） | 强调多租户确定性内存天花板与插件化扩展 |
| DuckDB | 极致调优的向量化哈希表 + 统一 Buffer Manager（缓冲池管理器） | 深度集成 Buffer Pool，超内存自动换出到临时文件，单机超内存极稳 | 深度绑定内部列存格式，不易拆出独立内存策略 |
| Apache Spark SQL | Broadcast / Shuffle Hash / Sort-Merge Join 自动切换 | Tungsten（Spark 堆外内存与代码生成引擎）统一内存管理器 + 成熟外排落盘 | 面向分布式大内存集群，单机精细控存不如 Rust |
| ClickHouse | 两级哈希表（Two-Level Hash Table）与外部聚合 | 支持按查询配置 `max_bytes_before_external_group_by` / `sort` 阈值落盘 | 默认追求极限内存吞吐，需手动调参防单查询打爆 |

---

## 三、四大核心子系统内部机理深度剖析

### 子系统 1：`HashJoinExec`——扁平链式哈希表、共享建表与动态过滤下推

在 DataFusion 中，`HashJoinExec` 有一条铁律：**左表（`left`）永远是 Build 端，右表（`right`）永远是 Probe 端**。哪怕原 SQL 写的是“大表 LEFT JOIN 小表”，物理优化器 `JoinSelection` 也会在统计显示右表更小时，自动把左右表互换，同时把 `LeftJoin` 语义翻转为 `RightJoin`。

#### 1. 两种并行模式与 `OnceAsync` 无锁共享

- **`CollectLeft`（广播建表模式）**：左表被 `CoalescePartitionsExec` 汇成 1 个分区，全查询**只建一份哈希表**，封装在 **`Arc<OnceAsync<JoinLeftData>>`** 中。当右表 16 个 Probe 分区并发启动时，第一个到达的分区负责拉取左表并构建哈希表，其余 15 个分区只需异步 `.await` 同一个 `OnceAsync` 句柄；建表完成的瞬间，16 个核心立刻对这份不可变哈希表并发探测（对 `Inner`/`Semi`/`Anti` 连接为完全无锁只读探测；对需要输出未匹配左行的 `Left`/`Full` 外连接，还会维护一份共享的 visited bitmap 位图与探测计数，以便所有分区结束后补吐未匹配左行）。
- **`Partitioned`（分区并行模式）**：当左右表都超过广播阈值（默认 `4 MiB` 或 `131,072` 行）时，`EnsureRequirements` 在两侧按 Join Key 插入哈希重分区 `RepartitionExec`。第 `i` 号分区只消费左表第 `i` 分区建局部哈希表，并探测右表第 `i` 分区，内存与 CPU 随核数完全隔离、线性扩展。

#### 2. 为什么不用 `HashMap<Key, Vec<usize>>`？揭秘 `JoinHashMapU32`

如果在 1000 万行 Build 端上用 Rust 标准库 `HashMap<Key, Vec<usize>>`，每个不同 Key 都要在堆上单独分配一个 `Vec`，会产生上千万次碎片化堆分配和指针跳跃，CPU 缓存命中率惨不忍睹。

DataFusion 设计了极度紧凑的 **`JoinHashMapU32`**（40 亿行以内，超大规模自动用 `JoinHashMapU64`），基于 `hashbrown`（基于 Google SwissTable 算法的高性能开放寻址哈希表）与扁平链式数组构建：

```text
  JoinHashMapU32 内存布局（零碎片堆分配）：
  ┌──────────────────────────────────────────────────────────
  │ map: hashbrown::HashTable<(u64, u32)>
  │   (64位哈希值, 该桶最新 Build 行号 + 1) ◄── SIMD 组探测
  └──────────────────────────┬───────────────────────────────
                             │ 指向最后一条匹配行 (row_idx + 1)
                             ▼
  ┌──────────────────────────────────────────────────────────
  │ next: Vec<u32>（长度 = Build 总行数，一块连续大数组）
  │   next[row_idx] 存同一哈希桶的上一条行号（0 表示链尾）
  └──────────────────────────────────────────────────────────
  外加快速标记 chained: bool
  ──► 若 Build 端所有键唯一（无冲突链），Probe 直接 O(1) 命中，
      完全跳过链表遍历循环！
```

当 Build 端极小且连接键是密集整数时（行数 ≤ `1024` 且键密度 ≥ `0.15`，对应 `perfect_hash_join_small_build_threshold` 与 `perfect_hash_join_min_key_density`），DataFusion 甚至能跳过哈希计算，直接用 **Perfect Hash Join（直接数组下标寻址）** 实现极致 O(1) 探测！

Probe 阶段的每批 8192 行完全向量化执行：
1. 对右表批次的所有 Join Key 列批量调用 `create_hashes` 算出一个 `Vec<u64>`；
2. 跳过含 `NULL` 的键（普通等值连接 `NULL != NULL`；`IS NOT DISTINCT FROM` 走 `NullEquality::NullEqualsNull`），批量查表产出匹配行号对 `(left_indices, right_indices)`；
3. 对哈希命中的候选行做真实键值相等性复核（防止 64 位哈希碰撞），若有非等值条件（如 `AND o.ts < u.expire_ts`）则应用 `JoinFilter`；
4. 调用 Arrow `take` 内核按索引向量一次性组装出输出 `RecordBatch`（并直接应用 `projection` 裁掉不再需要的连接键列）。

#### 3. 杀手级运行时加速：Dynamic Filter Pushdown（动态过滤下推）

考虑一个典型场景：`orders`（10 亿行）JOIN 筛选后的 100 名重点大客户 `users`（或按租户/时间聚集的一批客户）。静态优化器在规划期根本不知道这 100 个用户的 `user_id` 集合是多少，按理说 `orders` 必须老老实实把 2026 年全部订单扫完再送进 Probe 端。

但 DataFusion 57 默认开启 **`optimizer.enable_dynamic_filter_pushdown = true`**（含 `enable_join_dynamic_filter_pushdown = true`）：

```text
  [物理优化阶段]
  在右表 orders 的 ParquetSource 中预埋 DynamicFilter (初值 true)
         │
  [运行时阶段]
  1. HashJoinExec 先消费左表 users（100 行），建好 JoinHashMapU32
  2. 建表完成瞬间，立刻算出左表所有 user_id 的精确统计：
     - Min/Max 区间边界：user_id BETWEEN min_id AND max_id
     - 基数 ≤ 150 且体积 ≤ 128 KiB → 生成精确 IN (id1, id2, ...) 集合
  3. 更新共享的 DynamicFilterPhysicalExpr
  4. 右表 orders 打开 Parquet 文件时读取最新快照，结合 Bloom Filter
     与 Row Group/Page 统计跳过大量不可能匹配的块！
```

需要注意三个边界条件：
1. **Min/Max 区间剪枝只在连接键有序或聚集时效果显著**：如果左表有 2 万个分散在整个值域的 ID，Min/Max 区间几乎覆盖全表，统计裁剪难以生效；而当左表基数 ≤ `150` 时生成的精确 `IN` 列表配合 Parquet Bloom Filter 威力极大。
2. **默认作用于元数据级裁剪**：在默认的 `parquet.pushdown_filters = false` 下，动态过滤用于文件/Row Group/Page 统计裁剪；若需在解码阶段按行级过滤，需开启 `pushdown_filters = true`。
3. **`Partitioned` 模式下的同步**：在分区并行模式下，动态过滤需等所有分区的 Build 端全部建表完毕汇总边界后才能发布。

---

### 子系统 2：`AggregateExec`——五种模式、`GroupValues`、向量化累加与自适应跳过

#### 1. 五种 `AggregateMode` 完整分工

| `AggregateMode` | 输入分区要求 | 职责与典型触发场景 |
| :--- | :--- | :--- |
| `Partial` | 任意分区（多核并行） | 第一阶段：把原始行压缩为中间状态（如 `AVG` 输出 `sum` + `count` 两列） |
| `Final` | `SinglePartition` | 第二阶段（单分区）：合并来自各 `Partial` 的状态并输出最终值 |
| `FinalPartitioned` | `HashPartitioned(group_by)` | 第二阶段（多核并行）：按分组键重分区后，各核并行合并状态并输出最终值 |
| `Single` | `SinglePartition` | 单阶段（单分区）：输入本就 1 个分区时由 `CombinePartialFinalAggregate` 合并 |
| `SinglePartitioned` | `HashPartitioned(group_by)` | 单阶段（多核并行）：输入已按分组键哈希分区时，省去 `Partial` 一步算完 |

#### 2. `GroupValues` + `GroupsAccumulator`：彻底消灭每组一个堆对象

传统数据库写 `GROUP BY`，往往是 `HashMap<GroupKey, Vec<Box<dyn Accumulator>>>`——如果有 100 万个分组，堆上就有几百万个零散小对象，光内存分配和指针追踪就能把 CPU 拖垮。

DataFusion 把分组聚合彻底**列式向量化**为两步：

1. **键映射（`GroupValues::intern`）**：为输入批次的 8192 行查表或分配从 `0` 开始连续递增的整数 **`group_id: usize`**（`0, 1, 2, ...`），写入一个长度为 8192 的 `groups: Vec<usize>`。
   - **单列原生数值/字节（含 `Decimal128`）**：走特化极速实现（`single_group_by/`），直接用原生类型查表，无需任何行格式编码；
   - **多列组合**：优先走列式特化多列实现（`multi_group_by/`）；
   - **任意复杂嵌套类型（Struct/List/复杂变长组合等）**：兜底走 `GroupValuesRows`，利用 `arrow-row` 的 **`RowConverter`** 把多列批量编码为紧挨着存放、可直接按字节序比较和哈希的紧凑二进制行（OwnedRow）。
2. **向量化累加（`GroupsAccumulator::update_batch`）**：每个聚合函数（如 `SUM`、`COUNT`、`MIN`、`MAX`）内部不再为每个分组分配对象，而是只维护一块连续的扁平数组 `values: Vec<f64>` 和空值位图 `NullBufferBuilder`！收到 8192 行的 `amount` 数组和 `groups` 索引数组后，核心热循环简单得像教科书一样极致高效：

```rust
// 概念示意：零堆分配、零虚函数、连续内存下标直达！
for (row_idx, &group_id) in groups.iter().enumerate() {
    self.values[group_id] += amounts[row_idx];
}
```

#### 3. `PartialHashAggregateStream` 与 `FinalHashAggregateStream` 的精妙自适应

DataFusion 将两阶段流清晰拆分为两个专用状态机，各怀绝技：

- **`PartialHashAggregateStream`（局部聚合流）**：
  1. **内存紧张“早吐（Early Emit）”零落盘**：局部聚合根本不需要写磁盘！当 `reservation.try_grow` 返回内存不足时，它只需把当前哈希表里攒好的中间状态直接 `emit` 给下游 `Final` 算子，清空哈希表继续算下一批即可。
  2. **`SkipAggregationProbe`（高基数自动跳过）**：想象执行 `GROUP BY order_id`（几乎每行都是唯一分组）。如果 `Partial` 傻傻地把 1 亿行插进哈希表，压缩比接近 1:1，等于白白多做了一遍全量哈希插入！当查询中所有累加器都支持 `convert_to_state` 时，`SkipAggregationProbe` 会在处理满 **`100,000` 行**（`skip_partial_aggregation_probe_rows_threshold`）后检查压缩比：一旦 `不同分组数 / 输入行数 > 0.8`（`skip_partial_aggregation_probe_ratio_threshold`），它立刻自动切换到**直通模式（Bypass）**，不再做局部哈希，直接把原始批次包装成中间状态透传给 `Final` 阶段，省去高基数场景下无效的局部哈希插表开销。
  3. **TopK 聚合快路径（`GroupedTopKAggregateStream`）**：当开启 `optimizer.enable_topk_aggregation = true`（默认开启）且查询形如 `GROUP BY ... ORDER BY agg LIMIT K` 时，针对特定单聚合模式还会直接启用流式 TopK 聚合，进一步压低内存占用。
- **`FinalHashAggregateStream`（最终聚合流）**：
  - `Final` 阶段不能随便把未汇总完的分组提前吐给用户，因此一旦内存触顶，它会触发 **有序 Spill**：将当前内存哈希表里的全部中间分组按 Group Key 排序，写成一个 Arrow IPC 格式的有序临时文件，清空哈希表并向 `MemoryPool` 归还内存；
  - 等上游全部输入消费完毕后，把所有磁盘有序临时文件（连同内存残留分组）送入 `SortPreservingMerge` 流式按 Key 归并，再喂给 `ClusteredFinalAggregateStream` 边归并边合并相同 Key 的累加状态——全程只需 O(文件数) 的极小内存，就能安全跑完远超物理内存的高基数 `GROUP BY`！

---

### 子系统 3：`SortExec` 与 `ExternalSorter`——TopK 堆快路径与外排防死锁设计

`SortExec` 收到排序请求时，会智能分流到两条截然不同的执行引擎：

1. **带 `LIMIT K`（`fetch: Some(k)`）的 TopK 优先队列快路径**：
   - 对于 `ORDER BY o.amount DESC LIMIT 10`，绝不把千万行全排一遍！`SortExec` 启用专用 **TopK 堆**，内存中永远只保留当前最大的 K 行，空间复杂度从 O(N) 暴降到 **O(K)**（时间复杂度 O(N log K)）。
   - 更进一步，当排序键可以直接追溯到扫描列时（如 `o.amount`，注意：若排序键是聚合结果如 `net_revenue` 则无法越过 `AggregateExec` 下推），默认开启的 **`optimizer.enable_topk_dynamic_filter_pushdown = true`** 会在堆的第 K 名门槛值更新时（例如当前第 10 名订单金额达到 50,000），把动态谓词 `o.amount > 50000` 同步给底层扫描器，扫描越往后、剪掉的块越多！
2. **全量外部排序路径（`ExternalSorter`）**：
   - 不断拉取上游 `RecordBatch` 放进 `in_mem_batches`，每批都向 `reservation.try_grow(bytes)` 记账。
   - 如果全部输入在内存里就攒完了，且总字节数小于 `sort_in_place_threshold_bytes`（默认 **1 MiB**），直接合并成一个大 `RecordBatch` 原地排序输出；否则对每个批次分别排好序再用败者树归并。
   - **防死锁核心设计：`merge_reservation`（默认 `sort_spill_reservation_bytes = 10 MiB`）**：
     试想一个致命陷阱：如果排序算子把 100% 的内存配额全用来存 `in_mem_batches`，当内存满触发溢写时，排序归并算法本身也需要几 MB 临时工作区内存——此时向 `MemoryPool` 申请归并内存会再次失败，直接死锁报错！
     `ExternalSorter` 在启动之初就提前预留了一块独立的 `merge_reservation`（默认 10 MiB）作为**救生安全垫**。一旦 `in_mem_batches` 触发内存上限，它立刻释放 `merge_reservation` 交给排序归并流程，把内存里的全部批次排成一个有序流，按 `max_spill_file_size_bytes`（默认 **128 MiB**）切分写成 Arrow IPC 临时文件（`spill_compression` 可选 `uncompressed` 不压缩、`lz4_frame` 极速压缩或 `zstd` 高压缩比算法），然后清空 `in_mem_batches` 归还配额并重新预留 `merge_reservation` 继续接数据。全部输入结束后，若临时文件过多，还会自动启动**多级归并（`multi_level_merge`）**，防止同时打开数百个文件句柄撑爆内存！

---

### 子系统 4：`MemoryPool`、`MemoryReservation` 与 `FairSpillPool` 公平算法

首先必须建立一个核心认知：**DataFusion 的 `MemoryPool` 不是替换系统的 `malloc`/`jemalloc`（通用操作系统堆内存分配器），而是一套轻量级的“协作式内存记账（Cooperative Accounting）”框架**。

每个重型算子（如每个分区的 `ExternalSorter`、`FinalHashAggregateStream`、`HashJoinExec`）通过 `MemoryConsumer::new(name).with_can_spill(true/false)` 向 `MemoryPool` 注册，换取一个 **`MemoryReservation`** 凭证：

- 申请大内存前调用 `reservation.try_grow(bytes)`；超限时返回 `Err(DataFusionError::ResourcesExhausted)` 且不修改已用计数；
- 释放内存时调用 `reservation.shrink(bytes)`；
- 依托 Rust 的 **RAII（资源获取即初始化，依靠 `Drop` Trait 在对象离开作用域时自动清理）**：无论算子是正常跑完、遇到 `LIMIT` 提前取消，还是中途报错（在默认的 `panic = unwind` 模式下包括 panic 栈展开），只要流对象离开作用域，`MemoryReservation::drop` 保证 100% 归还全部预留额度，杜绝内存账本泄漏。

```text
  上游 RecordBatch 涌入（Sort / FinalAgg / HashJoin）
          │
          ▼  reservation.try_grow(additional_bytes)
  ┌───────────────────────────────────────────────────
  │ MemoryPool（统一账本）
  │ GreedyMemoryPool (无锁) / FairSpillPool (Mutex公平)
  └────────────────────────┬──────────────────────────
                           │
           ┌───────────────┴──────────────┐
           │ Ok(()) 额度充足               │ Err(ResourcesExhausted)
           ▼                              ▼
     留在内存累加/建表               是否支持 Spill？
                                 ┌────────┴────────┐
                                 │ 否(HashJoin等)  │ 是(Sort/FinalAgg)
                                 ▼                 ▼
                         优雅报错返回调用方   1. 整理/排序当前状态
                         (不触发 OOM Kill)   2. 写 Arrow IPC 临时文件
                                             3. 清内存并 shrink 归还
                                             4. 消费完后多路流式归并
```

#### `GreedyMemoryPool` vs `FairSpillPool`：用精确数字看清为什么生产首选公平池

DataFusion 内置三种核心池（外加统计 Top 消费者的监控包装器 `TrackConsumersPool`）：

1. **`UnboundedMemoryPool`（默认）**：不限制内存，仅适合开发测试或外部已有绝对充足内存的环境。
2. **`GreedyMemoryPool`（贪婪池）**：底层仅靠一个无锁 `AtomicUsize`（多线程原子整数计数器）实现先到先得。性能极高，但存在致命的**多并发饿死陷阱**：假设 4 GB 内存池里同时跑着 4 个并行排序分区，分区 0 抢先读得快，一口气吃掉 3.9 GB；分区 1、2、3 刚启动连 10 MiB 的 `merge_reservation` 都抢不到，立刻直接报错 `ResourcesExhausted` 失败！
3. **`FairSpillPool`（公平溢写池，生产强烈推荐）**：内部通过 `Mutex`（互斥锁，保证多线程安全更新共享状态）维护状态，将消费者严格分为 **不可溢写**（`unspillable`）和 **可溢写**（`spillable`）两类：
   - 不可溢写消费者先到先得（注意：若不可溢写消费者如巨大 HashJoin 吃光池子，依然可能挤压可溢写消费者）；
   - 可溢写消费者严格按当前活跃人数均分剩余可用内存，核心公式为：

```text
单个可溢写消费者上限 = (pool_size - unspillable) ÷ num_spill_consumers
```

**算一笔直观的生产账**：假设你给 DataFusion 分配了 **4096 MiB** 的 `FairSpillPool`，当前正在同时运行 1 个不可溢写的 `CollectLeft HashJoin`（占用了 **512 MiB**）和 **4 个并行排序分区**（`num_spill = 4`）：
- 可溢写总盘子 = `4096 - 512 = 3584 MiB`；
- 每个排序分区公平获得个人配额 = `3584 ÷ 4 = 896 MiB`！
- 任何一个排序分区涨到 896 MiB 时就会体面地触发 Spill 落盘并归还内存，绝不会把其他 3 个兄弟分区饿死！

---

## 四、适用边界与工程避坑要点

1. **Spill 是“安全气囊”，不是“涡轮增压器”**：
   一旦触发磁盘溢写，吞吐会立刻受限于本地盘顺序读写带宽（通常比纯内存慢 **3×–10×**）。虽然 Arrow IPC 格式几乎零编解码开销，但生产容器务必为 `DiskManager` 的临时目录挂载高速本地 NVMe（高速 PCIe 固态硬盘）/SSD，而非慢速网络盘或容量极小、会直接消耗容器内存的默认 `/tmp` tmpfs（基于内存的临时文件系统）。
2. **极端数据倾斜（Data Skew）依然是单机多核的硬伤**：
   在 `Partitioned` 模式下，如果 80% 的订单都是异常默认值 `user_id = 0`，哈希重分区会把这 80% 的数据全部灌进同一个分区，导致 15 个核空闲、1 个核疯狂 Spill。解决极端业务倾斜通常需要在数据建模层清洗异常值，或在 SQL 中采用“过滤异常键分开算 + `UNION ALL`”的改写策略。
3. **非等值 Join（Range Join）的 O(M × N) 平方级增长**：
   像 `a.ts BETWEEN b.start_ts AND b.end_ts` 这类条件无法走 `HashJoinExec`，会退化为 `NestedLoopJoinExec`。如果两侧表都有几十万行，耗时将呈平方级（二次）恶化；在业务上应尽量增加时间桶（Time Bucket）等值连接条件，将其拉回 `HashJoinExec` 快车道。

---

至此，我们已经把 DataFusion 从 SQL 解析、逻辑优化、异步流式执行到三大重型算子和防 OOM 溢写的全部内核机制彻底打通。下一章 [05-extensibility-and-embedding-tradeoffs.md](05-extensibility-and-embedding-tradeoffs.md) 我们将切换为**系统架构师视角**，看清如何通过 `TableProvider`、`ScalarUDF`/`AggregateUDF`、`OptimizerRule` 和 `ObjectStore` 把 DataFusion 嵌入并改造成你自己的数据库产品。


---

<a id="part-6"></a>

## 05 极致可扩展性与嵌入权衡：如何用 TableProvider、UDF 与 ObjectStore 打造自己的数据库

前四章我们走完了 Apache DataFusion 从 SQL 解析、RBO 逻辑优化、异步向量化流到 Hash Join、分组聚合与内存溢写的全部核心链路。现在，我们切换为**系统架构师视角**，回答那个最根本的工程问题：

**如果你准备基于 DataFusion 打造自己的数据库、湖仓查询层、日志分析平台或嵌入式计算引擎，它究竟开放了哪些扩展插槽、每个插槽有哪些必须守住的契约陷阱，以及什么时候该跳出单机走向分布式？**

---

## 一、零门槛前置背景：什么是“全栈 Trait 插槽”架构？

在软件工程里，“可扩展”经常是一句空洞的宣传语。很多数据库号称支持插件，实际只允许你写一个简单的标量函数；一旦你想接入自研存储格式、把自家倒排索引接入谓词下推、或者新增一条领域专属优化规则，就只能去 Fork 几十万行内核源码，从此踏上“再也合不上上游更新”的维护噩梦。

DataFusion 从架构第一天就把 Rust 的 **Trait（接口契约）** 用到了极致，把查询引擎的每一层都做成了标准化的可替换插槽，**无需 Fork 任何一行内核代码**：

```text
  [插槽 1] 查询前端: SQL / DataFrame / Substrait / PromQL / InfluxQL
           ──► 只要翻译为 LogicalPlan，即可 100% 复用下方全部引擎
                                   │
                                   ▼
  [插槽 2] CatalogProvider / SchemaProvider（对接外部元数据目录）
  [插槽 3] AnalyzerRule / OptimizerRule / PhysicalOptimizerRule
                                   │
                                   ▼
  [插槽 4] ScalarUDFImpl / AggregateUDFImpl / WindowUDFImpl
  [插槽 5] UserDefinedLogicalNode + ExtensionPlanner + ExecutionPlan
                                   │
                                   ▼
  [插槽 6] TableProvider（列裁剪/过滤/Limit 下推）+ FileFormat
  [插槽 7] ObjectStore（S3 / GCS / 本地盘 / 装饰器缓存层）
```

> **图注（首次出现术语速览）**：`AnalyzerRule`（语义分析规则扩展接口）；`WindowUDFImpl`（用户自定义窗口函数接口，简称 UDWF）；`FileFormat`（Parquet/CSV 等底层文件格式读写抽象）。

更关键的是，DataFusion 通过 `SessionStateBuilder` 让你像组装管线一样精细配置上述所有插槽——既可以全盘使用默认组件，也可以精准替换其中某一个零件。

---

## 二、作为“数据库底座”的主流方案深度对比

当你决定不从零手写查询引擎（从零写完 SQL 解析、子查询去相关、向量化 Hash Join、外排溢写和 Parquet 页裁剪通常需要 5–10 名资深工程师投入 2–3 年），摆在面前的四条路线各有得失：

| 对比维度 | 嵌入 Apache DataFusion | 嵌入 DuckDB | 集成 Meta Velox | 基于 Spark SQL 扩展 |
| :--- | :--- | :--- | :--- | :--- |
| 接入自有存储的成本 | 极低：实现 `TableProvider` 即获完整 SQL 与下推 | 中等：通过 Table Function 或 C++ Extension | 较高：需自行拼接 SQL 前端与逻辑优化器 | 中等：DataSource V2（Spark 现代数据源 API）成熟，但受限于 JVM |
| 定制优化器与算子能力 | 极强：每层均为公开 Trait，无需 Fork 内核 | 较弱：优化器与核心算子高度封闭在 C++ 内核 | 强：专注 C++ 向量化算子与执行层 | 强（Catalyst 规则易写），但改 Tungsten 执行难 |
| 跨生态数据互通 | 原生 Arrow，零拷贝对接 Python/Parquet/Flight | 需经 Arrow C Data Interface 转换 | 需在 Velox Vector 与 Arrow 之间转换 | 跨语言/跨进程序列化开销较大 |
| 长期升级与维护成本 | 低：以标准 Cargo 依赖升级（需包薄适配层） | 中等：适合“原样嵌入”，不适合深度拆改 | 较高：C++ 依赖链与编译构建体系较重 | 中等：集群运维和 JVM 调优负担较重 |

---

## 三、四大核心扩展插槽的契约细节与实战避坑

下面我们直接拆解四个最高频使用的核心扩展接口，把每个接口的真实契约、性能分水岭和最容易踩的坑讲透。

### 插槽 1：`TableProvider` 与三态下推协商协议

`TableProvider`（定义于 `datafusion/session/src/table.rs`，并在 `datafusion/catalog/src/table.rs` 重新导出）是把任何数据源变成“一张 SQL 表”的核心入口之一（此外还支持表函数 `TableFunctionImpl`）。无论是内存数组、自研时序存储、Kafka（分布式消息流）、Elasticsearch（全文搜索引擎）还是远程 gRPC 服务，只要实现它并调用 `ctx.register_table("my_table", provider)`，就能立刻和 Parquet 表做任意 `JOIN`、`GROUP BY` 和窗口函数！

它的四个核心方法：
1. `schema(&self) -> SchemaRef`：返回表的完整 Arrow `Schema`；
2. `table_type(&self) -> TableType`：声明是基表（`Base`）、视图（`View`）还是临时表（`Temporary`）；
3. `supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>>`：与逻辑优化器 `PushDownFilter` 协商过滤条件下推；
4. `async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>>`：接收优化器下推的列裁剪索引、过滤谓词和行数上限，返回一个可并行拉取的物理执行计划。

#### 极其优雅的“三态下推协商协议”

你的自定义存储引擎未必能精确执行所有 SQL 过滤条件（比如你的时序索引只支持 `ts >= X` 和标签等值过滤，不支持 `regex_match(msg, 'err.*')`）。DataFusion 为每个过滤条件定义了三种返回值：

- **`TableProviderFilterPushDown::Exact`（精确下推）**：你的数据源向引擎立下军令状——“吐出来的每一行都 100% 满足这个条件”。逻辑优化器会**直接删掉** `TableScan` 上方的逻辑 `Filter` 节点，省掉一次重复计算。
- **`TableProviderFilterPushDown::Inexact`（粗粒度下推）**：你的数据源告诉引擎——“我可以用这个条件跳过大部分无关分片或布隆过滤器块，但吐出来的行里可能还有少量漏网之鱼”。优化器会把条件同时传给 `scan()`，并**保留上层的逻辑 `Filter`**（最终生成 `FilterExec`）做二次精确过滤。
- **`TableProviderFilterPushDown::Unsupported`（不支持，也是默认返回值）**：数据源直接忽略，全部交由上层过滤处理。

#### 实现 `TableProvider` 的三个必踩避坑点

1. **严格遵守 `projection` 的列顺序与 Schema**：`scan()` 返回的 `ExecutionPlan::schema()` 必须与 `projection` 指定的列索引及顺序完全一致，否则会触发物理规划期的 Schema 校验错误。
2. **`limit` 下推与 `Exact` 过滤的正确性契约**：当存在 `Inexact` 或 `Unsupported` 过滤条件时，逻辑 `Filter` 会留在 `TableScan` 之上，`PushDownLimit` 不会越过 `Filter` 下推 `limit`（`scan()` 收到的是 `limit = None`）。真正的契约是：**`limit` 的语义是在传入 `scan()` 的过滤条件全部生效之后的行数上限**——生产中最容易犯的静默算错 Bug，是声明了 `Exact` 却在应用过滤前就提前按 `limit` 截断，或者把只做了粗筛的条件误标成了 `Exact`！
3. **提供统计信息赋能物理优化器**：在自定义 `TableProvider` 返回的 `ExecutionPlan` 中实现 `partition_statistics()`（对应 `TableProvider::statistics()` 的表级接口）返回 `Precision::Exact` 或 `Precision::Inexact` 的行数与字节数，`JoinSelection` 才能准确识别小表走 `CollectLeft` 广播模式，而不是默认走昂贵的 `Partitioned` 重分区。

---

### 插槽 2：`ScalarUDFImpl` 与 `AggregateUDFImpl`——零特权差距的原生向量化扩展

DataFusion 有一个让其他数据库非常羡慕的架构特质：**它的全部内置函数（`datafusion/functions`）和用户自定义函数走的是完全相同的 `ScalarUDFImpl` / `AggregateUDFImpl` Trait！** 没有任何“内置函数走 C++ 特权通道、用户 UDF 性能掉十倍”的鸿沟。

#### 1. `ScalarUDFImpl` 四大关键设计点

- **`signature(&self) -> &Signature`**：声明参数类型签名和极其重要的 **`Volatility`（易变性）**：
  - `Volatility::Immutable`：纯函数（相同输入永远返回相同输出，如 `sha256`、`cos`），允许优化器做**常量折叠**和 **CSE 公共子表达式消除**；
  - `Volatility::Stable`：同一查询内不变但跨查询可变（如 `now()`），允许同查询内复用，禁止跨查询缓存；
  - `Volatility::Volatile`：每次调用结果都可能不同（如 `random()`、`uuid()`），**严禁常量折叠和 CSE 合并**！写错 `Volatility` 是自定义 UDF 最常见的隐蔽 Bug。
- **`invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue>`**：核心向量化求值入口。注意输入参数是 `ColumnarValue` 枚举，既可能是 `ColumnarValue::Array(ArrayRef)`（整列 8192 行），也可能是 `ColumnarValue::Scalar(ScalarValue)`（单值常量）。**性能优化要点**：如果某个参数是常量（如 `regex_match(log_col, '^ERR')` 中的正则模式），直接读取 `ScalarValue` 编译一次正则表达式，切忌盲目把 `Scalar` 展开成 8192 行的数组再逐行编译正则！
- **参与逻辑优化的 `simplify()` 钩子**：用户甚至可以为自己的 UDF 实现 `simplify()` 方法，把 `my_custom_func(x, 0)` 在逻辑优化阶段直接改写成 `x`，与内置函数享有完全同等的编译器级待遇。
- **适配 `Utf8View`**：记住 DataFusion 57 默认将字符串映射为 `Utf8View`，编写字符串 UDF 时应使用 `as_string_view_array` 或借助 `Coercion` 兼容 `Utf8`/`LargeUtf8`/`Utf8View`。

#### 2. `AggregateUDFImpl` 的十倍性能分水岭：`GroupsAccumulator`

编写自定义聚合函数时，接口提供两套累加机制：
- 基础版 **`Accumulator`**（`fn accumulator(...) -> Box<dyn Accumulator>`）：每个分组在堆上实例化一个独立对象。仅适合无 `GROUP BY` 的全局聚合、窗口函数，或快速原型验证。
- 向量化版 **`GroupsAccumulator`**（`fn groups_accumulator_supported(...) -> true` + `fn create_groups_accumulator(...)`）：只创建一个实例，内部用扁平 `Vec` 按连续 `group_id` 批量更新整批 8192 行。

**在百万级高基数 `GROUP BY` 场景下，实现 `GroupsAccumulator` 的性能通常比普通 `Accumulator` 快 5×–10×，内存占用低 3× 以上！** 同时，别忘了正确定义 `state_fields()`（例如自定义加权平均需要传递 `weighted_sum` 和 `weight_total` 两个中间状态列），让你的聚合函数天生支持多核两阶段 `Partial → FinalPartitioned` 并行与内存溢写。

---

### 插槽 3：`OptimizerRule`、`LogicalPlan::Extension` 与自定义 `ExecutionPlan`

如果你的产品有极其独特的领域算子——例如向量数据库的 **HNSW（分层可导航小世界图，主流向量近似近邻索引）近邻检索算子**、时序数据库的 **PromQL 区间对齐降采样算子**，或分布式引擎的 **跨节点 Arrow Flight Shuffle 算子**——DataFusion 提供了端到端贯通的扩展通路：

1. **定义逻辑节点**：实现 `UserDefinedLogicalNodeCore`，包装进 `LogicalPlan::Extension`；
2. **编写优化规则**：实现 `OptimizerRule`（通过 `SessionStateBuilder::with_optimizer_rule` 注入），利用 `TreeNode` 把特定的 `Filter + Sort + Limit` 或函数模式改写成你的自定义逻辑节点；
3. **注册物理翻译器**：实现 `ExtensionPlanner` 并通过自定义 `QueryPlanner` 包装进 `DefaultPhysicalPlanner::with_extension_planners(...)`，再经 `SessionStateBuilder::with_query_planner(...)` 注入会话，将自定义逻辑节点翻译为自定义 `ExecutionPlan`；
4. **无缝接入 `EnsureRequirements`**：只要你的自定义 `ExecutionPlan` 在 `properties()` 中诚实声明输出分区与排序属性，在 `input_distribution_requirements()` 中声明输入要求，`EnsureRequirements` 就会自动在你的算子上下游补齐最精简的 `RepartitionExec` 和 `SortExec`，宛如原生内置算子一般。

---

### 插槽 4：`ObjectStore` 与装饰器模式（零侵入加缓存）

DataFusion 与底层文件系统的交互全部经由独立的 `object_store` crate（`ObjectStore` Trait），统一屏蔽了本地磁盘（`LocalFileSystem`）、AWS S3、GCP（谷歌云）GCS、Azure Blob（微软云对象存储）和 HTTP。

这套抽象带来一个在云原生架构中极受青睐的玩法——**装饰器模式（Decorator Pattern）**：你可以在 `AmazonS3` 客户端外层包一层自定义的 `CachedObjectStore`（实现 `ObjectStore` Trait），把 Parquet Footer 元数据和热点字节范围（Byte Range）透明缓存在本地 NVMe SSD 或内存 LRU（最近最少使用淘汰缓存，Least Recently Used）中。对于 DataFusion 上层而言完全零感知，却能把 S3 重复查询延迟从 300 ms 压到 10 ms 以内！

---

## 四、五大工业界标杆案例：他们如何组合 DataFusion 乐高？

| 标杆项目 | 产品定位 | 复用了 DataFusion 哪些层？ | 核心扩展机制与架构亮点 |
| :--- | :--- | :--- | :--- |
| **Apache DataFusion Comet** | Apache Spark 原生向量化加速器 | **仅物理执行层**（跳过 SQL 前端与逻辑优化） | 将 Spark 物理计划序列化传给 Rust，实现 Spark 兼容语义的 `ScalarUDF`/`AggregateUDF` 与专用 `MemoryPool`，通过 Arrow C Data Interface 零拷贝回传 JVM |
| **Auron（原 Blaze）** | Spark / Flink（分布式流批计算引擎）原生加速引擎 | **仅物理执行层** | 将 Spark Shuffle 读写封装为自定义 `ExecutionPlan`，直接复用 DataFusion 向量化算子与外排溢写 |
| **GreptimeDB** | 云原生分布式时序与分析数据库 | 全栈（逻辑 + 优化 + 物理执行） | 把 **PromQL** 也编译成 DataFusion `LogicalPlan`；通过自定义 `TableProvider`、`OptimizerRule` 和 `ExecutionPlan` 注入分布式 Region 路由与时序区间算子 |
| **OpenObserve** | 高性能日志/指标/链路可观测平台 | 全栈 | 在 `TableProvider::scan` 中截获下推谓词，先走自研全文倒排索引过滤 Parquet 文件与行，再用 DataFusion 跑复杂聚合与排序 |
| **Apache Iceberg (`iceberg-rust`)** | 开放湖仓表格式 | 全栈 | 实现 `CatalogProvider` + `TableProvider`，利用 Iceberg Manifest（数据文件清单元数据）做 Snapshot（表历史版本快照）与分区文件级裁剪，再交给 DataFusion 并行读取 Parquet |

看懂这五个案例，就彻底领悟了 DataFusion 的模块化威力：**Comet 可以不要前端只要执行层；GreptimeDB 可以换掉前端塞进 PromQL；OpenObserve 可以把倒排索引塞进存储下推层——各取所需，互不绑架。**

---

## 五、嵌入式架构落地的三大核心权衡

### 权衡 1：何时停留在单机嵌入？何时、以及如何走向分布式？

DataFusion 内核专注单机多核，面对数据规模增长，业界演化出清晰的**三级演进阶梯**：

```text
第 1 级：纯单机多核嵌入（裁剪后单次查询扫描 ≤ 数百 GB）
  ──► 零网络 Shuffle、低延迟、运维极简，满足大多数分析场景

第 2 级：轻量 Scatter-Gather 扇出（如 OpenObserve 等日志/指标平台）
  ──► Coordinator 按时间片/分片拆分查询，经 Arrow Flight (避免编解码)
      扇出给 N 个无状态 Worker 并行做 Partial 聚合，最后汇总 Final。
      适合日志、指标等“高过滤、少大表跨分片 Join”场景。

第 3 级：完整分布式 Shuffle 执行（百节点 PB 级大表 Join / ETL）
  ──► 需跨节点哈希 Shuffle、Stage 容错重试与集群调度：
      路线 A：Apache DataFusion Ballista（原生 Rust 分布式调度器）
      路线 B：Spark + Apache DataFusion Comet（Spark 管调度容错，
             DataFusion 管单机向量化；同路线还有 Apache Gluten+Velox）
```

**分布式落地的隐藏必修课：计划序列化**。只要跨机器分发子计划，就需要把 `LogicalPlan` 或 `ExecutionPlan` 序列化过网：DataFusion 官方提供 **`datafusion-proto`**（基于 Google 开源二进制序列化格式 Protobuf，支持通过 `LogicalExtensionCodec` / `PhysicalExtensionCodec` 序列化你的自定义算子和 UDF）以及跨引擎开放标准 **Substrait**。另外，若评估 Ballista，务必提前调研其社区活跃度与容错成熟度，结合团队运维能力做取舍。

### 权衡 2：应对高频版本演进——务必包一层薄适配层（Adapter）

Apache DataFusion 社区极其活跃，几乎每个月都有大版本发布（持续演进 `ExecutionPlan`、`ScalarUDFImpl` 或物理优化器签名）。工程实践上，**千万不要把 DataFusion 的内部 Trait 散落渗透到你业务代码的几百个文件里**：
- 在你的项目中设立一个独立的 `query-engine-adapter` crate，集中封装 `SessionContext` 初始化、`SessionConfig`、`TableProvider` 桥接和 UDF 注册；
- 这样既能持续白嫖社区每个月带来的性能提升（如 `Utf8View`、Dynamic Filter、Perfect Hash Join），又能把升级大版本的改动范围牢牢锁死在单一模块内。

### 权衡 3：多租户安全与资源隔离铁律

把 DataFusion 嵌进线上多租户服务进程时，必须从第一天就定好四条红线：
1. **全局有界 `FairSpillPool` + 租户/查询级隔离**：切勿使用默认的 `UnboundedMemoryPool`；注意 `FairSpillPool` 是按单个算子消费者公平、而非按查询/租户公平——如需限制单条查询或单个租户的内存上限，可为每条查询构造独立的 `RuntimeEnv` 或封装嵌套内存池，并配合 `TrackConsumersPool` 记录大内存消费者用于告警；
2. **计算与控制面双 Tokio Runtime 物理隔离**（第 03 章详解），同时结合准入控制（并发查询数上限）和流 Drop 超时取消；
3. **不可信 SQL 安全拦截**：对外部用户输入的 SQL，务必通过 `ctx.sql_with_options(sql, SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false))` 禁用 DDL、DML 和 `SET` 配置修改；
4. **进程内 UDF 信任边界**：Rust 自定义 UDF 直接运行在查询引擎进程内，没有沙箱隔离，严禁加载不受信任的第三方动态代码。

---

## 六、实战蓝图：把一个自定义时序/日志存储接入 DataFusion 的完整设计清单

为了把上面的 Trait 插槽落到实处，假设你正在为自家服务构建一个“按时间分片 + 倒排索引”的日志存储引擎，准备在两周内通过嵌入 DataFusion 获得完整 SQL 能力。一条最小可行且生产就绪的接入清单如下：

1. **目录与元数据接入（`CatalogProvider` + `SchemaProvider`）**：
   - 将你的租户（Tenant）映射为 `Catalog`，业务数据集映射为 `Schema`，每张日志表映射为一个实现了 `TableProvider` 的结构体；
   - 在 `SchemaProvider::table(name)` 中接入带 TTL（例如 30 秒）的本地 `moka`（Rust 高并发内存缓存库）/ LRU 元数据缓存，防止高并发查询反复请求远程元数据中心。
2. **`TableProvider::supports_filters_pushdown` 精准分级**：
   - 时间范围条件（如 `ts >= T1 AND ts < T2`）：返回 `Inexact`（用于按分片目录裁剪）或 `Exact`（如果底层分片内严格按时间过滤）；
   - 倒排索引命中条件（如 `service = 'payment'` 或全文词项检索）：返回 `Inexact`，在扫描阶段先通过倒排位图跳过 98% 无关文件与行块，再交由上层 `FilterExec` 做 100% 精确核验；
   - 复杂表达式（如 `json_extract(body, '$.code') = 500`）：返回 `Unsupported`，交由 DataFusion 向量化引擎处理。
3. **自定义 `ExecutionPlan` 声明真实物理属性**：
   - 在 `properties()` 中准确声明 `Partitioning::UnknownPartitioning(num_shards)`，使下游 `FilterExec`、`ProjectionExec` 和 `AggregateExec(Partial)` 自动按分片数并行拉取；
   - 如果每个时间分片内部天然按 `ts ASC` 排好序，务必在 `EquivalenceProperties` 中声明该排序属性——这样当用户查 `ORDER BY ts ASC LIMIT 100` 时，`EnsureRequirements` 会直接消除昂贵的全量 `SortExec`，仅剩极轻量的 `SortPreservingMergeExec(fetch=100)`！（若需 `ORDER BY ts DESC LIMIT 100`，则要求数据源支持逆序扫描或声明降序属性，否则仍会走 TopK 堆。）
   - 实现 `partition_statistics()` 返回分片估算行数与字节数，让 `JoinSelection` 正确识别小维表走 `CollectLeft`。
4. **领域 UDF 与 `ObjectStore` 加速**：
   - 用 `ScalarUDFImpl` 封装高频日志解析函数（正确标记 `Volatility::Immutable`、优先适配 `Utf8View`、对常量模式做一次编译复用）；
   - 在 `AmazonS3` 外层包裹 `CachedObjectStore`，把高频访问的 Parquet Footer 与倒排索引头部缓存到本地 NVMe SSD。

走完这四步，经验量级上往往只需要千行左右的干净 Rust 胶水代码，你的自研存储就能立刻拥有工业级 ANSI SQL（国际通用标准 SQL 规范）、窗口函数、CTE、多核并行与防 OOM 外部溢写能力（注：若自定义 `ExecutionPlan` 还希望接入动态过滤下推，需进一步实现相应的物理过滤下推接收接口）。

---

至此，我们已经完整覆盖了 Apache DataFusion 的原理、内核数据结构与扩展架构。最后一章 [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) 将完全聚焦**真实生产落地**：给出精确的容量与并行度算账公式、经过源码核验的核心参数调优矩阵、`EXPLAIN ANALYZE` 排障实战指南，以及 10 道面试与架构评审级深度 FAQ。


---

<a id="part-7"></a>

## 06 生产调优、排障实战与深度 FAQ：容量算账、EXPLAIN ANALYZE 与架构十问

把 DataFusion 跑通一个本地 Demo 只需十分钟，但要把它稳稳地嵌进每天处理百万次查询的线上多租户服务里，真正考验工程师功力的是三件事：**容量算账、参数调优与线上排障**。

这一章完全面向真实生产环境：先给出一套可直接套用的内存、并行度与溢写盘容量公式，再整理经过 DataFusion 57 源码逐项核验的核心配置调优矩阵，接着手把手教你读懂 `EXPLAIN ANALYZE` 揪出六大高频线上事故，最后用 10 道架构评审与面试级深度 FAQ 为全书收官。

---

## 一、生产容量与并行度算账公式

在容器化（Kubernetes，主流开源容器编排平台）多租户环境里，绝不能直接使用 DataFusion 的全部默认配置（默认 `UnboundedMemoryPool` + 按宿主机核数设 `target_partitions`），否则上线第一周大概率就会遭遇容器 OOM Kill 或 CPU 限流抖动。请按以下四条公式做精确容量规划：

### 1. 并行度公式：`target_partitions`

`execution.target_partitions` 默认调用 `std::thread::available_parallelism()`。在 Linux 容器上，当 Pod（Kubernetes 容器最小调度单元）显式设置了 `limits.cpu` 时，它会读取 cgroup CPU 配额（小数向下取整、最小为 1）；但很多生产 Pod 只配了 `requests.cpu` 没配 `limits.cpu`（或 cgroup 配额不可读），此时它会退化为读取**宿主机全部逻辑核数**（如 64 核）！如果一个实际只分到 4 核的 Pod 开了 64 个分区，不仅线程上下文切换严重，更致命的是会把 `FairSpillPool` 的内存切成 64 份碎渣，导致频繁溢写甚至直接报错。

推荐公式（设容器实际可用 CPU 核数为 `C_pod`，单节点典型并发重查询数为 `Q_conc`）：

```text
单查询独占分析节点（如批处理/专属查询引擎）：
  target_partitions = C_pod

多租户高并发交互服务（同时跑 Q_conc 条查询）：
  target_partitions = max(2, floor(C_pod ÷ min(Q_conc, 4)))
```

单 Pod 建议上限不超过 16–32（除非单表扫描极其庞大且内存充裕）。**举例**：一台 8 核、32 GiB 的在线查询 Pod，通常并发跑 2–4 条查询，按公式将 `target_partitions` 设为 **2 或 4**，并把计算专用 Tokio Runtime 线程数固定为 **8**，就能在延迟、吞吐和内存切分粒度之间达到最佳平衡。

### 2. 批大小公式：`batch_size`

`execution.batch_size` 默认值为 **8192 行**。单批次在内存中的估算体积为：

```text
单批次内存 ≈ batch_size × 查询投影后的平均行宽（字节）
```

- **常规窄表/数值表（平均行宽 32–128 B）**：保持默认 **8192**（单批 256 KiB–1 MiB，完美贴合 L2 缓存）。
- **超宽表或含大文本/JSON 字段（如日志正文平均 4 KiB/行）**：8192 行单批高达 **32 MiB**！在 16 分区并行流水线里，扫描、Parquet 解码、过滤与投影等在途（in-flight）未记账批次瞬间就会吃掉数 GB 内存。此时应果断调小为 **1024–2048**！

### 3. 内存池容量公式：`FairSpillPool` 预算与防 OOM 红线

记住第 04 章的核心事实：`MemoryPool` 是**协作式记账**，只统计有状态重型算子（Sort、Aggregate、HashJoin、Repartition 缓冲等）的大块状态内存；进程本身还有操作系统页缓存、Rust 代码栈、Arrow/Parquet 解码在途批次缓冲区、网络收发缓冲以及分配器内存碎片（约占总内存的 **25%–35%**）。

因此，生产环境必须按如下公式设置全局共享的 **`FairSpillPool`**（切忌直接把 100% 容器内存全给 `MemoryPool`，并建议外包一层 `TrackConsumersPool` 用于打印 Top 内存消费者）：

```text
MemoryPool 上限 = 容器内存限制 (RAM_pod) × 0.65（保守 0.60，宽裕 0.70）

单可溢写算子保底配额检验（预留 30% 给不可溢写算子）：
  (MemoryPool 上限 × 0.7) ÷ 活跃可溢写消费者总数 ≥ 32 MiB
```

注意分母是**活跃可溢写消费者总数**（而不仅仅是 `target_partitions × 并发查询数`——如果一条查询同时包含 `SortExec` 和 `FinalHashAggregate`，每个分区就会注册多个可溢写消费者）。**举例**：32 GiB 内存的 Pod：
- 给 `FairSpillPool` 分配 **20 GiB**（预留 12 GiB 给 Parquet 解码、网络缓冲、OS 与碎片）；
- 扣除 30% 给不可溢写算子后，可溢写盘子约 **14 GiB**；若 `target_partitions = 8`，单查询单排序算子每个分区可稳稳分得 `14 GiB ÷ 8 = 1.75 GiB`（远超 `10 MiB` 安全垫）；即使 4 条大查询并发，每个分区仍有 **~448 MiB**，运行稳健。

### 4. 溢写磁盘（Spill Disk）IOPS（每秒磁盘读写次数）与容量规划

- **避开 `/tmp` 容量与内存盘陷阱**：在 Kubernetes 中，默认的 `/tmp` 往往落在容器的 overlay 文件系统（`overlayfs`，容器联合分层文件系统）上，大量溢写极易触发节点 `ephemeral-storage`（容器临时存储配额）驱逐；若误挂载了 `emptyDir.medium: Memory`（即 `tmpfs` 内存盘），更是等于“从内存溢写回内存”，瞬间触发 OOM Kill！务必通过 `DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![...])).with_max_temp_directory_size(...)`（或 `RuntimeEnvBuilder::with_temp_file_path`）将临时目录指向独立的**本地 NVMe/SSD 卷**（注：`DiskManager` 默认已有 100 GB 的临时目录上限，超限会直接报错终止查询）。
- **容量公式**：本地溢写盘可用空间 ≥ **最大单次外排/聚合数据体积 × 2.5**（预留多级归并期间新旧临时文件短暂共存的空间）。
- **压缩选择（`execution.spill_compression`）**：
  - 高速本地 NVMe SSD（带宽 ≥ 2 GB/s）：保持默认 **`uncompressed`**，把 CPU 全部留给计算；
  - 通用云盘（如 AWS gp3 / GCP pd-ssd，带宽 250–500 MB/s）：设为 **`lz4_frame`**，用极低 CPU 代价换取 2×–3× 磁盘吞吐提升与空间缩减；
  - 磁盘空间极度紧张时：设为 **`zstd`**。

---

## 二、核心配置参数调优矩阵（基于 DataFusion 57 源码核验）

下表汇总了生产调优最关键的 15 个配置项（均可通过 `SET datafusion.<key> = <value>` 或 `SessionConfig` 动态设置）：

| 配置路径（`datafusion.` 前缀） | 默认值 | 核心作用与调优建议 |
| :--- | :--- | :--- |
| `execution.target_partitions` | CPU 核数 | 并行分区数；容器环境务必按 Pod CPU Limit 与并发度显式设定 |
| `execution.batch_size` | `8192` | 向量批行数；含大字符串/JSON 宽表调降至 `1024–2048` 防内存尖刺 |
| `execution.coalesce_batches` | `true` | 自动合并过滤后的碎片小批；生产保持 `true` |
| `execution.spill_compression` | `uncompressed` | 溢写临时文件压缩；云盘建议改为 `lz4_frame`，本地 NVMe 保持默认 |
| `execution.sort_spill_reservation_bytes` | `10 MiB` | 外排预留归并工作区安全垫；大内存机器可适当调至 `32–64 MiB` 提速归并 |
| `execution.max_spill_file_size_bytes` | `128 MiB` | 单个溢写文件软上限；超大数据集可适当调大减少文件句柄数 |
| `execution.meta_fetch_concurrency` | `32` | 并发拉取对象存储 Parquet Footer 的并发度；文件极多且 S3 带宽足可调至 `64` |
| `execution.parquet.pruning` | `true` | Row Group Min/Max 统计裁剪；务必保持 `true` |
| `execution.parquet.enable_page_index` | `true` | Data Page 页级裁剪；务必保持 `true` |
| `execution.parquet.bloom_filter_on_read` | `true` | 读取时使用布隆过滤器裁剪；高基数等值查询救星，保持 `true` |
| `execution.parquet.metadata_size_hint` | `512 KiB` | 单次读取 Parquet Footer 的预取字节数；超宽表（数百列）Footer 常超过 512 KiB，可调至 `1–4 MiB` 把 2 次 S3 RTT（网络往返时延）压成 1 次 |
| `execution.parquet.pushdown_filters` | **`false`** | **行级延迟物化过滤**；宽表 + 高选择性过滤（命中率 < 10%）时开启 `true` 可提速数倍；低选择性查询开启反慢 |
| `execution.parquet.reorder_filters` | **`false`** | 仅在 `pushdown_filters=true` 时生效；基于静态启发式（所需列体积、是否可用 Page Index 等）重排多个过滤条件，开启行级过滤时建议同步设 `true` |
| `optimizer.hash_join_single_partition_threshold` | `4 MiB`（及 `131,072` 行） | `CollectLeft` 广播建表阈值；内存充裕且希望减少大表 Shuffle 时可适度调大至 `16–64 MiB` |
| `optimizer.enable_dynamic_filter_pushdown` | `true` | 运行时把 HashJoin Build 端边界与 TopK 阈值下推给扫描器；务必保持 `true` |

---

## 三、可观测性与线上排障实战指南

### 1. 读懂 `EXPLAIN ANALYZE`：30 秒精准定位瓶颈

DataFusion 排障的第一利器不是猜，而是直接运行 **`EXPLAIN ANALYZE <SQL>`**。它会真正执行查询，并把每个物理算子的核心运行指标逐层打印出来。下面是一段真实风格的注解示例：

```text
SortPreservingMergeExec: [net_revenue DESC], fetch=10,
  metrics=[output_rows=10, elapsed_compute=185µs]
  SortExec: TopK(fetch=10), expr=[net_revenue DESC],
    metrics=[output_rows=160, elapsed_compute=4.2ms]
    AggregateExec: mode=FinalPartitioned, gby=[region],
      metrics=[output_rows=180, elapsed_compute=21.5ms, spill_count=0]
      RepartitionExec: partitioning=Hash([region], 16),
        metrics=[fetch_time=1.8s, repartition_time=12.4ms]
        AggregateExec: mode=Partial, gby=[region],
          metrics=[output_rows=2880, elapsed_compute=45ms]
          HashJoinExec: mode=CollectLeft, on=[(id, user_id)],
            metrics=[output_rows=1420000, build_input_rows=20000,
                     build_mem_used=1.4MB, build_time=18ms]
            CoalescePartitionsExec (users)...
            DataSourceExec: file_groups={16 groups: 64 files},
              projection=[order_id, user_id, amount, discount, status],
              predicate=order_date >= '2026-01-01' AND DynamicFilter,
              metrics=[output_rows=18500000, elapsed_compute=1.2s,
                       bytes_scanned=412MB,
                       row_groups_pruned_statistics=480/620,
                       page_index_rows_pruned=125M/143.5M]
```

读这份报告必须盯紧五个黄金指标（注：默认汇总所有分区指标，排查单分区数据倾斜需运行 **`EXPLAIN ANALYZE VERBOSE`** 或配置 `datafusion.explain.analyze_level`；线上服务不可对每条查询跑 `EXPLAIN`，应通过 `ExecutionPlan::metrics()` 与 `DisplayableExecutionPlan::with_metrics` 编程式上报到 Prometheus/OpenTelemetry 等监控可观测系统）：

1. **`elapsed_compute` 是所有分区累计 CPU 时间，不是挂钟耗时（Wall Clock）！**
   上面 `DataSourceExec` 的 `elapsed_compute=1.2s` 跑在 16 个核上，实际挂钟时间可能只有 `~85 ms`！如果某个算子的 `elapsed_compute` 很大但挂钟时间也很长，通过 `EXPLAIN ANALYZE VERBOSE` 检查各分区方差就能揪出**数据倾斜**。
2. **`output_rows` 逐层漏斗核对**：如果 `DataSourceExec` 吐了 5 亿行而上方 `FilterExec` 砍到了 1 万行，先确认数据是否未按过滤列聚类（在默认 `pushdown_filters = false` 下这属于正常现象），再检查 `row_groups_pruned_statistics` 是否为 0，以及 SQL 是否对普通列套了函数破坏统计剪枝。
3. **`row_groups_pruned_statistics` & `page_index_rows_pruned`**：直接验证 Parquet 五级裁剪到底省掉了多少数据；如果 `pruned = 0`，检查 Parquet 文件写入时是否开启了 `statistics_enabled = Page` 以及数据是否按过滤列有一定局部有序性。
4. **`spill_count` & `spilled_bytes`**：只要大于 0，说明该算子触发了磁盘溢写——如果只溢写了几十 MB 且耗时骤增，适当调大 `MemoryPool` 或降低 `target_partitions` 往往立竿见影。
5. **`build_mem_used` & `build_input_rows`**：验证 `HashJoinExec` 左端（Build 端）是否真的是小表！如果发现 `build_input_rows` 比右表大 100 倍，说明统计信息缺失导致 `JoinSelection` 选反了 Build 端！

### 2. 六大高频线上故障与根治方案

#### 故障 1：`Resources exhausted: Failed to allocate additional ...`
- **常见根因**：
  1. 用了 `GreedyMemoryPool`，某个先跑起来的排序分区把内存吃干，饿死兄弟分区；
  2. 用了 `FairSpillPool`，但 `target_partitions` 设得太大（如 64），导致单个可溢写分区拿到的配额连 `10 MiB` 的 `sort_spill_reservation_bytes` 或单批聚合哈希表都装不下；
  3. 触发了**不可溢写算子**的内存爆炸——务必牢记哪些算子支持溢写（`SortExec`、分组 `AggregateExec`、`SortMergeJoinExec`），哪些**不可溢写**（**`HashJoinExec` Build 端**、`NestedLoopJoinExec`、多数窗口函数状态）。一旦 `HashJoinExec` Build 端超过可用内存，无法落盘，只能直接返回 `Resources exhausted`。
- **根治方案**：生产统一使用 `FairSpillPool` + `TrackConsumersPool`；严格按 Pod 核数压低 `target_partitions`；确认 `HashJoin` 左表不是大表，双大表超内存连接时切换 `SortMergeJoinExec`。

#### 故障 2：`HashJoinExec` Build 端选反导致内存飙升
- **常见根因**：自定义 `TableProvider`（或 CSV 文件）未在 `ExecutionPlan::partition_statistics()` 中返回有效统计信息（返回 `Precision::Absent`，或 `datafusion.execution.collect_statistics` 被关闭），导致 `JoinSelection` 拿不到表体积估算，只能按 SQL 书写顺序把大表留在了左端建表！
- **根治方案**：在自定义数据源中尽量提供 `Precision::Exact` 或 `Precision::Inexact` 的行数与字节数估算；或在写 SQL 时养成“过滤后小表放前面”的习惯。

#### 故障 3：双大表连接——什么时候该用 `SortMergeJoin` 替代 `HashJoin`？
- **场景特征**：因为 **`HashJoinExec` Build 端不可溢写**，当两张十亿行大表做等值连接、即使按 16 分区 `Partitioned` 切分每个分区的 Build 端哈希表依然超内存时，Hash Join 会直接报错失败；或者两张表的底层 Parquet 文件原本就已经按连接键排好序。
- **根治方案**：设置 `optimizer.prefer_hash_join = false`（或在表元数据中正确声明 `file_sort_order`），引导物理规划选用 `SortMergeJoinExec`，利用 `ExternalSorter` 的稳定外排能力在极低内存下稳稳跑完连接。

#### 故障 4：S3 上万个小 Parquet 文件导致规划期与元数据延迟爆炸
- **症状**：真正扫描数据只花了 100 ms，但 `ListingTable` 遍历目录 + 并发拉取 10,000 个 Parquet Footer 花了 15 秒！
- **根治方案**：
  1. 定期做表文件合并（Compaction），把单文件控制在 **64 MB–512 MB** 甜点区间；
  2. 在 `ObjectStore` 外层包裹本地缓存装饰器，或利用 DataFusion 内置的 **`CacheManager`**（支持 `file_metadata_cache`、`list_files_cache`、`file_statistics_cache` 及其容量上限与 TTL 配置）复用元数据；
  3. 针对超宽表调大 `execution.parquet.metadata_size_hint`（如 `2 MiB`），避免每个文件触发两次 S3 Range GET；
  4. 生产湖仓优先采用 **Apache Iceberg / Delta Lake** Manifest 元数据表格式替代全目录 `LIST` 扫描。

#### 故障 5：嵌入式服务里 HTTP/gRPC 心跳超时、健康检查失败
- **根因**：把 CPU 密集型的 DataFusion 查询直接丢进了处理业务网络请求的同一个 Tokio Runtime（详见第 03 章）。
- **根治方案**：彻底隔离双 Tokio Runtime——业务 I/O 与对象存储网络请求走 I/O Runtime，DataFusion 算子执行流通过 `tokio::runtime::Handle::spawn` 固定派发到独立的计算线程池 Runtime。

#### 故障 6：高基数 `GROUP BY` 吞吐异常偏低
- **排查要点**：检查是否使用了只实现 `Accumulator` 而未实现 **`GroupsAccumulator`** 的自定义 UDAF（用户自定义聚合函数，User-Defined Aggregate Function）；其次确认查询中所有累加器是否支持 `convert_to_state`（这是 `SkipAggregationProbe` 生效的前提），并在需要时调整 `datafusion.execution.skip_partial_aggregation_probe_ratio_threshold`（默认 `0.8`）与 `datafusion.execution.skip_partial_aggregation_probe_rows_threshold`（默认 `100_000`）。

### 3. 生产上线前检查清单（Production Readiness Checklist）

在把嵌入 DataFusion 的服务推向生产流量前，建议逐项核对以下 8 条硬红线：

| 核对维度 | 生产推荐标准 | 未达标时的典型后果 |
| :--- | :--- | :--- |
| 内存治理 | 配置全局 `FairSpillPool`（容器内存的 60%–70%）+ `TrackConsumersPool` | 单条重查询触发 Linux OOM Killer，拖垮同进程全部租户 |
| 临时溢写盘 | `DiskManagerBuilder` 指向独立本地 NVMe/SSD 卷，设置目录容量上限 | 写满容器 overlayfs 触发驱逐，或误写 `tmpfs` 触发 OOM |
| 并行度对齐 | `target_partitions` 按 Pod CPU 限额与并发度显式设定 | 未设 `limits.cpu` 时读到宿主机核数，切碎 `FairSpillPool` |
| 线程隔离 | 控制面/对象存储 I/O 与 DataFusion CPU 计算拆分双 Tokio Runtime | 重查询 CPU 计算饿死 HTTP 心跳探针，引发 Pod 反复重启 |
| 文件粒度 | 对象存储 Parquet 单文件控制在 64–512 MB，开启 Page 级统计信息 | 上万小文件导致规划期元数据拉取耗时飙升至数十秒 |
| 元数据缓存 | 外部 Catalog 与 `CacheManager` / `ObjectStore` Footer 均加缓存 | 重复查询反复发远程 RPC 与 S3 Range GET，尾延迟抖动 |
| 宽表批大小 | 含大 JSON/日志正文的表调低 `batch_size` 至 1024–2048 | 扫描/解码在途未记账批次瞬时攒出数 GB 内存尖刺 |
| 版本隔离 | 用独立 Adapter crate 封装 `SessionConfig` / `TableProvider` / UDF | 上游版本升级时改动面扩散到业务仓库几十个模块 |

---

## 四、Top 10 架构评审与面试级深度 FAQ

### Q1：DataFusion、DuckDB、Velox 和 Polars 到底怎么选？一句话定夺。
- **做数据库/湖仓/可观测性产品的 Rust 内核底座**，需要完整 SQL + 优化器 + 任意替换算子/存储 → 选 **Apache DataFusion**；
- **单机开箱即用分析工具**（本地文件、笔记本、BI 嵌入、不需要深度拆改优化器）→ 选 **DuckDB**；
- **已有 C++ 分布式前端（Prestissimo / Apache Gluten），只需要纯 C++ 向量化执行层** → 选 **Meta Velox**；
- **Python/Rust 数据科学交互式 DataFrame 流水线** → 选 **Polars**。

### Q2：为什么 DataFusion 坚持不内置分布式调度器？线上需要分布式怎么办？
因为不同领域的分布式形态完全不同：日志/时序系统需要无状态毫秒级 **Scatter-Gather 扇出**（配合 Arrow Flight 即可用几百行代码实现，零重型调度开销）；而离线数仓 ETL 需要百节点容错 **Shuffle 集群**。内核不绑死某一种分布式协议，才能保持极致轻量与嵌入式友好。需要全功能分布式 Shuffle 时，直接采用 **Apache DataFusion Ballista**，或在既有 Spark 集群上挂载 **Apache DataFusion Comet**（Spark 管调度容错 + DataFusion 管单机向量化计算）。

### Q3：DataFusion 不做 LLVM JIT Codegen，凭什么依然跑得那么快？
一方面，向量化执行每次处理 8192 行连续 Arrow 列数组，把传统 Volcano 的虚函数开销摊薄了 8192 倍，且单列 64 KiB 可舒适驻留 L2 缓存；另一方面，底层 `arrow-rs` 内核经过 Rust 泛型单态化和 SIMD 指令深度优化，绝大部分热点算子（过滤、哈希、聚合累加、排序）已经跑在内存带宽上限附近。省去 JIT 换来了毫秒级冷启动、极低的维护复杂度与出色的可调试性。

### Q4：实现 `TableProvider` 时，如何安全地做过滤下推和 Limit 下推而不算错？
严格遵守三态协议：只有数据源 100% 保证吐出的每行都精确满足条件，才返回 `Exact`（删除上层逻辑 `Filter`）；只要是布隆过滤器、Min/Max 块过滤或索引粗筛，必须返回 `Inexact`（保留上层 `Filter` 精确兜底，此时 `PushDownLimit` 不会越过 `Filter`，`scan()` 收到 `limit = None`）。核心契约是：**`limit` 永远表示传入 `scan()` 的过滤条件全部生效之后的行数上限**——切忌在应用过滤前就提前按 `limit` 截断，也切忌把粗筛条件误标为 `Exact`。

### Q5：写自定义 `ScalarUDF` 和 `AggregateUDF` 最容易踩哪三个坑？
1. **写错 `Volatility`**：把带随机性或外部状态的函数标成 `Immutable`，导致优化器在编译期错误常量折叠；
2. **在 `ScalarUDF` 里盲目把 `ColumnarValue::Scalar` 展开成 8192 行数组**：比如正则匹配模式本是常量，展开后每行重复编译正则，性能直接掉两个数量级；
3. **在 `AggregateUDF` 里漏实现 `GroupsAccumulator`**：只实现逐组 `Accumulator` 会导致高基数 `GROUP BY` 产生百万级堆对象，慢 5×–10×。

### Q6：Dynamic Filter Pushdown（动态过滤下推）在运行时究竟怎么协作？
在物理优化阶段，优化器提前创建一个通过 `Arc` 共享、内部带锁与版本号（generation）的 **`DynamicFilterPhysicalExpr`**（初始等价于 `true`），同时把它的引用塞进 `HashJoinExec`（或 `SortExec` 的 TopK 算子）和底层大表的 `ParquetSource`。执行期，当 `HashJoinExec` 建完左表哈希表（或 TopK 堆更新第 K 名阈值）的瞬间，立刻计算出左表连接键的 Min/Max 边界（及基数 ≤ 150、体积 ≤ 128 KiB 时的精确 `IN (...)` 列表）并原地更新这个共享表达式。右表 `ParquetSource` 在打开每个 Parquet 文件时拉取最新的过滤快照，结合 `PruningPredicate` 完成文件、Row Group 与 Page 级元数据裁剪（注：已打开的文件不会逐页重复裁剪；若需行级过滤需额外开启 `pushdown_filters = true`）。

### Q7：为什么用 `FairSpillPool` 时，总内存明明还剩一半，却突然触发 Spill 或报错？
回顾公式：`单个可溢写消费者上限 = (pool_size - unspillable_used) ÷ num_spill_consumers`。`FairSpillPool` 为了防止先到者饿死后到者，是按**当前注册的可溢写消费者总人数**硬均分的！哪怕此时其他 15 个分区还没开始读数据（实际用了 0 字节），已经满载的第 0 号分区最多也只能用 `1/16` 的总盘子，超过立刻 Spill。因此，在配置 `FairSpillPool` 时，**千万不要盲目把 `target_partitions` 开得过大**。

### Q8：为什么 `parquet.pushdown_filters` 默认是 `false`？什么时候应该打开？
Parquet 默认开启的是**元数据级裁剪**（Row Group 统计 + Bloom Filter + Page Index），代价极低、几乎稳赚不赔。而 `pushdown_filters = true` 开启的是**行级延迟物化（RowFilter）**：先只解码过滤列算出布尔掩码，再按掩码跳读其他投影列。如果查询命中率很高（比如 80% 的行都留下），过滤列重复解码与碎片化 `RowSelection` 的额外开销反而比直接顺序解码全部列更慢！只有在 **宽表（投影列多）+ 命中率低/过滤性强（仅命中 < 10% 行）** 时，同时开启 `pushdown_filters = true` 与 `reorder_filters = true` 才会收获巨大加速。

### Q9：`EXPLAIN ANALYZE` 里的 `elapsed_compute` 为什么常常比实际查询耗时大十倍？
因为 `elapsed_compute` 统计的是该算子在**全部并行分区上的纯 CPU 耗时总和**（例如 16 个核每个核干了 500 ms，汇总显示就是 `8.0s`，而用户感受到的挂钟时间可能只有 `~550 ms`），且不含等待上游网络 I/O（`Poll::Pending`）的时间。分析瓶颈时要把它除以分区数，并结合总挂钟时间和 `RepartitionExec` 的 `fetch_time` 综合判断。

### Q10：为什么 DataFusion 57 要把 `EnforceDistribution` 和 `EnforceSorting` 合并为 `EnsureRequirements`？
因为“分区分布”和“有序性”在物理计划里存在深度耦合。旧版分成两条独立规则串行执行时，后跑的 `EnforceSorting` 在尝试把 `SortExec` 往下推优化时，可能会意外破坏前面 `EnforceDistribution` 刚刚建立好的哈希分区不变量，导致规则**非幂等**甚至生成次优或有隐患的计划。合并为四阶段幂等的 **`EnsureRequirements`** 后，物理优化器可以通盘统筹 Join Key 重排、分布对齐、排序消除、多核并行排序（`parallelize_sorts`）和前缀部分排序（`PartialSortExec`），一次到位、数学严密。

---

至此，你已经走完了 Apache DataFusion 从底层硬件直觉、SQL 编译、RBO 优化、异步向量化流、重型算子与内存溢写、Trait 扩展架构到生产容量调优与排障的完整旅程。阅读过程中若需速查任意核心术语与中英文对照，请随时翻阅全书配套的 [glossary.md](glossary.md)。


---

<a id="part-8"></a>

## 术语表：查询引擎、优化器、向量化执行与 DataFusion 核心术语速查

本术语表按架构分层归类，为全书出现的高频查询引擎、编译器、向量化执行、内存治理及 Rust 异步并发术语提供**中英文对照、大白话释义、具体数值/SQL 示例**以及**对应精讲章节**，方便随时翻阅查证。

---

## 一、基础架构与内存格式术语

### OLAP（Online Analytical Processing，联机分析处理）
- **大白话释义**：面向海量历史数据的复杂扫描、连接、分组聚合与排序查询负载（区别于高并发单行读写的 OLTP 事务库）。
- **具体例子**：扫描 500 GB 订单表按大区统计季度净营收。
- **对应章节**：第 00 章

### Apache Arrow 与 `RecordBatch`（列式内存批）
- **大白话释义**：跨语言的统一列式内存标准。`RecordBatch` 是一批共享相同 `Schema` 的等长列数组（默认 8192 行），同一列的值连续对齐存放，对 CPU 缓存行（64 B）、硬件预取与 SIMD 指令极度友好，并支持 Rust/Python/C++/Java 间的零拷贝内存共享。
- **具体例子**：8192 行的 `Int64` 列占 64 KiB，可舒适驻留 L2 缓存。
- **对应章节**：第 00 章、第 03 章

### `Utf8View` / `StringView`（字符串视图）
- **大白话释义**：现代 Arrow 变长字符串列布局。每行固定占 16 字节定长槽位：长度 ≤ 12 字节的短字符串直接内联存入槽位（零指针跳转）；长字符串存储长度（4 B）、前 4 字节前缀、缓冲区索引（`buf_idx`，4 B）与偏移（`offset`，4 B），比较和排序时绝大多数情况看一眼 4 字节前缀即可分出胜负。DataFusion 57 默认启用（`map_string_types_to_utf8view = true`）。
- **具体例子**：国家码 `'US'`、订单状态 `'PAID'` 直接内联，切片与过滤无需拷贝底层字节。
- **对应章节**：第 00 章、第 01 章、第 05 章

### SIMD（Single Instruction Multiple Data，单指令多数据）
- **大白话释义**：现代 CPU 的向量化指令集（如 x86 AVX2 256 位、AVX-512 512 位、ARM NEON），允许一条 CPU 指令同时对 4、8 或 16 个连续排列的数字执行比较或加法运算。
- **具体例子**：在连续的 `Int32` 列上用一条 AVX2 指令同时判断 8 行是否满足 `region_id = 7`。
- **对应章节**：第 00 章、第 03 章

---

## 二、SQL 前端与逻辑编译术语

### AST（Abstract Syntax Tree，抽象语法树）
- **大白话释义**：SQL 纯文本经词法切分和语法解析（DataFusion 复用 `sqlparser-rs`）后生成的树状语法结构。它只关心句子合不合法，不管表存不存在或列类型对不对。
- **具体例子**：`SELECT age + 'abc' FROM ghost_table` 只要语法没错就能顺利生成 AST。
- **对应章节**：第 01 章

### `LogicalPlan`（逻辑计划）与关系代数（Relational Algebra）
- **大白话释义**：表达查询“要算什么（What）”的编译中间表示（IR），由 `TableScan`、`Filter`、`Projection`、`Join`、`Aggregate`、`Sort`、`Limit` 等关系代数算子组成。在 DataFusion 中设计为封闭 Rust `enum`，并保留 `Extension` 变体作为第三方扩展逃生舱。
- **具体例子**：无论上游是 SQL、DataFrame API、PromQL 还是 Substrait，最终都统一汇聚到 `LogicalPlan`。
- **对应章节**：第 01 章、第 02 章

### `Expr`（表达式树）与 `OuterReferenceColumn`（外层列引用）
- **大白话释义**：挂在 `LogicalPlan` 节点内部表示列级/行级计算公式的树结构（如 `amount * (1.0 - discount) > 50`）。其中 `OuterReferenceColumn` 专门标记相关子查询里引用外层表的列，供后续去相关规则识别。
- **具体例子**：`WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)` 中的 `u.id` 会被标为 `OuterReferenceColumn`。
- **对应章节**：第 01 章、第 02 章

### `DFSchema`（DataFusion 逻辑 Schema）
- **大白话释义**：DataFusion 在 Arrow `Schema` 之上封装的逻辑表结构元数据，额外保存每个字段的表限定名（`TableReference`）、可空性以及函数依赖（`FunctionalDependencies`），用于解决多表 Join 同名列消歧。
- **具体例子**：`SELECT o.id, u.id FROM orders o JOIN users u` 中区分 `o.id` 与 `u.id`。
- **对应章节**：第 01 章

### `SqlToRel` 与 `ContextProvider`
- **大白话释义**：`SqlToRel`（SQL to Relational Algebra）负责把 SQL AST 翻译为初始 `LogicalPlan`；它仅通过只读接口 `ContextProvider` 查询表结构、UDF 和配置，从而让 `datafusion-sql` crate 彻底解耦于执行引擎。
- **具体例子**：外部静态 SQL 检查工具只需引入 `datafusion-sql` + `datafusion-expr` 即可独立完成翻译。
- **对应章节**：第 01 章

### `Analyzer` 与 `TypeCoercion`（语义分析与隐式类型转换）
- **大白话释义**：位于 `SqlToRel` 之后、`Optimizer` 之前的独立正确性检查阶段，内置 `ResolveGroupingFunction` 与 `TypeCoercion` 规则及计划合法性巡检，负责分组校验、子查询校验与混合类型自动 `Cast` 对齐（注：通配符 `*` 展开在更早的 `SqlToRel` / `LogicalPlanBuilder` 完成）。所有入口（SQL / DataFrame）统一经过 `Analyzer`。
- **具体例子**：将 `Int64` 列 `o.amount` 与 `Float64` 表达式 `(1.0 - o.discount)` 自动对齐为 `CAST(o.amount AS Float64) * ...`。
- **对应章节**：第 01 章

### `SessionContext`、`SessionState` 与 `DataFrame`
- **大白话释义**：`SessionContext` 是用户持有的可变会话句柄；`SessionState` 是某次查询拍下的不可变配置与目录快照；`DataFrame` 是懒求值（Lazy）查询包装器，直到调用 `.collect()` 或 `.execute_stream()` 才真正触发优化与执行。
- **具体例子**：对 `SELECT` 查询而言，`ctx.sql("SELECT ...").await?` 仅构建初始 `LogicalPlan`，尚未读取数据文件（DDL 语句则会立即执行）。
- **对应章节**：第 01 章

---

## 三、查询优化器与数据裁剪术语

### RBO（Rule-Based Optimizer）与不动点迭代（Fixed-Point Iteration）
- **大白话释义**：基于一组永远成立的数学等价规则（谓词下推、列裁剪、常量折叠等）反复改写逻辑计划树，直到整轮迭代没有任何节点变化（到达不动点）或触及 `max_passes`（默认 3）上限的优化器架构。
- **具体例子**：常量折叠把 `WHERE 1 = 2` 变成 `false` 后，下一条规则立刻把整棵 `Inner Join` 子树剪成空表。
- **对应章节**：第 02 章

### `TreeNode` 与 `Transformed<T>`
- **大白话释义**：DataFusion 统一的树遍历与重写 Trait，同时被 `LogicalPlan`、`Expr`、`ExecutionPlan` 和 `PhysicalExpr` 实现。借助 Rust 所有权和 `Transformed { data, transformed, tnr }`，未发生改写的子树原样归还，实现零冗余拷贝；并配备 `recursive_protection` 防深层嵌套爆栈。
- **具体例子**：改写 100 节点计划树中仅 1 个 `Filter` 节点时，其余 99 个节点零深拷贝。
- **对应章节**：第 02 章

### 谓词下推（Predicate Pushdown / `PushDownFilter`）
- **大白话释义**：将 `WHERE` / `HAVING` 过滤条件拆成独立 `AND` 子句，尽可能推向计划树底部的 `TableScan`，甚至推进 Parquet 读取器，在进入昂贵的 Join 和聚合前把无关行扼杀在摇篮里。
- **具体例子**：将 `o.order_date >= '2026-01-01'` 穿过 `Join` 推入 `orders` 表扫描，跳过 2 年历史分区。
- **对应章节**：第 02 章

### 投影下推 / 列裁剪（Projection Pushdown / `OptimizeProjections`）
- **大白话释义**：自顶向下追踪查询真正需要的列索引集合，传递给底层列式文件扫描器，彻底跳过不相关列的磁盘读取与解压。
- **具体例子**：50 列 500 GB 的 Parquet 宽表只查 4 列，物理读取量瞬间缩减 10× 以上。
- **对应章节**：第 02 章

### 公共子表达式消除（CSE，Common Subexpression Elimination）
- **大白话释义**：识别同一算子中重复出现的确定性（非 `Volatile`）子表达式，在下层提前算一次并起别名供上层复用。
- **具体例子**：`SELECT sin(x) + 1, sin(x) + 2` 改写为只算一次 `sin(x)`；但绝不会合并 `random()`。
- **对应章节**：第 02 章

### 子查询去相关（Subquery Decorrelation）
- **大白话释义**：将引用外层列的相关子查询改写为向量化集合连接（`EXISTS`/`IN` → `LeftSemi Join`、`NOT EXISTS` → `LeftAnti Join`、`NOT IN` → 配合 null-aware 三值空值语义的 `LeftAnti Join`、标量子查询 → `Left Join`），将复杂度从 O(M × N) 降为 O(M + N)。
- **具体例子**：`WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)` 转为 `LeftSemi HashJoin`。
- **对应章节**：第 02 章

### `PruningPredicate`（裁剪谓词）与 Parquet 五级裁剪
- **大白话释义**：将任意布尔过滤表达式自动改写为关于列统计信息 `[min, max, null_count]` 的区间判定公式，并以 Arrow 向量化方式一次性筛选全部 Row Group 和 Data Page。配合分区目录裁剪、Bloom Filter、Page Index 和延迟物化构成五级裁剪漏斗。
- **具体例子**：`amount > 50` 自动改写为 `amount_max > 50`；若某行组 `amount_max = 42`，微秒级直接跳过整块。
- **对应章节**：第 02 章、第 06 章

---

## 四、物理执行、分区与异步流术语

### Volcano 模型与 Pull-based 向量化异步流
- **大白话释义**：经典 Volcano 是自顶向下逐行拉取（`next()`）；DataFusion 升级为**按批拉取异步流**——每次 `poll_next()` 拉取一整批 8192 行 Arrow `RecordBatch`，虚函数调度缩小 8192×，且天然支持背压与 `LIMIT` 提前取消。
- **具体例子**：执行 `SELECT ... LIMIT 10` 时，下游拉满 10 行直接丢弃流，上游正在排队的 S3 读取立刻取消。
- **对应章节**：第 03 章

### `ExecutionPlan` 与 `PlanProperties`
- **大白话释义**：`ExecutionPlan` 是线程安全（`Send + Sync`）、不可变的物理算子静态蓝图，构造时缓存 `PlanProperties`（输出 Schema、分区方式、等价属性、有界性）；真正有状态的执行在调用 `execute(partition, ctx)` 返回的 `SendableRecordBatchStream` 中进行。
- **具体例子**：16 核并行执行同一棵物理树时，对 `partition = 0..16` 并发调用 `execute`，各得独立流状态机。
- **对应章节**：第 03 章

### `EquivalenceProperties`（等价属性系统）
- **大白话释义**：追踪算子输出中数学必然成立的列等价类（如 `INNER JOIN ON a.id = b.id` 产生的 `{a.id, b.id}`）、常量列（如 `WHERE region = 'APAC'`）及多组等价排序顺序，帮助物理优化器消除大量冗余排序与重分区。
- **具体例子**：输入已按 `o.user_id` 排序时，下游要求按 `u.id` 排序可直接免费复用，零排序开销。
- **对应章节**：第 03 章

### `Partitioning`（实际分区）vs `Distribution`（输入分布需求）
- **大白话释义**：`Partitioning` 描述算子**实际输出**的数据分布（`UnknownPartitioning`、`RoundRobinBatch`、`Hash`、`Range`）；`Distribution` 描述算子**要求输入**满足的分布（`UnspecifiedDistribution`、`SinglePartition`、`HashPartitioned`）。
- **具体例子**：`AggregateExec(FinalPartitioned)` 声明需要 `HashPartitioned([region])`，若上游是 `UnknownPartitioning(16)`，优化器自动插 `RepartitionExec`。
- **对应章节**：第 03 章

### `RepartitionExec`、`CoalescePartitionsExec` 与 `SortPreservingMergeExec`
- **大白话释义**：三大单机多核数据搬运（Exchange）算子。`RepartitionExec` 做 M → N 轮询或哈希 Shuffle（基于门控式 distributor channels 背压与 `SharedMemoryReservation` 记账，支持保序）；`CoalescePartitionsExec` 做 N → 1 乱序零拷贝汇聚；`SortPreservingMergeExec` 用 K 路败者树（Loser Tree）做 N → 1 有序归并并支持 `LIMIT` 短路。
- **具体例子**：16 核各自局部 TopK 后，由 `SortPreservingMergeExec(fetch=10)` 归并 160 行输出最终 10 行。
- **对应章节**：第 03 章

### `EnsureRequirements`（统一分布与排序物理优化器）
- **大白话释义**：DataFusion 57 将旧版 `EnforceDistribution` 与 `EnforceSorting` 合并而成的四阶段幂等物理优化规则，通盘负责 Join Key 重排、自动补齐重分区与排序、将单核排序改写为多核并行排序（`parallelize_sorts`）及前缀部分排序（`PartialSortExec`）。
- **具体例子**：彻底消除旧版排序下推破坏哈希分区不变量的非幂等冲突。
- **对应章节**：第 03 章、第 06 章

---

## 五、有状态重型算子与内存治理术语

### `HashJoinExec`、`CollectLeft` 与 `JoinHashMapU32`
- **大白话释义**：等值连接核心物理算子，约定左表为 Build 端、右表为 Probe 端。小表（默认 ≤ 4 MiB 或 ≤ 131,072 行）走 `CollectLeft` 通过 `OnceAsync` 全局只建一份哈希表供多核无锁并发探测；大表走 `Partitioned` 分区隔离。底层 `JoinHashMapU32` 采用 SIMD 开放寻址表 + 扁平 `next: Vec<u32>` 数组消除堆碎片。
- **具体例子**：2 万行 VIP 用户表广播建表仅占 1.4 MB，16 核并行探测 10 亿行订单表无需大表 Shuffle。
- **对应章节**：第 04 章

### Dynamic Filter Pushdown（动态过滤下推）
- **大白话释义**：运行时跨算子优化。当 `HashJoinExec` 建完左表哈希表（或 `SortExec` TopK 堆更新第 K 名门槛）后，把运行时算出的键 Min/Max 边界或小集合 `IN (...)` 原地写入共享的 `DynamicFilterPhysicalExpr`，直接协助底层 `ParquetSource` 跳过 90% 无关行组和数据页。
- **具体例子**：VIP 用户 ID 范围为 `[10002, 984500]`，右表订单扫描器据此动态剪枝。
- **对应章节**：第 04 章、第 06 章

### 两阶段聚合、`GroupValues`、`GroupsAccumulator` 与 `SkipAggregationProbe`
- **大白话释义**：多核分组聚合先在各分区本地做 `Partial` 压缩，再哈希重分区做 `FinalPartitioned` 汇总。`GroupValues` 把分组键映射为连续整数 `group_id`，`GroupsAccumulator` 用连续扁平数组 O(1) 批量累加；当 `Partial` 探测到高基数压缩比极差（超过 10 万行且基数比 > 0.8）时，`SkipAggregationProbe` 自动跳过局部哈希直通下游。
- **具体例子**：10 亿行按 200 大区聚合，两阶段聚合将跨核搬运量缩小 312,500×。
- **对应章节**：第 04 章

### `ExternalSorter` 与 `merge_reservation`（外部排序与归并安全垫）
- **大白话释义**：支持超内存落盘的排序引擎。启动时预先保留一块独立内存 `merge_reservation`（默认 `sort_spill_reservation_bytes = 10 MiB`）防止内存 100% 满载时连排序落盘自身都申请不到内存而死锁；触发溢写时把内存批次排成有序流写为 Arrow IPC 临时文件，最后多路/多级归并输出。
- **具体例子**：在 2 GiB 内存上限下稳健完成 20 GiB 数据的全局 `ORDER BY`。
- **对应章节**：第 04 章、第 06 章

### `MemoryPool`、`MemoryReservation`、`GreedyMemoryPool` 与 `FairSpillPool`
- **大白话释义**：协作式内存记账体系。算子通过 `MemoryReservation` 申请与释放额度（Rust RAII `Drop` 保证零泄漏）。`GreedyMemoryPool` 无锁先到先得但多并发 Spill 易饿死；`FairSpillPool` 按 `(pool_size - unspillable) ÷ num_spill` 公平切分可溢写配额，是生产多租户首选。
- **具体例子**：32 GiB Pod 配置 20 GiB `FairSpillPool`，确保高并发查询触顶优雅落盘而非触发 Linux OOM Killer。
- **对应章节**：第 04 章、第 06 章

---

## 六、扩展插槽与 Rust 并发习语

### `TableProvider` 与三态下推协商（`Exact` / `Inexact` / `Unsupported`）
- **大白话释义**：将任意外部数据源接入 DataFusion SQL 的核心 Trait。通过 `supports_filters_pushdown` 协商每个过滤条件是精确下推（删上层 Filter）、粗粒度下推（留上层 Filter 兜底）还是不支持。
- **具体例子**：OpenObserve 用自研倒排索引做 `Inexact` 粗筛，再由上层 `FilterExec` 精确核验。
- **对应章节**：第 05 章、第 06 章

### `ScalarUDFImpl`、`AggregateUDFImpl` 与 `Volatility`
- **大白话释义**：与内置函数走完全相同通道的向量化自定义函数接口。`Volatility`（`Immutable` / `Stable` / `Volatile`）决定函数能否被常量折叠和 CSE 合并。
- **具体例子**：`sha256` 标为 `Immutable` 可编译期折算；`random()` 必须标为 `Volatile`。
- **对应章节**：第 05 章、第 06 章

### `SendableRecordBatchStream`（`Pin<Box<dyn RecordBatchStream + Send>>`）
- **大白话释义**：DataFusion 跨线程异步数据流的类型别名：`dyn RecordBatchStream + Send` 表示任意可跨线程迁移的异步批流，`Box` 将未知大小的状态机置于堆上，`Pin` 锁定其内存地址防止异步状态机内部自引用指针悬垂。
- **具体例子**：每个 `ExecutionPlan::execute(partition, ctx)` 都返回该类型，供 Tokio 工作池并发拉取。
- **对应章节**：第 03 章

### `Arc<T>`、`Send + Sync`、`OnceAsync` 与 RAII `Drop`
- **大白话释义**：Rust 零 GC 高并发系统编程四大基石。`Arc` 通过原子引用计数实现多核零拷贝共享；`Send + Sync` 在编译期静态消除数据竞争；`OnceAsync` 保证异步资源（如 `CollectLeft` 左表哈希表）只初始化一次并被所有并发分区安全 `.await` 共享；`Drop` 确保资源与内存配额离开作用域自动归还。
- **具体例子**：`HashJoinExec` 用 `Arc<OnceAsync<JoinLeftData>>` 实现 16 核无锁共享同一份构建端哈希表。
- **对应章节**：第 01 章、第 03 章、第 04 章

