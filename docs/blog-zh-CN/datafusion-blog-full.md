# Apache DataFusion 原理与架构设计（完整单页版）

> 本文件由分章原理博客自动汇总，适合在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [datafusion-blog-zh-CN.epub](datafusion-blog-zh-CN.epub)；理解原理后可继续阅读 [源码导读系列](../study-guide/README.md)。

## 目录

- [Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”](#part-0)
- [00 为什么需要 DataFusion：现代数据引擎的“乐高底座”与竞品对比](#part-1)
- [01 从 SQL 到逻辑计划：词法语法解析、类型绑定与抽象表达式树](#part-2)
- [02 查询优化器的魔法：谓词下推、列裁剪、常量折叠与分区剪枝如何让查询快百倍](#part-3)
- [03 物理执行与异步流式管线：RecordBatch 流水线、多核并行与 Repartitioning](#part-4)
- [04 Hash Join、分组聚合与内存溢写：如何在有限内存下安全跑完大表查询不 OOM](#part-5)
- [05 极致可扩展性与嵌入权衡：如何用 TableProvider/UDF/ObjectStore 打造自己的数据库](#part-6)

---

<a id="part-0"></a>

## Apache DataFusion 原理与架构设计：从零读懂现代查询引擎的“乐高底座”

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


---

<a id="part-1"></a>

## 00 为什么需要 DataFusion：现代数据引擎的“乐高底座”与竞品对比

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


---

<a id="part-2"></a>

## 01 从 SQL 到逻辑计划：词法语法解析、类型绑定与抽象表达式树

当你把一条 SQL 字符串丢给数据库时，计算机眼里它只是一串毫无意义的字符。查询引擎的第一件大事，就是把这串“人类自然语言风格的声明”，翻译成机器能够精确推理、校验和改写的**结构化蓝图**。

这一章，我们拆解 DataFusion 前端最关键的两步：从 SQL 到 AST，再从 AST 到 LogicalPlan。

---

## 一、前置背景知识（零门槛）

如果你没学过编译原理，也没关系。我们用“点菜与厨房派单”来理解这三个核心术语：

### 1. AST（抽象语法树，Abstract Syntax Tree）

假设你在餐厅写了一张纸条：“要一份微辣的宫保鸡丁，不要花生，再来两碗米饭。”
服务员先把你的句子拆成一个个词（**词法分析**），再按照语法规则理清主谓宾关系（**语法分析**），得到一棵结构化的树——这就是 **AST**。

对 SQL 来说，AST 只关心“句子写得合不合法”，完全不管“菜谱上有没有这道菜”。比如你写 `SELECT age + 'abc' FROM ghost_table`，只要语法没错，AST 照样能顺利生成，因为它压根不知道 `ghost_table` 存不存在，也不知道 `age` 是不是数字。

### 2. LogicalPlan（逻辑计划）与 PhysicalPlan（物理计划）

拿到点菜单后，系统需要区分两件事：

- **LogicalPlan**（逻辑计划）：表达“**要算什么**”（What）。它基于关系代数，由 `Scan`（扫表）、`Filter`（过滤）、`Projection`（选列）、`Aggregate`（聚合）、`Join`（连接）等抽象节点拼成一棵树。它不关心数据在内存还是磁盘，也不关心 Join 到底用 Hash 还是排序。
- **PhysicalPlan**（物理计划）：表达“**具体怎么算**”（How）。同一个逻辑上的 `Join`，在物理层面可以是 `HashJoin`，也可以是 `SortMergeJoin`，甚至可以决定跑在几个 CPU 线程上。

### 3. Expr（表达式树）

在 `Filter` 或 `Projection` 节点内部，往往藏着计算公式，比如 `price * quantity > 100 AND status = 'PAID'`。这些公式本身也是一棵树，叫做**表达式树**（Expr）。叶子节点是列名或常量，中间节点是运算符或函数调用。

---

## 二、现有方案的痛点与竞品对比

很多业务团队在尝试自研简易查询引擎时，经常会踩两个坑：

1. **把语法解析和执行逻辑揉在一起**：拿到 AST 后直接一边遍历一边查数据。结果一旦想支持子查询、CTE（`WITH` 语句）、别名作用域或者想加个“谓词下推”优化，代码瞬间变成难以维护的意大利面条。
2. **只支持 SQL，不支持编程式 API**：现代数据工程师有时写 SQL，有时喜欢在代码里用链式调用写 DataFrame（类似 Spark 或 Polars）。如果前端和逻辑层没有彻底解耦，两套入口就得维护两套完全不同的逻辑。

对比一下主流引擎在“前端到逻辑层”的设计差异：

| 引擎 | SQL 解析方案 | 逻辑计划层设计 | 扩展前端的难易度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 复用独立的 `sqlparser-rs`，通过 `SqlToRel` 翻译 | 独立的 `LogicalPlan` + `Expr` 模块，SQL 与 DataFrame 共享同一套逻辑树 | 极高：可跳过 SQL 直接构造 `LogicalPlan`，也可自定义 SQL 方言 |
| Apache Spark SQL | ANTLR4 生成解析器 | Catalyst `LogicalPlan`，支持 SQL 与 DataFrame 统一入口 | 较高：Catalyst 成熟，但强绑定 JVM 与 Scala 类型系统 |
| DuckDB | 改造自 PostgreSQL 的 C++ Parser（libpg_query 演进） | 内部 Bound Logical Plan，高度集成在引擎内部 | 中等：SQL 兼容性极佳，但逻辑树不作为独立库对外暴露 |
| Velox | 无内置 SQL 解析器 | 无独立逻辑计划层，直接接收外部引擎（如 Presto）生成的执行计划 | 需自行搭配前端（例如 Substrait 或外部优化器） |

DataFusion 的高明之处在于：**它把 `LogicalPlan` 做成了系统的通用普通话**。无论上游是 SQL 文本、Rust DataFrame API、Python 接口，还是跨引擎协议 Substrait，最终都会汇聚成同一棵 `LogicalPlan` 树。这也是为什么 InfluxDB 3 可以同时支持 SQL 和自己的 InfluxQL——只需要给 InfluxQL 写一个翻译器，吐出 DataFusion 的 `LogicalPlan`，后面的优化器和执行器就能 100% 复用！

---

## 三、核心设计原理与架构权衡

让我们跟踪一条真实的查询，看看它在前端是如何一步步“脱水变身”的：

```sql
SELECT user_id, SUM(amount) AS total
FROM orders
WHERE status = 'PAID' AND amount > 100
GROUP BY user_id
```

它在 DataFusion 前端经历的流水线如下：

```text
  SQL 文本
     │
     ▼  [1] sqlparser-rs（纯语法层，无业务语义）
  SQL AST（Statement::Query）
     │
     ▼  [2] SqlToRel（查 Catalog 目录，把表名绑定为 Schema）
  未校验的 LogicalPlan
     │
     │   Projection: user_id, SUM(amount) AS total
     │     └── Aggregate: groupBy=[user_id], aggr=[SUM(amount)]
     │           └── Filter: status = 'PAID' AND amount > 100
     │                 └── TableScan: orders
     ▼  [3] Analyzer（语义校验 + 隐式类型转换 + 通配符展开）
  合法且类型完备的 LogicalPlan（每个节点都附带精确的 DFSchema）
```

这里面有三个非常值得品味的架构权衡：

### 权衡 1：为什么把“语法解析”完全外包给独立的 `sqlparser-rs`？

写一个支持 ANSI SQL、PostgreSQL、MySQL、Snowflake 等多种方言的解析器是个巨大的无底洞。DataFusion 社区没有把解析器写死在内部，而是共同维护了一个独立的开源库 `sqlparser-rs`。这样一来，DataFusion 专注于关系代数和执行，而 `sqlparser-rs` 收获了整个 Rust 生态的共同打磨。

### 权衡 2：为什么把“翻译（SqlToRel）”和“类型分析（Analyzer）”拆成两阶段？

很多初学者会问：为什么不在翻译 AST 的时候顺手就把 `amount > '100'` 的类型转换也做了？

原因在于**多入口统一**。前面提到，用户不仅可以通过 SQL 构造计划，还可以通过 DataFrame API 直接拼出 `LogicalPlan`。如果把类型推导、隐式类型转换（Type Coercion，比如把 `Int32` 和 `Int64` 相加自动提升为 `Int64`）、函数签名校验全都放到独立的 **Analyzer** 阶段，那么无论计划是从 SQL 来的、从 DataFrame 来的，还是从外部反序列化进来的，都能享受到完全一致的安全检查，绝不会出现“SQL 能跑但 DataFrame 报错”的割裂。

### 权衡 3：用不可变的树结构（`LogicalPlan` + `Expr`）配合统一的 `TreeNode` 模式

在 DataFusion 里，逻辑计划和表达式树都被设计成**值语义的树形枚举**，并且提供了一套通用的自顶向下/自底向上遍历改写接口（`TreeNode`）。虽然每次改写树都会产生新节点（带来极小的内存分配开销），但它换来了极高的正确性：任何优化规则都不必担心“改坏了别人的共享引用”，代码写起来像函数式编程一样干净、可预测。

---

## 四、性能收益与适用边界

### 设计带来的核心收益

- **编译期极低开销**：相比 JVM 系引擎需要预热，Rust 编写的解析与逻辑规划通常在**亚毫秒到几毫秒**内完成，非常适合高并发短查询场景（如监控面板刷新）。
- **天然支持多查询语言**：因为 `LogicalPlan` 与 SQL 彻底解耦，团队可以轻松在 DataFusion 上嫁接 PromQL、InfluxQL、GraphQL 或自研 DSL，白嫖整套后端优化和向量化引擎。

### 需要注意的边界

- **SQL 方言兼容性并非 100% 覆盖**：虽然覆盖了绝大部分标准分析型 SQL（包括窗口函数、CTE、相关子查询等），但面对某些老旧商业数据库（如 Oracle、SQL Server）极其冷门的专有语法时，仍可能需要扩展方言或改写 SQL。
- **元数据查找依赖外部 Catalog**：DataFusion 默认只带轻量级内存目录（Catalog），如果你有成千上万张表躺在 Hive Metastore、AWS Glue 或 Iceberg Catalog 里，需要自行实现目录对接并做好元数据缓存，否则解析阶段的网络延迟会成为瓶颈。

---

## 五、下一步看源码

建立好“AST → SqlToRel → Analyzer → LogicalPlan”的心智模型后，你可以直接去源码导读里查看具体的数据结构定义与调用入口：

- SQL 解析与规划主链路：[../study-guide/01-query-lifecycle-sql-to-recordbatch.md](../study-guide/01-query-lifecycle-sql-to-recordbatch.md)
- `LogicalPlan`、`Expr` 与 `TreeNode` 遍历框架：[../study-guide/02-logical-plan-expr-and-optimizer-rules.md](../study-guide/02-logical-plan-expr-and-optimizer-rules.md)


---

<a id="part-3"></a>

## 02 查询优化器的魔法：谓词下推、列裁剪、常量折叠与分区剪枝如何让查询快百倍

SQL 是一种声明式语言——用户只说自己要什么结果，却很少关心怎么查才最快。如果引擎老老实实照着 SQL 字面顺序去执行，一条查询扫上百 GB 数据、跑上十分钟是常事；但经过**查询优化器**的一通“等价变换”，同一条 SQL 往往只需读几 MB 数据、几十毫秒就能出结果。

这一章，我们揭开 DataFusion 逻辑优化器与数据裁剪层的底层魔法。

---

## 一、前置背景知识（零门槛）

现代查询优化器里，最常用、收益最大的一类叫做 **基于规则的优化器**（RBO，Rule-Based Optimizer）。它像一位经验老道的大厨，手握几十条“永远成立的数学等价规则”，反复打磨你的逻辑计划树，直到计划不再变瘦为止。

四大最立竿见影的“瘦身魔法”是：

1. **谓词下推**（Predicate Pushdown）
   所谓“谓词”，就是 `WHERE` 里的过滤条件。如果你要先 `JOIN` 两张千万行的大表，再过滤出 `country = 'US'` 的数据，代价极高。谓词下推会把过滤条件一路往下推，推到 `JOIN` 之前，甚至直接推到读取文件的那一刻，把无关数据扼杀在摇篮里。
2. **列裁剪**（Projection Pushdown）
   假设一张宽表有 200 个字段，但你的 SQL 只查了 `SELECT user_id, amount`。列裁剪会从顶层往下追踪真正用到的列，告诉底层文件扫描器：“剩下 198 列别从磁盘读，也别解压！”对于 Parquet 这种列式文件，这一招直接省掉 99% 的磁盘 I/O 和反序列化开销。
3. **常量折叠（Constant Folding）与表达式化简**
   如果 SQL 里写了 `WHERE created_at > NOW() - INTERVAL '7 days'` 或者 `WHERE price > 10 * 2 + 5`，与其对一亿行数据重复算一亿次 `10 * 2 + 5`，优化器在真正读数据前就提前算好 `25`，甚至把 `x = 1 AND false` 直接化简成空结果，连表都不用扫。
4. **分区与统计信息剪枝**（Partition & Statistics Pruning）
   Parquet 文件内部把数据切成一个个 Row Group（行组）和 Page（数据页），每个块头部都记录着每一列的**最小值**（Min）和**最大值**（Max）。如果你的条件是 `amount > 10000`，而某个行组的 `Max(amount) = 500`，引擎看一眼元数据就能确定整个块里绝对没有命中行，直接整块跳过！

---

## 二、现有方案的痛点与竞品对比

很多开发者在刚接触优化器时，会听说另一类高大上的优化器：**基于代价的优化器**（CBO，Cost-Based Optimizer），它会根据数据直方图和代价模型枚举成百上千种执行方案（尤其是多表 Join 顺序），挑出理论成本最低的一个。

但现实工程中，纯 CBO 往往面临一个尴尬的痛点：**维护精准的统计信息非常昂贵且极易过期**。在数据湖场景下，文件随时在 S3 上增删，根本没有传统数据库那种集中管理的精确直方图。如果代价估算偏差了一个数量级，CBO 反而会选出灾难性的执行计划。

对比四大引擎的优化器路线：

| 引擎 | 优化器核心架构 | 多表 Join 重排与代价模型 | 扩展自定义优化规则的难度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | RBO 规则迭代引擎 + 轻量统计信息 + 物理优化 | 核心侧重精准 RBO 与基于统计信息的物理选择（如小表广播），保持架构克制 | 极易：实现 `OptimizerRule` 接口插入流水线即可 |
| Apache Spark SQL | Catalyst（RBO）+ 可选 CBO（需手动 `ANALYZE TABLE`） | 具备较成熟的 RBO，CBO 依赖 Hive/Metastore 维护统计信息 | 较易：支持注入自定义 Catalyst Rule |
| DuckDB | 自研现代 Cascades/动态规划风格混合优化器 | 单机多表 Join 重排能力极强，针对内存与本地列存深度调优 | 较难：优化器深度内嵌于 C++ 内核 |
| ClickHouse | 早期极简，近年引入新版 Analyzer 与 RBO 优化 | 偏重单大宽表扫描与 MergeTree 主键索引裁剪，多表 Join 并非传统强项 | 较难：偏向完整数据库产品 |

DataFusion 的策略非常务实：因为它是给各类存储引擎做底座的，下游数据源五花八门（有的有统计信息，有的只是实时内存流或外部 API）。因此它选择把 **RBO 做到极致扎实、高度模块化**，同时允许各个数据库厂商（如 InfluxDB、GreptimeDB）往优化流水线里插拔自己的领域专属规则（例如针对时间序列分区键的特殊下推规则）。

---

## 三、核心设计原理与架构权衡

让我们看一个具体例子，直观感受优化器是如何把一棵“臃肿的树”改写成“精瘦的树”的：

```sql
SELECT u.name, o.amount
FROM orders o
JOIN users u ON o.user_id = u.id
WHERE o.amount > 100 + 50 AND u.region = 'APAC'
```

优化前（照字面翻译的朴素逻辑计划）与优化后的对比如下：

```text
【优化前】先全量扫表并做大表 Join，最后才过滤和选列：

  Projection: u.name, o.amount
    └── Filter: o.amount > (100 + 50) AND u.region = 'APAC'
          └── Join: o.user_id = u.id
                ├── TableScan: orders (读取全部 50 列，1000 万行)
                └── TableScan: users  (读取全部 30 列，100 万行)

           │
           ▼  DataFusion Optimizer（多轮规则迭代）
           │  1. SimplifyExpressions: 100 + 50 -> 150
           │  2. PushDownFilter: 拆分 AND，分别推给 orders 和 users
           │  3. PushDownProjection: 只留连接键和输出列
           │  4. PruningPredicate: 把过滤条件转为 Parquet Min/Max 裁剪公式
           ▼

【优化后】只读 2~3 列，且在读文件阶段直接过滤掉 95% 数据：

  Projection: u.name, o.amount
    └── Join: o.user_id = u.id
          ├── TableScan: orders [projection=(user_id, amount), filter=(amount > 150)]
          └── TableScan: users  [projection=(id, name), filter=(region = 'APAC')]
```

在这套设计背后，有三个核心架构权衡：

### 权衡 1：多轮不动点迭代（Fixed-Point Iteration）

优化规则之间存在微妙的联动效应。比如“常量折叠”把一个复杂条件算成常量后，可能触发“消除死分支”；而“子查询改写为 Join”之后，又会暴露出新的“谓词下推”机会。

DataFusion 的优化器按预设顺序依次跑过近 30 条规则，并且会循环执行多轮，直到**整棵树不再发生任何变化**（达到不动点）或达到最大轮次上限。这种设计让每条规则只需专注做好自己的一件小事，不用彼此耦合。

### 权衡 2：逻辑优化 vs 物理优化的分工

DataFusion 刻意没有把所有优化塞进逻辑层，而是分成两段：

- **逻辑优化器**（Logical Optimizer）：只做“永远正确、与具体硬件无关”的数学变换（下推过滤、裁剪列、化简表达式、公共子表达式消除、消除多余 Limit/Sort）。
- **物理优化器**（Physical Optimizer）：结合数据分区、排序属性和文件统计信息，决定“怎么把小表放进 Hash Join 的构建端”、“是否需要插入重分区算子”、“是否能直接利用 Parquet 文件已有排序省掉一次全局排序”。

### 权衡 3：把复杂表达式翻译成 `PruningPredicate`（数据裁剪谓词）

面对 `WHERE a > 100 AND (b = 'X' OR c < 5)` 这种任意组合的过滤条件，怎么自动用来判断 Parquet 的 Min/Max 元数据？DataFusion 引入了独立的**裁剪谓词重写器**，自动把任意布尔表达式改写成针对 `[col_min, col_max]` 的区间判断公式（例如把 `a > 100` 改写为 `a_max > 100`）。只要区间判断返回 `false`，就能 100% 保证整块数据里绝无匹配行，安全跳过。

---

## 四、性能收益与适用边界

### 性能收益

在真实分析型负载中，优化器带来的收益往往远超“换更快的编程语言”：

- **I/O 缩减 10x–100x**：列裁剪加上 Parquet Row Group / Page 级剪枝，经常能把 100 GB 的逻辑扫描量压缩到不到 1 GB 的物理读取。
- **内存与 CPU 缩减一个数量级**：谓词下推让数据在进入昂贵的 Join 和 Aggregation 之前就被砍掉大半，大幅降低内存峰值。

### 适用边界与常见盲区

- **复杂多表星型/雪花型 Join**（例如 6 表以上 Join）：由于 DataFusion 尚未内置传统商业数据库那样完备的全局动态规划 CBO，对于极复杂的多表 Join 顺序选择，有时仍需要依赖表统计信息或合理编写 SQL 顺序。
- **对列做函数计算会破坏下推与剪枝**：如果你写 `WHERE YEAR(created_at) = 2025`，优化器很难直接把函数套在 Parquet 的 `Min/Max` 上做剪枝；改写成范围查询 `WHERE created_at >= '2025-01-01' AND created_at < '2026-01-01'`，性能往往瞬间飙升几十倍。
- **优化耗时与规则轮次权衡**：对于包含成百上千个 `UNION` 或超深嵌套表达式的机器生成 SQL，多轮遍历改写本身可能耗时变长，此时需要按需调优优化器轮次配置。

---

## 五、下一步看源码

如果你好奇 DataFusion 的近 30 条优化规则如何排兵布阵，以及 Parquet 的 Min/Max 和布隆过滤器裁剪是如何落地的，请继续阅读对应源码导读：

- 逻辑优化器与 `TreeNode` 重写机制：[../study-guide/02-logical-plan-expr-and-optimizer-rules.md](../study-guide/02-logical-plan-expr-and-optimizer-rules.md)
- `PruningPredicate` 与 Parquet 多级裁剪：[../study-guide/05-memory-pool-spilling-and-parquet-scan.md](../study-guide/05-memory-pool-spilling-and-parquet-scan.md)


---

<a id="part-4"></a>

## 03 物理执行与异步流式管线：RecordBatch 流水线、多核并行与 Repartitioning

拿到优化后的逻辑计划后，我们只知道“要算什么”，还不知道“具体怎么调动多核 CPU 把数据算出来”。如果把逻辑计划比作建筑设计图，那么**物理执行层**就是真正把钢筋水泥运进场、组织几十个工人并行施工的工地现场。

这一章，我们重点看清现代分析引擎为什么抛弃了传统的“逐行执行”，以及 DataFusion 如何用 **Arrow 向量批 + Rust 异步流** 榨干多核 CPU。

---

## 一、前置背景知识（零门槛）

理解物理执行引擎，绕不开三组基础概念：

### 1. 火山模型（Volcano Pull Model）vs 向量化执行（Vectorized Execution）

传统数据库（如早期 PostgreSQL、MySQL）采用经典的**火山迭代模型**：每个算子（扫表、过滤、聚合）都实现一个 `next()` 函数，上层算子每调用一次 `next()`，下层就吐出**一行数据**。

这种模型代码极其优雅，但放在分析型大表扫描上却非常慢：
- 扫描 1 亿行数据，就要进行数亿次虚函数调用，CPU 分支预测疯狂失效。
- 一行数据里混着不同类型字段，CPU 缓存行（Cache Line）利用率很低，也无法使用现代 CPU 的 **SIMD 向量指令**（一条指令同时算 4 个或 8 个数）。

**向量化执行**把“一次吐一行”改成了“一次吐一批列”——在 DataFusion 里，这一批数据就是一个 Apache Arrow `RecordBatch`（默认约 **8192 行**）。算子每拉取一次，就拿到连续排列的 8192 个整数或浮点数，直接在紧凑的内存数组上跑循环，虚函数调用开销直接缩小 8000 倍，同时天然吃满 CPU 缓存和 SIMD 加速。

### 2. Pull（拉取）模型 vs Push（推送）模型

- **Pull 模型**：下游需要数据时向上游要（“给我下一批”），天然支持**背压**（Backpressure）——比如遇到 `LIMIT 10`，下游拿够 10 行就直接停止拉取，上游立刻停工，绝不浪费算力。
- **Push 模型**：上游算完直接把数据块推给下游（DuckDB 采用的 Morsel-Driven 属于推送风格），优点是更容易做算子融合和细粒度任务窃取，但实现 `LIMIT` 提前终止和跨异步 I/O 协调会稍复杂。

### 3. 什么是分区（Partitioning）与重分区（Repartitioning）？

一台现代服务器动辄 16 核、64 核 CPU。如果只开 1 个线程顺着管道算，剩下 63 个核都在摸鱼。**分区**就是把数据切成 N 条独立的数据流，让 N 个 CPU 核心同时开工。而**重分区**（Repartitioning）就是在水流中途重新打散或按哈希归类，保证下游算子拿到符合要求的并发度或数据分布。

---

## 二、现有方案的痛点与竞品对比

很多引擎在执行层面临两个经典难题：

1. **计算与远程 I/O 混在一起互相拖累**：云原生时代，数据躺在 S3/GCS 对象存储上，网络延迟高达几十毫秒。如果用传统的同步阻塞线程池，一旦线程卡在等 S3 返回数据上，宝贵的 CPU 线程就被干耗着；开太多操作系统线程又会导致严重的上下文切换开销。
2. **代码生成（Codegen）的复杂性陷阱**：Spark Tungsten 和部分 C++ 引擎采用运行时 JIT 编译（如生成 Java 字节码或 LLVM IR）把多个算子融合成一个大循环。这在长查询上确实快，但带来了极高的编译复杂度、糟糕的调试体验以及短查询的编译延迟。

看看主流引擎在物理执行层各自押注了什么路线：

| 引擎 | 执行模型 | 数据传输单位 | 并发调度方式 | 典型优势 |
| :--- | :--- | :--- | :--- | :--- |
| Apache DataFusion | Pull-based 异步向量化流 | Arrow `RecordBatch`（默认 8192 行） | Rust Tokio 异步运行时（多线程工作窃取） | 天生契合云存储异步 I/O，背压自然，无 JIT 复杂度 |
| DuckDB | Push-based 向量化流水线 | `DataChunk`（2048 行） | 自研 Morsel-Driven 线程池 | 单机本地内存/磁盘吞吐极高，负载均衡极佳 |
| Apache Spark SQL | Whole-Stage Codegen + Volcano | `UnsafeRow`（逐行紧凑字节） | JVM 线程池 + 跨节点 Shuffle | 分布式弹性扩展能力极强，生态庞大 |
| ClickHouse | 异步有向图（Pipeline Processors） | `Block` / `Chunk`（列式） | 自研线程池调度器 | 单机与分布式聚合吞吐顶尖 |

DataFusion 选择了一条极具 Rust 特色的路线：**基于 Tokio 异步流的 Pull-based 向量化管线**。对于动辄要并发拉取几百个 S3 Parquet 文件的云原生分析场景，Rust 的 `async/await` 加上 `Stream` 抽象让异步网络 I/O 和 CPU 向量计算能优雅地共存。

---

## 三、核心设计原理与架构权衡

在 DataFusion 中，物理计划由一个个 `ExecutionPlan` 节点组成。但要注意一个非常关键的设计：**执行计划本身是“静态蓝图”，并不持有数据；只有调用执行方法时，它才会为每个分区拉起一条独立的异步数据流**（`Stream<RecordBatch>`）。

一条典型的多核并行物理流水线长这样：

```text
  Parquet 文件扫描（比如只有 1 个大文件，或 2 个文件）
         │
         ▼  [RepartitionExec: RoundRobin(4)] ── 把数据流均匀打散成 4 路并行
    ┌────┴────┬─────────┬─────────┐
    ▼         ▼         ▼         ▼
  Filter    Filter    Filter    Filter   ◄── 4 个 CPU 核心同时做向量化过滤
    │         │         │         │
    ▼  [RepartitionExec: Hash(user_id, 4)] ── 相同 user_id 必进同一路！
    ┌────┴────┬─────────┬─────────┐
    ▼         ▼         ▼         ▼
  Agg(0)    Agg(1)    Agg(2)    Agg(3)   ◄── 各分区独立做分组聚合，无需加锁
    └────┬────┴─────────┴─────────┘
         ▼  [CoalescePartitionsExec] ── 合并为最终结果流输出给用户
  Stream<RecordBatch>
```

这张图里藏着 DataFusion 物理执行最精妙的三个设计：

### 1. 声明式分布与排序约束（`EnsureRequirements`）

写一个新算子时，开发者**不需要**自己操心上游数据是不是按 Key 哈希分好区了，也不需要操心上游是不是排好序了。

每个物理算子只需声明自己的“入场要求”：
- 比如 `HashAggregateExec` 声明：“我要求输入数据必须按 `GROUP BY` 的键做 **Hash 分区**。”
- 比如 `SortMergeJoinExec` 声明：“我要求左右两路输入不仅要按连接键 **Hash 分区**，还必须各自**排好序**。”

物理优化器中的 `EnsureRequirements` 规则会自动巡检整棵树：如果发现上游已经满足要求（比如上游已经按 `user_id` 哈希分区过了），就**直接复用，省掉一次昂贵的重分区**；如果不满足，它就自动在中间插一个 `RepartitionExec` 或 `SortExec`。

### 2. 用“轮询重分区”解决数据倾斜与低并发度

假设 S3 上只有一个 10 GB 的单文件，或者 10 个文件里有一个特别大。如果直接按文件数并行，可能只有 1 个核在干活。DataFusion 会自动在扫描层上方插入一个 **RoundRobin（轮询）重分区算子**，把读取出来的 `RecordBatch` 轮流分发给多个后台任务，瞬间把单核读取变成多核并行计算。

### 3. 批大小（Batch Size）与算子边界的权衡

为什么默认选 **8192 行** 而不是 100 行或 100 万行？
- 太小（如 100 行）：异步 `Stream` 调度和虚函数调用占比变高，SIMD 还没跑热就结束了。
- 太大（如 100 万行）：单个批次体积超过 CPU 的 L2/L3 缓存（Cache），数据反复在内存和缓存间换进换出，性能反而断崖式下跌，同时 `LIMIT` 和内存控制粒度变粗。

8192 行是一个经过大量基准测试的甜点值：既能把算子调度开销摊薄到忽略不计，又能让单列数组舒服地装进 CPU 缓存里高速计算。

---

## 四、性能收益与适用边界

### 性能收益

- **天然背压与零浪费提前终止**：执行 `SELECT ... LIMIT 20` 时，下游拉满 20 行直接丢弃流（Drop Stream），上游正在排队的 S3 读取和计算任务会被异步运行时迅速取消。
- **高并发异步 I/O 友好**：在对象存储（S3/GCS）吞吐受限于单连接延迟的场景下，基于 Tokio 的异步流可以轻松同时并发预取几十上百个分片，隐藏网络 RTT。

### 适用边界与注意事项

- **警惕异步运行时混用**：Tokio 默认调度器适合 I/O 密集型任务，而向量化计算是重度 CPU 密集型任务。如果把 DataFusion 嵌进一个同时处理高并发 HTTP/gRPC 请求的服务进程里，**强烈建议为 DataFusion 分配独立的 Tokio Runtime 线程池**，避免一个重查询把业务接口的心跳和请求全部卡死。
- **单机并行上限**：`RepartitionExec` 的数据交换是在同一进程的内存通道（Channel）里完成的，零网络开销、速度极快，但它无法跨越单机物理内存与 CPU 核数的上限。

---

## 五、下一步看源码

如果你想看看 `ExecutionPlan` 的真实 Trait 定义、异步 `SendableRecordBatchStream` 如何串联起整个拉取链条，以及 `RepartitionExec` 和 `EnsureRequirements` 的源码实现，请继续阅读：

- 物理计划、异步流与分区调度源码导读：[../study-guide/03-physical-plan-streams-and-partitioning.md](../study-guide/03-physical-plan-streams-and-partitioning.md)


---

<a id="part-5"></a>

## 04 Hash Join、分组聚合与内存溢写：如何在有限内存下安全跑完大表查询不 OOM

过滤（Filter）和选列（Projection）这类算子都很“省内存”——来一批数据、算完、吐出去、立刻释放，哪怕扫描 1 TB 数据，内存占用也只有几 MB。

但真正让分析引擎“爆内存（OOM）”的，是三类**必须攒住中间状态的有状态算子**（Blocking / Stateful Operators）：**连接**（Join）、**分组聚合**（Group By Aggregation）和 **全局排序**（Sort）。这一章，我们拆解 DataFusion 如何把它们算得飞快，又如何在内存见底时优雅地落盘保命。

---

## 一、前置背景知识（零门槛）

在看 DataFusion 的实现前，先用通俗方式搞懂三组经典算法与内存概念：

### 1. Hash Join vs Sort-Merge Join

假设你要把“订单表（1000 万行）”和“用户表（100 万行）”按 `user_id` 拼在一起，主流有两种做法：

- **Hash Join**（哈希连接）：先把**小表**（Build 端，用户表）全量读进内存，建一张按 `user_id` 索引的哈希表；然后流式扫描**大表**（Probe 端，订单表），每来一条订单就去哈希表里 `O(1)` 查一下有没有匹配用户。时间复杂度 `O(M + N)`，只要小表能装进内存，它几乎总是最快的。
- **Sort-Merge Join**（排序归并连接）：把两张表各自按 `user_id` 排好序，然后用两个指针像拉拉链一样同步从头扫到尾。时间复杂度 `O(M log M + N log N)`。当两张表都巨大、或者数据本来就已经排好序时，它不需要把整张表塞进哈希表，内存压力极小。

### 2. 两阶段分组聚合（Partial + Final Aggregation）

如果要在 16 个核上对 1 亿条订单算 `GROUP BY country, SUM(amount)`，最笨的办法是先按 `country` 把 1 亿条数据全部重分区，再聚合——中间要搬运 1 亿行！

聪明的做法是**两阶段聚合**：
- **第一阶段**（Partial 局部聚合）：16 个核各自在本地先算一遍 `SUM(amount)`。哪怕本地有 600 万条订单，但全球国家一共才 200 个，局部聚合完瞬间压缩成 200 行！
- **第二阶段**（Final 全局聚合）：把这 `16 * 200 = 3200` 行按 `country` 重分区并合并累加。中间数据搬运量直接缩小上万倍。

### 3. MemoryPool（内存池）与 Out-of-Core Spill（外部溢写）

操作系统不会温柔地提醒你内存快满了，一旦进程超限，Linux 的 OOM Killer 会直接把整个数据库进程杀掉，正在跑的所有其他查询瞬间全军覆没。

为了防止灾难发生，现代引擎会内置一套**内存预算账本**（MemoryPool）和**外部溢写机制**（Spill to Disk）：算子每申请一块大内存，必须先向 `MemoryPool` 记账；如果账本显示预算用尽，算子就把手头的中间状态序列化写到临时磁盘文件里，腾出内存继续算，最后再做多路归并。

---

## 二、现有方案的痛点与竞品对比

处理超大规模有状态算子时，不同系统的取舍差异极大：

1. **纯内存引擎的痛点**：早期很多内存分析工具为了追求极致速度，默认假设“数据一定放得进内存”，一旦业务跑出一条高基数 `GROUP BY user_id` 或大表 Join，整个服务直接 OOM 重启，线上完全不敢放开给多租户用。
2. **传统按行哈希表太慢**：如果用标准库的 `HashMap<Vec<ScalarValue>, Vec<Accumulator>>` 来做分组聚合，每个分组键都要单独堆分配，几十万个分组就能把内存分配器和 CPU 缓存打崩。

看看主流引擎在有状态算子与防 OOM 能力上的对比：

| 引擎 | 核心 Join 与聚合优化 | 内存管控与 Spill（落盘）能力 | 典型取舍 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 紧凑行格式哈希表 + 向量化聚合 + 动态 Join 选择 | 统一 `MemoryPool`（支持公平配额）+ Sort / Aggregation / HashJoin 外部溢写 | 强调多租户稳定性与可插拔内存策略，绝不轻易 OOM |
| DuckDB | 极致调优的向量化哈希表 + 缓冲区管理器（Buffer Manager） | 原生支持超内存自动溢写，单机跑大于内存的数据集极稳 | 依赖自研 Buffer Pool，深度绑定内部存储格式 |
| Apache Spark SQL | Broadcast / Shuffle Hash / Sort-Merge Join 自动切换 | Tungsten 堆外统一内存管理 + 成熟的外部排序与落盘 | 偏向分布式集群大内存场景，单机轻量控制不如 Rust 精细 |
| ClickHouse | 针对高基数聚合提供两级哈希表与外部聚合 | 支持 `max_bytes_before_external_group_by` / `sort` 落盘 | 默认追求极限内存吞吐，需手动调参防单查询打爆节点 |

对于把 DataFusion 嵌进多租户 SaaS 或可观测性平台（如 OpenObserve、InfluxDB 3）的团队来说，**可预测的内存上限**（MemoryPool）与**自动溢写**（Spill）往往比“跑分快 5%”更重要——因为一个大查询把整个线上查询节点拉爆是不可接受的。

---

## 三、核心设计原理与架构权衡

DataFusion 在有状态算子和内存管控上，有三个极具工程美感的核心设计：

### 1. 怎么让 Hash 聚合和 Join 既省内存又快？——紧凑二进制行格式（Row Format）

前面说过，DataFusion 数据在管道里是按列存的（Arrow `RecordBatch`），但做 `GROUP BY a, b, c` 或多列 `JOIN` 时，如果每次查哈希表都去三列数组里分别取值、拼接、比对，缓存局部性会很差。

DataFusion 借用 Arrow 提供的 **RowConverter**：把参与分组或连接的多列 Key，批量编码成一段**紧挨着存放、可直接按字节比较的二进制行**（OwnedRow）。这样一来：
- 哈希计算和相等性比对退化成极快的字节切片比较，几乎没有堆内存碎片；
- 聚合值（如 `SUM`、`COUNT`、`MIN`、`MAX`）同样不用每组分配一个对象，而是按列存放在连续的**向量化累加器数组**（GroupsAccumulator）里，直接按分组 ID 下标 `O(1)` 更新，速度比传统逐行累加器快数倍。

### 2. 物理优化器如何自动选 Join 算法？

用户写 `JOIN` 时不需要指定算法，DataFusion 的 `JoinSelection` 规则会自动看表统计信息做决策：
- **小表 Broadcast**（CollectLeft）：如果一侧表很小（例如小于几 MB），直接把小表收集到内存建哈希表，让大表多核并发探测，完全省掉大表的重分区开销。
- **双大表分区 Hash Join**（Partitioned）：两侧都不算小，就把两张表按连接键做 Hash 重分区，每个核独立做局部 Hash Join。
- **内存受限或输入已排序**：切换或退化到 `SortMergeJoin`，用稳定的外排能力兜底。

### 3. MemoryPool 与 Spill（外部溢写）协作闭环

下面这张图展示了当内存预算吃紧时，算子、内存池和磁盘管理器如何无缝配合：

```text
  上游 RecordBatch 持续涌入（Sort / GroupBy / HashJoin）
          │
          ▼  申请内存配额
  ┌─────────────────────────┐
  │       MemoryPool        │ ◄── 统一账本（如 FairSpillPool：多算子公平分配，防饿死）
  └───────────┬─────────────┘
              │
     ┌────────┴────────┐
     │ 预算充足         │ 预算触顶（返回内存不足信号）
     ▼                 ▼
  留在内存累加/排序   触发 Spill：
                       1. 将当前内存中已排好序/已局部聚合的批次写入临时文件（Arrow IPC 格式）
                       2. 清空内存结构，向 MemoryPool 归还配额
                       3. 继续接收后续批次
                       4. 全部输入结束后，从临时文件流式多路归并（Streaming Merge）输出
```

这里有一个极其精妙的细节：**FairSpillPool**（公平溢写内存池）。如果一个查询里同时有两个算子都在抢内存（比如一边排序一边聚合），简单的先到先得池（Greedy）会导致先抢到内存的算子把预算吃光，后启动的算子连最小工作内存都拿不到直接报错。`FairSpillPool` 会把剩余配额动态均分给所有可溢写消费者，确保大家都能体面地落盘，绝不互相饿死。

---

## 四、性能收益与适用边界

### 性能收益

- **向量化分组聚合与哈希探测**：结合 Row Format 与列式累加器，单核每秒可轻松处理数千万行的过滤与分组聚合。
- **稳健的内存天花板**：通过配置 `MemoryPool` 上限和临时目录，即使给容器只分配 2 GB 内存，也能安稳跑完 20 GB 数据的外部排序、高基数分组聚合和大表连接，不再动不动触发 OOM Killer。

### 适用边界与注意事项

- **Spill 是安全气囊，不是加速涡轮**：一旦触发落盘，速度会受限于本地 NVMe/SSD 的磁盘带宽（通常会比纯内存慢 3x–10x）。生产环境应合理规划内存配额，并在容器里为临时目录挂载高速本地盘。
- **极端数据倾斜（Skew）依然棘手**：如果 90% 的订单都属于同一个 `user_id = 0`（异常默认值），即使做了 Hash 分区，这 90% 的数据还是会全部涌向同一个分区，拖慢整个查询。这类业务倾斜需要从建模或 SQL 改写（如加盐打散）层面解决。
- **非等值 Join**（如 `a.ts BETWEEN b.start AND b.end`）：无法使用 Hash Join，会退化为 Nested Loop Join，数据量大时耗时呈 `O(M * N)` 增长，需尽量通过时间范围裁剪或范围连接策略规避。

---

## 五、下一步看源码

如果你想深入源码，看看向量化累加器 `GroupsAccumulator`、两阶段 `AggregateExec`、`HashJoinExec` 以及 `FairSpillPool` 和外部归并排序是如何用 Rust 优雅实现的，请继续阅读：

- 核心向量化算子剖析（Hash Join / 聚合 / 外排）：[../study-guide/04-vectorized-operators-hash-join-and-aggregation.md](../study-guide/04-vectorized-operators-hash-join-and-aggregation.md)
- 内存池与落盘机制源码导读：[../study-guide/05-memory-pool-spilling-and-parquet-scan.md](../study-guide/05-memory-pool-spilling-and-parquet-scan.md)


---

<a id="part-6"></a>

## 05 极致可扩展性与嵌入权衡：如何用 TableProvider/UDF/ObjectStore 打造自己的数据库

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

