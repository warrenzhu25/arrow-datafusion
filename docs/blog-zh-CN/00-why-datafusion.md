# 00 为什么需要 DataFusion：现代数据引擎的“乐高底座”与架构全景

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
