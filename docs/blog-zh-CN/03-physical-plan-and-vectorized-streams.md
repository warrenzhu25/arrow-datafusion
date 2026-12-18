# 03 物理执行与异步流式管线：RecordBatch 流水线、等价属性与多核分区调度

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
