# 03. 物理计划、异步流与分区调度机制

## 背景与直觉：逻辑正确还不够，多核并行怎么不乱套？

逻辑计划只告诉你“先扫表，再按 `dept` 分组求 `SUM(salary)`，最后按 `SUM(salary)` 倒序排列”。但到了真正要在 16 核机器上并发执行的物理层，立刻会冒出两个棘手问题：

1. **数据分布问题（Distribution）**：假设底层有 16 个 Parquet 文件，16 个 CPU 核心各自并行扫一个文件。如果直接做 `GROUP BY dept`，同一个部门的员工可能分散在 16 个不同分区里，结果就会算出 16 条重复的部门记录！必须有人把相同 `dept` 的行“路由（Shuffle）”到同一个分区，或者先把每个分区局部聚合，再汇总到一起。
2. **数据有序性问题（Ordering）**：假设上层有一个归并算子或窗口函数要求输入数据必须按 `ts ASC` 排好序，但上游经过了多线程并发扫描或乱序重分区，顺序已经打乱了。谁来检查顺序有没有丢？如果底层 Parquet 文件本身就已经按 `ts` 排好序了，又怎么避免画蛇添足再排一次？

DataFusion 给出的答案是一套极其清晰的**“契约声明 + 自动补齐”架构**：

- 每个物理算子（`ExecutionPlan`）都必须通过 `properties()` 诚实声明自己**输出数据的属性**（有几个分区、按什么方式分区、满足哪些排序与等价关系）；
- 同时通过 `input_distribution_requirements()` 和 `required_input_ordering()` 声明自己**对输入数据的要求**；
- 物理优化器中的核心大管家 `EnsureRequirements` 会自底向上检查整棵物理树：只要子节点的输出属性**不满足**父节点的输入要求，它就自动在两者之间插入 `RepartitionExec`、`CoalescePartitionsExec`、`SortExec` 或 `SortPreservingMergeExec`；如果已经满足，则一个多余算子都不加！

---

## `ExecutionPlan` Trait：物理算子的统一契约

打开 `datafusion/physical-plan/src/execution_plan.rs:155-282, 760-764`，看看物理算子的核心接口长什么样：

```rust
// datafusion/physical-plan/src/execution_plan.rs:155-281, 760-764 (节选核心方法)
pub trait ExecutionPlan: Any + Debug + DisplayAs + Send + Sync {
    /// 算子短名称，如 "DataSourceExec"、"HashJoinExec"
    fn name(&self) -> &str;

    /// 返回输出数据的物理属性缓存（Schema、Partitioning、EquivalenceProperties、
    /// 有界/无界模式 Boundedness、并发协作属性等）
    fn properties(&self) -> &Arc<PlanProperties>;

    /// 声明对每个子节点的数据分布要求（替代旧版 required_input_distribution）
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        // 默认对每个子节点无特殊要求（UnspecifiedDistribution）
        ...
    }

    /// 声明对每个子节点的分区内局部排序要求（None 表示无序即可）
    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![None; self.children().len()]
    }

    /// 真正触发执行：为指定分区号返回一个异步 RecordBatch 流
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream>;
}
```

这里有三个 Rust 工程设计亮点值得细品：

- **`Send + Sync` 约束**：整棵 `ExecutionPlan` 树被 `Arc<dyn ExecutionPlan>` 包裹，会被多个 Tokio Worker 线程同时访问（每个线程调用不同 `partition` 号的 `execute`），因此算子本身必须是线程安全的。
- **不可变节点 + 缓存 `Arc<PlanProperties>`**：计算等价属性和分区信息开销不小，每个算子在构造时把 `PlanProperties` 一次性算好缓存在 `Arc` 里，优化器查询 `properties()` 几乎是零开销。
- **真正的计算状态放在 `Stream` 里**：`ExecutionPlan` 自身只是“蓝图”，每次调用 `execute(partition, ctx)` 才会为该分区实例化一个独立的流状态机（实现 `RecordBatchStream`），从而天然支持并发拉取和重复执行。

---

## `Partitioning` 与 `Distribution`：描述数据长什么样 vs 想要什么样

DataFusion 刻意区分了两个容易混淆的概念，源码位于 `datafusion/physical-expr/src/partitioning.rs:113-123`（以及 `:1151` 的 `Distribution`）：

```rust
// datafusion/physical-expr/src/partitioning.rs:113-123
#[derive(Debug, Clone)]
pub enum Partitioning {
    /// 按批次轮询分发到 N 个分区（不拆批，开销极低，用于均衡负载）
    RoundRobinBatch(usize),
    /// 按指定表达式列表计算哈希值，将相同 Key 的行路由到同一分区
    Hash(Vec<Arc<dyn PhysicalExpr>>, usize),
    /// 按有序切分点（SplitPoint）进行范围分区
    Range(RangePartitioning),
    /// 已知分区数量为 N，但内部数据分布规律未知（例如刚扫完 N 个普通文件）
    UnknownPartitioning(usize),
}
```

两者的分工非常清晰：

- **`Partitioning`（实际现状）**：挂在 `PlanProperties` 上，描述“我这个算子**实际产出**的数据是如何分区的”。
- **`Distribution`（输入需求）**：由 `input_distribution_requirements()` 返回，描述“我这个算子**要求输入**满足什么分布”，主要包括三类：
  - `UnspecifiedDistribution`：无所谓，上游来几个分区我就开几个分区并发算（例如 `FilterExec`、`ProjectionExec`）。
  - `SinglePartition`：必须把所有数据汇集到 1 个分区里才能算（例如全局 `LIMIT`、`Final` 聚合、`CollectLeft` 的左表建表端）。
  - `HashPartitioned(Vec<Arc<dyn PhysicalExpr>>)`：要求相同 Key 的行必须落在同一个分区（例如 `FinalPartitioned` 聚合、分区模式的 `HashJoinExec`）。

---

## 三大核心数据搬运算子（Exchange Operators）

当现状（`Partitioning`）满足不了需求（`Distribution` / `Ordering`）时，DataFusion 靠下面三个“搬运工”算子来搭桥。

### 1. `RepartitionExec`：M 对 N 并发重分区枢纽

- **源码位置**：`datafusion/physical-plan/src/repartition/mod.rs:1590-1606`
- **工作机制**：它是单机多核版的 Shuffle。假设上游有 M 个输入分区，下游需要 N 个输出分区。第一次有下游分区调用 `execute()` 时，`RepartitionExec` 会在后台为每个输入分区启动一个 Tokio 异步任务（`SpawnedTask`），不断拉取上游 `RecordBatch`，按 `RoundRobinBatch`（直接把整个 `RecordBatch` 丢进轮询的某个通道）或 `Hash`（按行计算哈希值，拆分成最多 N 个子批次）发往 N 个有界异步通道（Bounded Channel）。
- **背压（Backpressure）**：因为通道是有界的，如果下游某个分区消费慢了，通道满后上游发送任务会自动 `.await` 暂停，避免内存无限堆积导致 OOM。
- **保序模式**：结构体里有一个 `preserve_order: bool` 字段。设为 `true` 时（显示为 `SortPreservingRepartitionExec`），它会维持有序流语义，保证发往每个输出通道的数据依然保持原有顺序。

```rust
// datafusion/physical-plan/src/repartition/mod.rs:1590-1606
#[derive(Debug, Clone)]
pub struct RepartitionExec {
    /// 上游输入物理计划
    input: Arc<dyn ExecutionPlan>,
    /// 延迟初始化的内部通道状态：在父节点首次调用 execute() 时启动后台分发任务
    state: Arc<Mutex<RepartitionExecState>>,
    /// 执行指标（fetch_time / repartition_time / send_time）
    metrics: ExecutionPlanMetricsSet,
    /// 为 true 时等价于 SortPreservingRepartitionExec，保持输入有序性
    preserve_order: bool,
    /// 缓存的输出物理属性
    cache: Arc<PlanProperties>,
    /// 可选的输出合批大小覆盖值
    batch_size: Option<usize>,
}
```

### 2. `CoalescePartitionsExec`：N 合 1 乱序汇聚

- **源码位置**：`datafusion/physical-plan/src/coalesce_partitions.rs:39-47`
- **工作机制**：当上游有 N 个分区，而下游需要 `SinglePartition` 且**不在乎行顺序**时，插入 `CoalescePartitionsExec`。它会并发拉取全部 N 个上游分区流，谁先吐出一个 `RecordBatch` 就立刻交给下游，**完全不做数据拷贝或合并排序**，开销极低。正因如此，它的 `compute_properties` 会显式清空上游的排序属性（因为多路并发到达的批次顺序是不确定的）。

### 3. `SortPreservingMergeExec`：N 合 1 有序多路归并

- **源码位置**：`datafusion/physical-plan/src/sorts/sort_preserving_merge.rs:77-92`
- **工作机制**：当上游 N 个分区**各自内部已经排好序**，而下游需要 `SinglePartition` 且**保持全局有序**时（例如并行排序后的全局 `ORDER BY ... LIMIT 100`），就会用到 `SortPreservingMergeExec`。
- **底层算法**：它内部使用一棵 **败者树（Loser Tree）** 做 K 路流式归并，每次只需 O(log K) 次比较就能选出全局最小行，并且支持 `fetch: Option<usize>`——一旦吐够了 `LIMIT` 行数，立刻停止拉取上游所有分区，直接短路结束！

---

## 物理优化器与 `EnsureRequirements` 的演进

来看看 `PhysicalOptimizer::new()`（`datafusion/physical-optimizer/src/optimizer.rs:225-275`）中几个关键规则的协作顺序：

1. `OutputRequirements`：锁定顶层查询最终需要的排序/单分区要求，防止中间优化把它弄丢。
2. `AggregateStatistics`：如果查询是 `SELECT COUNT(*) FROM parquet_table` 这种纯元数据可解的聚合，直接从统计信息里读出常量结果，连表都不扫！
3. `JoinSelection`：把 `HashJoinExec` 的 `PartitionMode::Auto` 拍板定案——如果某侧统计行数/字节数很小，就选 `CollectLeft`（把小表广播到内存建一份共享哈希表，大表完全不用重分区）；否则选 `Partitioned`（两侧按 Join Key 做哈希重分区）。
4. `FilterPushdown`：将物理过滤条件继续向下推入 `DataSourceExec`（包括 Parquet 的动态过滤和行级过滤）。
5. **`EnsureRequirements`**：统一搞定所有分布与排序约束！

> **架构演进亮点（DataFusion 57 新变化）**：
> 在早期版本的 DataFusion 中，分布和排序是由两条独立规则先后执行的：先跑 `EnforceDistribution`，再跑 `EnforceSorting`。但社区在 issue #21973 中发现了一个棘手的**非幂等性问题**：`EnforceSorting` 中的排序下推（`pushdown_sorts`）可能会破坏前面 `EnforceDistribution` 刚刚建立好的分区不变量！
> 因此在当前源码中（`datafusion/physical-optimizer/src/ensure_requirements/mod.rs:18-20, 164-245`），两条规则被合并为一个单一、幂等的 `EnsureRequirements` 规则，按严谨的四个阶段执行：

```rust
// datafusion/physical-optimizer/src/ensure_requirements/mod.rs:164-245 (核心流程节选)
#[derive(Default, Debug)]
pub struct EnsureRequirements {}

// 在 optimize_with_context 中严格按四阶段推进：
// Phase 0 (自顶向下): 将 InterleaveExec 归一化回 UnionExec，并兜底解析残留的 Auto Join 模式
// Phase 1 (自顶向下): 调整多列 Join Key 的顺序（join key reordering），尽量复用上游已有的 Hash 分区，减少重分区
// Phase 2 (自底向上):
//   - Step 2a: ensure_distribution_with_stats（原 EnforceDistribution 核心），按子节点输出与父节点需求插入 RepartitionExec / CoalescePartitionsExec
//   - Step 2b: ensure_sorting（原 EnforceSorting 核心），在分布已固定的计划上检查排序需求，插入或消除冗余 SortExec
// Phase 3 (优化收尾):
//   - 3a: parallelize_sorts：把 "CoalescePartitions -> 单线程 Sort" 改写为 "多核并行局部 Sort -> SortPreservingMerge"，充分利用多核！
//   - 3b: replace_with_partial_sort：如果输入已经按前缀列有序（如已按 a 排好序，查询要 ORDER BY a, b），用更轻量的 PartialSortExec 替代全量排序
```

注意 Phase 3a 的 `parallelize_sorts` 非常经典：如果直接把 16 个分区先合并成 1 个分区再单线程排序，另外 15 个核都在干等；`parallelize_sorts` 自动把它改写成“16 个核各自并行排好自己那 1/16 的数据，最后用 `SortPreservingMergeExec` 流式归并”，把排序吞吐直接拉高数倍。

---

## 小结：三大搬运算子与约束对照表

| 算子名称 | 输入 -> 输出分区数 | 是否保序 | 典型触发场景 |
| :--- | :--- | :--- | :--- |
| `RepartitionExec` | M -> N | `preserve_order=false` 乱序；`true` 保序 | 提高并行度（RoundRobin）或按 Key 对齐（Hash Join / 分区聚合） |
| `CoalescePartitionsExec` | N -> 1 | 否（清空排序属性） | 下游需要 `SinglePartition` 且不在乎顺序（如 `CollectLeft`、`Final` 聚合） |
| `SortPreservingMergeExec` | N -> 1 | 是（K 路败者树归并） | 多核并行局部排序后需要全局有序输出（如 `ORDER BY ... LIMIT`） |

理顺了数据如何在多核和异步流之间流转，下一篇 [04-vectorized-operators-hash-join-and-aggregation.md](04-vectorized-operators-hash-join-and-aggregation.md) 我们将钻进三大最吃 CPU 和内存的重型算子内部：`HashJoinExec`、`AggregateExec` 和 `SortExec`。
