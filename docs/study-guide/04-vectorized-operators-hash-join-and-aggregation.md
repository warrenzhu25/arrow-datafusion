# 04. 核心向量化算子剖析：Hash Join、聚合与外部排序

## 背景与直觉：为什么说这三个算子决定了 OLAP 引擎的性能上限？

如果把查询引擎里的算子按资源消耗分类，`FilterExec` 和 `ProjectionExec` 属于“流水线过路算子”——来一批数据、算完立刻吐出去，几乎不占额外内存；而真正吃满 CPU 缓存、决定查询会不会 OOM 的，是三大**有状态（Stateful）重型算子**：

1. **Hash Join（`HashJoinExec`）**：必须先把一侧（Build 端，通常是小表）全部读进内存建好哈希表，再流式扫描另一侧（Probe 端，通常是大表）去查表匹配。
2. **Hash Aggregation（`AggregateExec`）**：按 `GROUP BY` 键维护海量分组的累加状态（例如 `SUM`、`COUNT`、`AVG`），在高基数分组下内存压力巨大。
3. **External Sort（`SortExec`）**：排序是典型的阻塞算子（Blocking Operator），在看到最后一行输入之前，连第一行最小结果都吐不出来；一旦数据量超过内存上限，必须切分成多个有序段刷到磁盘再归并。

这一篇我们直接钻进这三大算子的源码内部，看看 DataFusion 如何结合 Apache Arrow 列式内存、紧凑哈希表与动态过滤技术，把单机多核性能榨干。

---

## 一、`HashJoinExec`：Build/Probe 架构、紧凑哈希表与动态过滤下推

### 1. Build 与 Probe 的双阶段数据流

在 DataFusion 中，`HashJoinExec` 约定**左表（`left`）始终是 Build 端，右表（`right`）始终是 Probe 端**（如果原 SQL 里左表更大，物理优化器 `JoinSelection` 会自动交换左右表，同时把 `LeftJoin` 翻转为 `RightJoin`）。

它支持两种核心并行模式（`PartitionMode`）：

- **`CollectLeft`（广播模式）**：左表被汇聚成单分区，只建**一份**哈希表，通过 `Arc<OnceAsync<JoinLeftData>>` 在所有右表探测分区间共享！无论右表有 16 个还是 64 个分区，第一个启动的分区负责触发左表建表，其余分区 `.await` 同一个 `OnceAsync` 句柄，建好后全部并行无锁只读探测。
- **`Partitioned`（分区并行模式）**：当左右表都很大时，`EnsureRequirements` 会在两侧插入按 Join Key 哈希重分区的 `RepartitionExec`，第 `i` 号分区只建左表第 `i` 分区的哈希表，并探测右表第 `i` 分区，彼此完全隔离、线性扩展。

打开 `datafusion/physical-plan/src/joins/hash_join/exec.rs:892-930`：

```rust
// datafusion/physical-plan/src/joins/hash_join/exec.rs:892-930 (核心字段节选)
pub struct HashJoinExec {
    /// 左表（Build 端）：先被完全消费并构建哈希表
    pub left: Arc<dyn ExecutionPlan>,
    /// 右表（Probe 端）：流式拉取每个 RecordBatch 去探测左表哈希表
    pub right: Arc<dyn ExecutionPlan>,
    /// 等值连接条件列表：(左表列表达式, 右表列表达式)
    pub on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
    /// 非等值附加过滤条件（如 ON a.id = b.id AND a.ts < b.ts）
    pub filter: Option<JoinFilter>,
    /// 连接类型（Inner / Left / Right / Full / LeftSemi / LeftAnti / LeftMark 等）
    pub join_type: JoinType,
    /// CollectLeft 模式下跨所有输出分区共享的左表建表异步句柄
    /// 保证左表只会被消费和建表一次，所有 Probe 分区共享同一份只读哈希表
    left_fut: Arc<OnceAsync<JoinLeftData>>,
    /// 哈希随机种子（固定种子以支持序列化和确定性哈希）
    random_state: SeededRandomState,
    /// 分区模式：CollectLeft / Partitioned / Auto
    pub mode: PartitionMode,
    /// 输出列投影索引（提前裁剪不需要输出的连接列，避免多余数据拷贝）
    pub projection: Option<ProjectionRef>,
    /// NULL 相等语义（普通 SQL 中 NULL != NULL，IS NOT DISTINCT FROM 时 NULL == NULL）
    pub null_equality: NullEquality,
}
```

### 2. 紧凑哈希表：`JoinHashMapU32` 与 `JoinHashMapU64`

为什么 DataFusion 不直接用标准库的 `HashMap<Key, Vec<usize>>`？
原因很现实：在千万行 Build 端上，为每个 Key 分配一个堆上的 `Vec<usize>` 会产生海量的微小堆分配和指针间接跳转，CPU Cache Miss 会把性能拖垮。

DataFusion 在 `datafusion/physical-plan/src/joins/join_hash_map.rs:118-164` 设计了一套极其紧凑的**开放寻址 + 扁平链式数组**结构（`JoinHashMapU32` 用于 40 亿行以内，`JoinHashMapU64` 用于超大规模场景）：

```rust
// datafusion/physical-plan/src/joins/join_hash_map.rs:157-164
pub struct JoinHashMapU32 {
    // 底层使用 hashbrown 的 RawTable/HashTable（SIMD 探测），
    // 存储 (64位哈希值, 该哈希值对应的最后一条 Build 端行号 + 1)
    map: HashTable<(u64, u32)>,
    // 扁平化的单向链表数组！next[row_idx] 指向同一哈希桶里的上一条行号（0 表示链尾）
    // 彻底消除了每个 Key 一个堆上 Vec 的内存碎片开销
    next: Vec<u32>,
    // 快速路径标记：如果所有 Key 都是唯一的（没有任何哈希冲突链），
    // Probe 时直接 O(1) 命中，完全不用走链表循环！
    chained: bool,
}
```

Probe 阶段的过程非常向量化：

1. 对当前右表 `RecordBatch` 的所有 Join Key 列一次性批量算出一个 `Vec<u64>` 哈希值数组（`create_hashes`）；
2. 批量调用 `get_matched_indices_with_limit_offset`，跳过含 NULL 的键（普通等值连接下 NULL 绝不匹配），产出成对的 `(left_indices, right_indices)` 匹配行号向量；
3. 对哈希命中的候选行做真正的键值相等性复核（防止 64 位哈希碰撞），再应用非等值 `JoinFilter`；
4. 最后调用 Arrow 的 `take` 内核按索引向量一次性拼出输出 `RecordBatch`。

### 3. 动态过滤下推（Dynamic Filter Pushdown）

这是现代分析引擎（Trino / DuckDB / DataFusion）的一项杀手级优化：在 `HashJoinExec` 消费完左表（小表）并建好哈希表的那一瞬间，引擎已经精确知道了左表所有 Join Key 的**最小值、最大值（Bounds），甚至当基数很小时直接知道完整的 `IN (...)` 值集合**！

在 `datafusion/physical-plan/src/joins/hash_join/exec.rs:553-556` 可以看到 `dynamic_filter` 字段：当 Build 端完成后，`HashJoinExec` 会把计算出的动态边界/集合写入共享的 `DynamicFilterPhysicalExpr`，这个表达式早已被物理优化器提前“埋伏”在了右表（大表）的 `ParquetSource` 扫描器里！于是右表在扫描 Parquet 时，可以直接利用左表刚算出来的 Min/Max 跳过 90% 以上的 Row Group 和数据页，大幅减少 I/O 和 Probe 计算量。

---

## 二、`AggregateExec`：两阶段聚合、流式状态机与 `GroupValues`

### 1. 为什么要做两阶段聚合（`Partial` -> `FinalPartitioned`）？

想象一个 10 亿行的订单表做 `SELECT region, SUM(amount) FROM orders GROUP BY region`（假设只有 50 个地区）。如果直接把 10 亿行按 `region` 做哈希重分区，意味着 10 亿行都要跨核拆分、拷贝、走 Channel；而如果先在每个扫描分区内部做一次**局部聚合（`Partial`）**，每个分区瞬间就把几千万行压缩成 50 行中间状态，然后再按 `region` 重分区做**最终聚合（`FinalPartitioned`）**，跨核搬运的数据量直接缩小了百万倍！

在 `datafusion/physical-plan/src/aggregates/mod.rs:297-345` 中，`AggregateMode` 完整定义了五种聚合模式：

| `AggregateMode` | 输入分区要求 | 职责与典型场景 |
| :--- | :--- | :--- |
| `Partial` | 任意分区（并行） | 第一阶段：将原始输入行压缩为中间聚合状态（如 `AVG` 的 `sum` + `count`） |
| `Final` | `SinglePartition` | 第二阶段（单分区）：合并来自多个 `Partial` 的状态，输出最终结果 |
| `FinalPartitioned` | `HashPartitioned(group_by)` | 第二阶段（多分区并行）：按分组键重分区后，各分区并行合并状态输出最终结果 |
| `Single` | `SinglePartition` | 单阶段（单分区）：当输入本就只有 1 个分区时，由 `CombinePartialFinalAggregate` 合并而成 |
| `SinglePartitioned` | `HashPartitioned(group_by)` | 单阶段（多分区）：当输入本身已按分组键分区时，省去 `Partial` 直接一步算完 |

### 2. `PartialHashAggregateStream` 与 `FinalHashAggregateStream`

早期 DataFusion 用一个庞大的 `GroupedHashAggregateStream` 塞进所有模式；在当前版本（`datafusion/physical-plan/src/aggregates/hash_stream.rs:126-187`）中，它被清晰地拆分成了 **`PartialHashAggregateStream`** 和 **`FinalHashAggregateStream`**，底层共同复用 `AggregateHashTable`：

```rust
// datafusion/physical-plan/src/aggregates/hash_stream.rs:126-187 (核心字段节选)
pub(crate) struct PartialHashAggregateStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    reservation: MemoryReservation,                 // 向 MemoryPool 申请的内存配额
    early_emit_count: metrics::Count,               // 内存紧张时提前向下游刷出中间状态的次数
    skip_aggregation_probe: Option<SkipAggregationProbe>, // 探测到高基数（压缩比差）时自动跳过 Partial 聚合！
    hash_table: Option<AggregateHashTable<PartialMarker>>,
}

pub(crate) struct FinalHashAggregateStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    hash_table: Option<AggregateHashTable<FinalMarker>>,
    /// 内存不足时，将当前哈希表按 Group Key 排序后溢写到磁盘的上下文
    spill_context: Option<Box<AggregateSpill>>,
}
```

注意这两个非常聪明的自适应机制：

- **`Partial` 阶段的“内存压力早吐”与“跳过聚合”**：`Partial` 聚合根本不需要写磁盘！内存不够时，只要把当前哈希表里攒好的中间状态直接 `emit` 给下游 `Final` 阶段，清空哈希表继续算就行。更绝的是 `SkipAggregationProbe`——如果它发现输入 100 万行竟然产出 95 万个不同分组（比如按 `user_uuid` 分组，局部聚合几乎没有压缩效果），它会自动切换到“跳过聚合”直通模式，省掉白做一遍哈希表插入的 CPU 开销！
- **`Final` 阶段的有序 Spill**：`Final` 阶段不能随便吐出未完成的结果，所以当内存触及上限时，它会把当前内存里的所有分组按 Group Key 排序，写成一个有序临时文件（Spill File）并清空内存；等所有输入消费完后，对所有 Spill 文件做一次 `SortPreservingMerge`，再喂给 `ClusteredFinalAggregateStream` 流式合并输出，从而在严格有界内存下完成超大规模聚合！

### 3. `GroupValues`：把分组键映射成连续整数 `group_id`

在哈希聚合里，每个不同的 `GROUP BY` 组合都会被分配一个从 `0` 开始连续递增的整数 `group_id: usize`（`0, 1, 2, ...`）。这样做的好处是，后面的每个聚合累加器（`GroupsAccumulator`）只需要维护一个扁平的 `Vec<i64>` 或 `Vec<f64>`，第 `g` 个分组的累加值直接就是 `values[g]`，完全没有指针跳转，速度极快！

负责把输入批次的列值映射成 `group_id` 的核心 Trait 是 `GroupValues`（`datafusion/physical-plan/src/aggregates/group_values/mod.rs:79-145`）：

```rust
// datafusion/physical-plan/src/aggregates/group_values/mod.rs:79-121 (节选)
pub trait GroupValues: Send {
    /// 核心热路径：为输入批次 cols 的每一行计算或分配连续的 group_id，写入 groups 向量
    fn intern(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()>;

    /// 当前存储的所有分组键占用的内存字节数（用于 MemoryReservation 记账）
    fn size(&self) -> usize;

    /// 当前已发现的不同分组总数
    fn len(&self) -> usize;

    /// 将存储的分组键转换为 Arrow Array 列表输出（支持全量 EmitTo::All 或部分 EmitTo::First(n)）
    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>>;
}
```

DataFusion 为 `GroupValues` 提供了多层特化实现（在 `new_group_values` 中自动选择）：

- **单列原生整数/浮点/字节类型**（`single_group_by/`）：直接用原生类型或紧凑字节缓冲区做哈希表，无需行编码转换，速度最快；
- **多列固定宽度或变长组合**（`multi_group_by/`）：使用列式特化分组存储；
- **通用兜底实现**（`GroupValuesRows`）：使用 `arrow-row` 的可比较字节行编码（Row Format），支持任意复杂类型组合（Struct/List/Decimal 等）。

---

## 三、`SortExec` 与 `ExternalSorter`：内存排序、TopK 与外部归并

打开 `datafusion/physical-plan/src/sorts/sort.rs:250-315, 1432-1469`，`SortExec` 在执行时会根据查询特征自动选择两条截然不同的执行路径：

1. **带 `LIMIT`（`fetch: Some(k)`）的 TopK 快速路径**：如果 SQL 是 `ORDER BY score DESC LIMIT 100`，完全没必要把 1 亿行全排一遍！`SortExec` 会启用专用的 **TopK 堆算子**（只维护一个大小为 `k` 的优先队列），空间复杂度从 O(N) 降到 O(K)，而且还会像 `HashJoinExec` 一样，通过 `TopKDynamicFilters` 把当前第 K 名的阈值实时下推给底层 Parquet 扫描器，越扫越快！
2. **全量排序路径（`ExternalSorter`）**：当没有 `LIMIT`（或 `k` 太大）时，由 `ExternalSorter` 接管：

```rust
// datafusion/physical-plan/src/sorts/sort.rs:250-308 (核心字段节选)
struct ExternalSorter {
    schema: SchemaRef,
    expr: LexOrdering,
    batch_size: usize,
    /// 如果内存中攒下的总字节数小于该阈值，直接合并成一个大 RecordBatch 原地排序；
    /// 否则对每个小批次分别排好序，最后用流式归并（SortPreservingMerge）合并
    sort_in_place_threshold_bytes: usize,
    /// 尚未排序的内存缓冲批次
    in_mem_batches: Vec<RecordBatch>,
    /// 已落盘的有序临时文件列表（采用 Arrow IPC 格式存储，零序列化格式转换）
    finished_spill_files: Vec<SortedSpillFile>,
    /// 给 in_mem_batches 记账的内存预留句柄
    reservation: MemoryReservation,
    /// 预先留出的一块归并工作区内存（sort_spill_reservation_bytes），
    /// 防止内存满到 100% 时连“执行排序落盘本身”都申请不到内存而死锁！
    merge_reservation: MemoryReservation,
    merge_pool: Arc<MergeMemoryPool>,
}
```

看看它的落盘触发逻辑（`sort_and_spill_in_mem_batches`，`datafusion/physical-plan/src/sorts/sort.rs:593-645`）：

1. 每拉取到一个新的上游 `RecordBatch`，先向 `self.reservation.try_grow(batch_size)` 申请内存配额；
2. 如果配额足够，直接塞进 `in_mem_batches`；
3. 一旦 `try_grow` 返回内存不足错误，立刻触发 `sort_and_spill_in_mem_batches()`：
   - 释放预先留好的 `merge_reservation` 给排序归并过程作为安全垫；
   - 将当前内存里的所有 `in_mem_batches` 排成一个全局有序流 `sorted_stream`；
   - 逐批写成 Arrow IPC 格式的有序临时文件，追加到 `finished_spill_files`，同时清空 `in_mem_batches` 归还内存；
4. 等上游所有数据都读完后，如果产生过 Spill 文件，就把所有磁盘有序文件 + 残留的内存有序批次，一起交给多路归并流（必要时支持多级归并 `multi_level_merge.rs`，避免同时打开过多文件爆内存），源源不断吐出全局有序的 `RecordBatch`。

---

## 小结：三大重型算子的核心设计共性

| 算子 | 核心数据结构 | 内存超限应对策略 | 进阶加速手段 |
| :--- | :--- | :--- | :--- |
| `HashJoinExec` | `JoinHashMapU32/U64`（`HashTable` + 扁平 `next` 链表） | `CollectLeft` 共享一份表；`Partitioned` 切分降单核峰值 | `DynamicFilter` 将 Build 端键边界下推到 Probe 端扫描 |
| `AggregateExec` | `AggregateHashTable` + `GroupValues`（连续 `group_id`）+ `GroupsAccumulator` | `Partial` 提前 `emit` 释放内存；`Final` 按 Key 排序 Spill 到磁盘再流式归并 | `SkipAggregationProbe` 高基数自动跳过 `Partial` 聚合 |
| `SortExec` | `ExternalSorter` + `SortPreservingMerge`（败者树） | 预留 `merge_reservation` 工作区，触发 `sort_and_spill_in_mem_batches` 写 Arrow IPC 文件 | `LIMIT` 走 O(K) 堆 TopK 并动态下推阈值过滤 |

在上面三大算子的源码里，我们反复看到了两个名字：**`MemoryReservation`** 和 **Parquet 下推裁剪**。下一篇 [05-memory-pool-spilling-and-parquet-scan.md](05-memory-pool-spilling-and-parquet-scan.md) 我们将专门拆解 DataFusion 的内存治理体系与 Parquet 多级裁剪黑科技。
