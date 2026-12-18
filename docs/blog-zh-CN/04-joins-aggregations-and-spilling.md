# 04 Hash Join、分组聚合、外部排序与内存溢写：如何在有限内存下安全跑完大表查询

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
