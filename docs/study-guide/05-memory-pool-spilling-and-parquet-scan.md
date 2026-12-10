# 05. 内存池治理、磁盘溢写与 Parquet 多级裁剪

## 背景与直觉：防 OOM 的两道防线——“少读数据”与“管住内存”

在生产环境跑 OLAP 查询，最怕遇到两件事：一是把 100 GB 的 Parquet 文件全量扫进内存，I/O 等到天荒地老；二是几个并发查询同时跑 Sort 和 Hash Aggregation，直接把容器内存撑爆，被操作系统 OOM Killer 无情杀掉。

DataFusion 从一头一尾两道防线解决这两个痛点：

1. **内存治理防线（`MemoryPool` + `MemoryReservation` + Spill）**：所有会攒内存的重型算子在分配大块内存前，必须先向全局 `MemoryPool` “打报告”申请额度。额度不够时，不能溢写的算子会优雅返回 `ResourcesExhausted` 错误而不是拖垮整个进程；支持溢写的算子（如 `SortExec`、`FinalHashAggregateStream`）则会捕获额度不足信号，主动把内存数据刷到磁盘释放空间，再继续运行。
2. **存储裁剪防线（`DataSourceExec` + `ParquetSource` + `PruningPredicate`）**：与其等数据读进内存再费劲过滤，不如利用 Parquet 文件天然自带的元数据，沿着 **文件级 -> Row Group 统计信息级 -> Bloom Filter 级 -> Page Index 页级 -> 延迟物化行级** 五层漏斗层层裁剪，把 99% 无关数据直接挡在磁盘外面！

---

## 一、`MemoryPool` 与 `MemoryReservation`：协作式内存记账体系

首先需要建立一个关键认知：**DataFusion 的 `MemoryPool` 并不是替换系统的 `malloc`/`jemalloc` 分配器，而是一套轻量级的“协作式内存记账（Cooperative Accounting）”机制**。

为什么这么设计？因为拦截全局分配器很难区分“这块内存属于哪个查询的哪个算子”，而且没法把“内存不足”精准路由回某个具体算子让它触发 Spill。DataFusion 的做法是：

- 每个重型算子（例如某一个分区的 `ExternalSorter`）创建一个 `MemoryConsumer`，声明自己叫什么名字、是否支持落盘（`can_spill: bool`）；
- 通过 `consumer.register(&pool)` 拿到一个 **`MemoryReservation`** 凭证；
- 每次准备缓存新批次或扩容哈希表前，先调用 `reservation.try_grow(bytes)`；
- 利用 Rust 的 **RAII（Drop Trait）** 特性，当算子结束或提前出错退出时，`MemoryReservation` 被自动 `drop`，其占用的字节数保证 100% 归还给 `MemoryPool`，绝不会出现内存记账泄漏！

打开 `datafusion/execution/src/memory_pool/mod.rs:182-226, 373-397`：

```rust
// datafusion/execution/src/memory_pool/mod.rs:182-226 (节选)
pub trait MemoryPool: Any + Send + Sync + std::fmt::Debug + Display {
    /// 池名称（如 "greedy"、"fair"）
    fn name(&self) -> &str;
    /// 注册/注销消费者（FairSpillPool 靠这两个回调实时统计可溢写消费者数量）
    fn register(&self, _consumer: &MemoryConsumer) {}
    fn unregister(&self, _consumer: &MemoryConsumer) {}
    /// 不可失败的增长（用于数据已经落入内存、只做补记账的场景）
    fn grow(&self, reservation: &MemoryReservation, additional: usize);
    /// 释放额度
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize);
    /// 核心接口：尝试申请 additional 字节；超限时返回 Err(ResourcesExhausted) 且不修改已用计数
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()>;
    /// 当前池内已预留的总字节数
    fn reserved(&self) -> usize;
}

// datafusion/execution/src/memory_pool/mod.rs:373-397
#[derive(Debug)]
pub struct MemoryReservation {
    registration: Arc<SharedRegistration>,
    /// 用原子变量记录当前预留量，支持多线程无锁查询与更新
    size: atomic::AtomicUsize,
}
```

### 两种内置策略：`GreedyMemoryPool` vs `FairSpillPool`

DataFusion 在 `datafusion/execution/src/memory_pool/pool.rs` 提供了两种核心有界内存池（此外还有默认的 `UnboundedMemoryPool` 和监控包装器 `TrackConsumersPool`）：

1. **`GreedyMemoryPool`（贪婪池，`pool.rs:64-117`）**：
   - 底层只是一个 `AtomicUsize` 原子计数器，采用**先到先得（First-Come, First-Served）**策略，完全无锁，开销极低。
   - 只要 `used + additional <= pool_size` 就批准。
   - **隐患**：如果同一条查询里有两个并发的可溢写算子（或者两个并行排序分区），先跑起来的那个可能一口气吃光 99% 的内存，导致后启动的那个连最小工作内存都拿不到，直接报错或频繁小批落盘。

2. **`FairSpillPool`（公平溢写池，`pool.rs:155-260`）**：
   - 专门为“多算子并发 Spill”场景设计！它内部把消费者分成两类：`unspillable`（不可溢写，先到先得）和 `spillable`（可溢写，按人头均分剩余可用内存）。
   - 核心计算公式非常直白（`datafusion/execution/src/memory_pool/pool.rs:223-245`）：

```rust
// datafusion/execution/src/memory_pool/pool.rs:223-245
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let mut state = self.state.lock();

        match reservation.registration.consumer.can_spill {
            true => {
                // 可溢写消费者能瓜分的总盘子 = 总内存 - 不可溢写消费者已占用的内存
                let spill_available = self.pool_size.saturating_sub(state.unspillable);

                // 每个可溢写消费者的个人上限 = 总盘子 / 当前注册的可溢写消费者个数
                let available = spill_available
                    .checked_div(state.num_spill)
                    .unwrap_or(spill_available);

                if reservation.size() + additional > available {
                    return Err(insufficient_capacity_err(
                        reservation,
                        additional,
                        available,
                        self,
                    ));
                }
                state.spillable += additional;
            }
            false => {
                // 不可溢写消费者直接看池内剩余总空闲内存
                ...
            }
        }
        Ok(())
    }
```

| 内存池类型 | 并发同步机制 | 适用场景 | 潜在权衡 |
| :--- | :--- | :--- | :--- |
| `UnboundedMemoryPool` | 无（不限制） | 开发测试或外部统一限流环境 | 无 OOM 保护 |
| `GreedyMemoryPool` | 无锁 `AtomicUsize` | 单重型算子、不易触发多路同时 Spill 的查询 | 多算子争抢时可能出现“饿死”现象 |
| `FairSpillPool` | `Mutex<FairSpillPoolState>` | 多核并行排序、复杂多阶段聚合等需要稳定 Spill 的生产负载 | 即使池里还有空闲，单个消费者超个人配额也会提前 Spill |

### Spill 机制汇总：算子如何借力 `DiskManager`？

当 `try_grow` 返回错误时，不同算子借助 `RuntimeEnv` 中的 `DiskManager` 和 `SpillManager` 执行落盘（写入格式统一为 **Arrow IPC Stream**，因为 IPC 与内存中的 Arrow `RecordBatch` 布局几乎一致，读写几乎零编解码开销）：

- **`ExternalSorter`（排序）**：预先保留一块 `merge_reservation`；溢写时把内存批次排成一个有序段写进临时文件，最后用多路归并读回。
- **`FinalHashAggregateStream`（最终聚合）**：溢写时把哈希表中的所有分组按 Group Key 排好序写成临时文件，最后通过 `SortPreservingMerge` + `ClusteredFinalAggregateStream` 流式归并出最终聚合结果。
- **`PartialHashAggregateStream`（局部聚合）**：根本不用写盘，直接提前把中间状态 `emit` 给下游 `Final` 算子并清空哈希表！

---

## 二、`DataSourceExec` 与 `ParquetSource`：现代化的文件扫描架构

在旧版 DataFusion 教程里，你可能经常看到 `ParquetExec`、`CsvExec`、`JsonExec` 各自实现一整套 `ExecutionPlan` 的写法。在现代 DataFusion（当前 57.0 源码）中，这些重复逻辑已经被优雅地统一为一个通用外壳 + 格式插件架构：

- **通用外壳：`DataSourceExec`**（`datafusion/datasource/src/source.rs:358-395`）：实现 `ExecutionPlan`，负责统一的计划属性缓存、跨分区共享状态、流式打开与指标管理；内部持有 `data_source: Arc<dyn DataSource>`（对文件类数据源通常是 `FileScanConfig`）。
- **格式内核：`ParquetSource`**（`datafusion/datasource-parquet/src/source.rs:285-326`）：实现 `FileSource` Trait，专门封装 Parquet 特有的下推谓词（`predicate`）、列投影（`projection`）、元数据提示（`metadata_size_hint`）、逆序扫描（`reverse_row_groups` / `reverse_rows`）以及对象存储读取器工厂。

---

## 三、Parquet 五级裁剪漏斗：`PruningPredicate` 如何跳过 99% 无关数据？

假设对象存储上有一个 10 GB 的 Parquet 文件，包含 100 个 Row Group，每个 Row Group 里每列又切成几十个 Data Page。现在执行一条查询：`SELECT user_id, amount FROM orders WHERE order_date = '2026-05-01' AND user_id = 42891`。

DataFusion 的 Parquet 读取器（`ParquetOpener` + `ParquetAccessPlan`）不会傻傻地从头解压到尾，而是沿着五级漏斗步步裁剪：

```text
原始查询谓词: order_date = '2026-05-01' AND user_id = 42891
   │
   ▼  第 1 级：分区目录与文件统计裁剪（FilePruner / ListingTable）
   │  跳过整个无关分区目录或文件
   ▼  第 2 级：Row Group 统计信息裁剪（RowGroupAccessPlanFilter::prune_by_statistics）
   │  读 Footer 中每个 Row Group 的 min/max/null_count，整块跳过不重叠的 Row Group
   ▼  第 3 级：Row Group Bloom Filter 裁剪（Parquet Opener 增量加载 / prune_by_bloom_filters）
   │  针对等值查询（user_id = 42891），即使落入 min..max 区间，只要布隆过滤器说“绝对不存在”，整块跳过！
   ▼  第 4 级：Page Index 页级裁剪（PagePruningAccessPlanFilter::prune_plan_with_page_index）
   │  读 ColumnIndex/OffsetIndex，只读取命中的 Data Page，生成精确的 RowSelection
   ▼  第 5 级：行级过滤与延迟物化（RowFilter / pushdown_filters）
      先只解码过滤列（order_date、user_id）算出布尔掩码，再按掩码只解码命中的行对应的其他投影列！
```

### 核心魔法：`PruningPredicate`（`datafusion/pruning/src/pruning_predicate.rs:365, 755`）

很多初学者会好奇：SQL 里的 `WHERE` 条件千变万化（`a > 10 AND (b = 5 OR c IS NULL)`），Parquet 只有每个块的 `min`、`max` 和 `null_count`，DataFusion 是怎么自动判断“某个 Row Group 绝对不可能满足该谓词”的？

答案就是 **`PruningPredicate`**！它会在编译期把用户写的任意布尔表达式自动改写成**关于 `min` / `max` / `null_count` 的区间逻辑表达式**：

- `a > 10` 自动改写为：`a_max > 10`（如果整块的最大值都 `<= 10`，那整块绝不可能有行满足 `a > 10`，直接安全跳过！）
- `a = 5` 自动改写为：`a_min <= 5 AND 5 <= a_max`
- `a IS NULL` 自动改写为：`a_null_count > 0`
- `a IS NOT NULL` 自动改写为：`a_null_count < row_count`
- 遇到无法分析的复杂 UDF 时，保守改写为 `true`（宁可不剪，绝不误剪，保证 100% 正确性）。

这种设计的好处在于：**裁剪判断本身也是一段标准的 Arrow 向量化表达式求值！** 哪怕一个 Parquet 文件有 1000 个 Row Group，`PruningPredicate::prune` 也能把 1000 个 Row Group 的 `min`/`max` 拼成一个 1000 行的 Arrow `RecordBatch`，一次性向量化算出一个长度为 1000 的 `Vec<bool>`，微秒级完成全部 Row Group 筛选！

### 源码直击：Row Group 统计裁剪、Bloom Filter 与 Page Index

1. **Row Group 统计信息裁剪**（`datafusion/datasource-parquet/src/row_group_filter.rs:323-337`）：

```rust
// datafusion/datasource-parquet/src/row_group_filter.rs:323-337
    /// 利用 Parquet Footer 中的统计信息与列比较序（ColumnOrder）裁剪 Row Group
    pub fn prune_by_statistics_with_metadata(
        &mut self,
        arrow_schema: &Schema,
        metadata: &ParquetMetaData,
        predicate: &PruningPredicate,
        metrics: &ParquetFileMetrics,
    ) {
        let parquet_schema = metadata.file_metadata().schema_descr();
        // 将逻辑上的 PruningPredicate 绑定到当前文件的实际 Parquet Schema（兼容 Schema 演化）
        let Some(predicate) = bind_to_file(predicate, arrow_schema, parquet_schema)
        else {
            metrics.predicate_evaluation_errors.add(1);
            return;
        };
        // 对每个 Row Group 评估统计谓词，不满足的在 self.access_plan 中标记为 skip(idx)
        self.prune_by_leaf_statistics(arrow_schema, metadata, &predicate, metrics);
    }
```

2. **Bloom Filter 裁剪**（`datafusion/datasource-parquet/src/row_group_filter.rs:498-545`）：
   - 当过滤条件是高基数列等值查询（如 `user_id = 42891` 或 `IN (...)`）时，`min/max` 区间往往非常宽，几乎剪不掉任何 Row Group。
   - 此时如果 Parquet 文件写有 Bloom Filter，DataFusion 会加载对应列的布隆过滤器并调用 `predicate.prune(stats)`。值得注意的是，在 DataFusion 57 中，Bloom Filter 已进一步优化为在 `ParquetOpener` 加载阶段**增量按需评估**（旧版一次性全量 `prune_by_bloom_filters` 已被标记为 deprecated），避免对没有写 Bloom Filter 的文件或已被统计信息证明全匹配的 Row Group 浪费 I/O 和 CPU。

3. **Page Index 页级裁剪**（`datafusion/datasource-parquet/src/page_filter.rs:227-265`）：

```rust
// datafusion/datasource-parquet/src/page_filter.rs:227-244
impl PagePruningAccessPlanFilter {
    /// 根据 Parquet 的 ColumnIndex / OffsetIndex（Page Index）进一步在 Row Group 内部跳过无关数据页
    pub fn prune_plan_with_page_index(
        &self,
        access_plan: ParquetAccessPlan,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        parquet_metadata: &ParquetMetaData,
        file_metrics: &ParquetFileMetrics,
    ) -> ParquetAccessPlan {
        // 复用同一套 PruningPredicate 机制评估每个 Data Page 的 min/max，
        // 为存活的 Row Group 生成精确的行范围选择（RowSelection），
        // 底层对象存储读取器据此只发起命中字节区间的 Range GET 请求！
        ...
    }
}
```

正是这五级裁剪漏斗加上 `RowSelection` 的字节范围合并请求，让 DataFusion 在直接查询 S3/GCS 上的 Parquet 湖仓数据时，依然能跑出接近本地数据库的延迟。

---

## 小结

- 内存防线靠 `MemoryPool` + RAII `MemoryReservation` 实现算子级精准记账，配合 `FairSpillPool` 和 Arrow IPC 格式落盘，保证多核重负载不 OOM。
- I/O 防线靠 `DataSourceExec` + `ParquetSource` + 统一的 `PruningPredicate` 区间改写引擎，实现从文件到 Row Group、Bloom Filter、Data Page 再到行级延迟物化的五级裁剪。

理解了 DataFusion 的内部机制后，最后一篇 [06-extensibility-tableprovider-udf-and-lessons.md](06-extensibility-tableprovider-udf-and-lessons.md) 将跳出内部细节，从架构师视角看工业界项目（Comet、Auron、GreptimeDB、OpenObserve、Iceberg）如何扩展 DataFusion，以及它与 DuckDB、Spark 的深度取舍。
