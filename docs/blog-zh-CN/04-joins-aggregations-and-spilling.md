# 04 Hash Join、分组聚合与内存溢写：如何在有限内存下安全跑完大表查询不 OOM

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
