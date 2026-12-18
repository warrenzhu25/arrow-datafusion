# 06 生产调优、排障实战与深度 FAQ：容量算账、EXPLAIN ANALYZE 与架构十问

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
