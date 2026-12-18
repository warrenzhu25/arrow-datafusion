# 术语表：查询引擎、优化器、向量化执行与 DataFusion 核心术语速查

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
