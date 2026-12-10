# 术语表：查询引擎与 Rust 异步核心概念速查

本术语表用大白话解释阅读 Apache DataFusion 源码时最高频出现的两类术语：**查询引擎架构术语**与 **Rust 并发/异步编程习语**。

---

## 一、查询引擎核心术语

### AST（Abstract Syntax Tree，抽象语法树）
SQL 文本经过词法/语法解析器（DataFusion 中为 `sqlparser-rs`）后生成的树状结构。它忠实记录了 SQL 语句的语法组成（如 `SELECT` 子句、`FROM` 表名、`WHERE` 条件），但尚未绑定表结构（Schema）和列类型。

### LogicalPlan（逻辑计划）与关系代数
表达“查询要算什么（What）”的树状中间表示（IR），节点对应投影（Projection）、过滤（Filter）、连接（Join）、聚合（Aggregate）等关系代数算子。它不关心底层文件格式、CPU 核数或哈希表实现。

### RBO（Rule-Based Optimizer，基于规则的优化器）与 Catalyst
按照一组预先编写好的语义等价变换规则（如谓词下推、常量折叠、列裁剪），反复重写逻辑计划树直到不再变化（不动点，Fixed Point）的优化器。Spark SQL 的 Catalyst 与 DataFusion 的 `Optimizer` 均属于这一范式。

### 谓词下推（Predicate Pushdown）与投影下推（Projection Pushdown）
- **谓词下推**：把 `WHERE` 过滤条件尽可能推向计划树底部（甚至推进 Parquet 扫描器），尽早丢弃无用行。
- **投影下推（列裁剪）**：把 `SELECT` 和过滤真正用到的列集合向下传递到底层扫描算子，让列式存储只读必要的列，跳过其余列。

### 子查询去相关（Subquery Decorrelation）
将 `EXISTS`、`IN`、标量子查询中引用外层表列的相关子查询，改写为 `LeftSemi` / `LeftAnti` / `Left` Hash Join 的优化技术，将复杂度从嵌套循环的 O(M * N) 降为近似线性 O(M + N)。

### Volcano 模型与 Pull-based 执行
经典的查询执行模型：每个算子像迭代器一样提供“拉取下一批数据”的接口，由最顶层算子驱动，自顶向下逐级向上游“拉（Pull）”数据。传统 Volcano 一次拉一行（Tuple-at-a-time），开销大；DataFusion 采用**向量化 Pull-based 异步流**，一次拉取一个包含数千行的 Arrow `RecordBatch`。

### 向量化执行（Vectorized Execution）与 Apache Arrow `RecordBatch`
以“列数组批次”而非“单行记录”为基本处理单元的执行方式。Apache Arrow 的 `RecordBatch` 将同一列的数据连续存放在内存中，极大提升 CPU 缓存命中率，并能充分利用现代 CPU 的 SIMD 指令集并行运算。

### 分区（Partitioning）与重分区（Repartition / Shuffle / Exchange）
- **Partitioning**：数据在多个并发执行通道之间的划分方式（如 `RoundRobinBatch` 轮询、`Hash` 按键哈希、`Range` 按范围切分）。
- **Repartition / Shuffle**：当上游数据的分布满足不了下游算子要求时（例如 Hash Join 要求相同 Join Key 在同一分区），按规则把数据重新路由分发的过程。在 DataFusion 中由 `RepartitionExec` 实现。

### Hash Join（Build 端与 Probe 端）
处理等值连接最常用的物理算法：
- **Build 端（DataFusion 中固定为左表）**：先被完整消费，按 Join Key 构建内存哈希表。
- **Probe 端（DataFusion 中固定为右表）**：流式读取每个批次，计算 Key 的哈希值去查左表哈希表，输出匹配行。

### 动态过滤下推（Dynamic Filter Pushdown）
运行时优化技术：当 `HashJoinExec` 建完左表哈希表（或 `SortExec` 的 TopK 堆更新了当前第 K 名阈值）后，把运行时学到的 Key 范围（Min/Max 或小集合 `IN`）动态同步给正在扫描右表的 Parquet 扫描器，帮助扫描器跳过大量不可能匹配的 Row Group 和 Data Page。

### 两阶段聚合（Partial / Final Aggregation）
面对多核/分布式分组聚合时，先在每个输入分区本地做一次**局部聚合（Partial）**压缩数据量，再按分组键哈希重分区，由**最终聚合（FinalPartitioned）**合并各分区的中间状态，大幅减少跨核搬运的数据量。

### Spill（磁盘溢写）与外部归并排序（External Merge Sort）
当有状态算子（排序、聚合等）所需内存超过 `MemoryPool` 限额时，将当前内存中的中间结果整理排序后临时写入磁盘（DataFusion 使用 Arrow IPC 格式），释放内存继续处理后续数据；最后再通过多路归并把所有磁盘临时文件合并输出。

### Parquet 多级裁剪（Row Group Statistics / Bloom Filter / Page Index）
Parquet 文件内置多层元数据：
- **Row Group Statistics**：每个行组每列的 `min`、`max`、`null_count`，用于区间过滤。
- **Bloom Filter**：极小空间概率数据结构，对等值查询可 100% 确认“某值绝对不存在于该行组”。
- **Page Index（ColumnIndex / OffsetIndex）**：行组内部更细粒度的数据页级别 `min`/`max` 与字节偏移，支持按页跳过无关数据。

---

## 二、Rust 并发与异步编程习语

### `Arc<T>`（Atomically Reference Counted）
线程安全的原子引用计数智能指针。在 DataFusion 中，`LogicalPlan` 子节点、`Arc<dyn ExecutionPlan>`、`SchemaRef`（即 `Arc<Schema>`）和 `ArrayRef` 都大量使用 `Arc`：克隆一个 `Arc` 只增加原子引用计数，不拷贝底层数据，既实现多核安全共享，又保证树重写时的零拷贝。

### `Send` 与 `Sync`
Rust 编译器用来静态保证线程安全的两个标记 Trait：
- **`Send`**：该类型的所有权可以安全地**移动**到另一个线程（例如一个 `RecordBatchStream` 可以被 Tokio 调度到不同工作线程上执行）。
- **`Sync`**：该类型的不可变引用 `&T` 可以安全地被多个线程**同时共享**（例如 `ExecutionPlan` 和 `MemoryPool` 必须满足 `Send + Sync`，才能放进 `Arc` 里跨线程并发调用）。

### Trait Object（`dyn Trait`）
Rust 的运行时动态分发机制（类似 C++/Java 的虚函数表）。DataFusion 的 `Arc<dyn ExecutionPlan>`、`Arc<dyn PhysicalExpr>`、`Arc<dyn MemoryPool>` 都是 Trait Object，允许不同具体类型的算子、表达式和插件统一组装进同一棵树里。

### `Pin<Box<dyn RecordBatchStream + Send>>`（即 `SendableRecordBatchStream`）
读懂这串类型签名就读懂了 DataFusion 异步流的本质，从里往外拆解：
1. `dyn RecordBatchStream + Send`：实现了 `RecordBatchStream`（本质是异步 `Stream<Item = Result<RecordBatch>>`）且能跨线程移动的任意具体流类型。
2. `Box<...>`：因为 `dyn Trait` 编译期大小未知，必须放到堆上，用定长指针指向它。
3. `Pin<...>`：Rust 的 `async` 状态机编译后可能包含自引用指针（结构体内某字段指向自己的另一个字段），一旦在内存里被移动地址就会悬垂；`Pin` 向编译器承诺“这个堆对象的内存地址永远固定不再移动”，这是调用 `Stream::poll_next` 的前提条件。

### RAII 与 `Drop` Trait
资源获取即初始化（Resource Acquisition Is Initialization）。Rust 没有 GC，对象离开作用域时编译器会自动插入 `Drop::drop` 调用。DataFusion 的 `MemoryReservation` 正是利用 `Drop` 保证算子无论正常结束、提前 `LIMIT` 截断还是中途报错，占用的内存配额都会自动归还给 `MemoryPool`。

### `OnceAsync` / `OnceLock`
“只初始化一次，多方安全共享”的并发原语：
- `OnceLock`：同步版的延迟一次性初始化（如 `DataSourceExec` 跨分区共享的 `execution_state`）。
- `OnceAsync`：异步版的一次性初始化（如 `HashJoinExec` 在 `CollectLeft` 模式下，多个右表 Probe 分区并发 `.await` 同一个 `OnceAsync<JoinLeftData>`，确保左表只会被扫描建表一次）。
