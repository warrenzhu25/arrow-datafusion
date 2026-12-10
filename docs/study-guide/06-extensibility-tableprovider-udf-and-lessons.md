# 06. 扩展机制、生态实践与架构取舍

## 背景与直觉：为什么这么多明星数据库选择“站在 DataFusion 肩膀上”？

从头写一个支持完整 ANSI SQL、子查询去相关、向量化 Hash Join、内存溢写和 Parquet 页级裁剪的查询引擎，通常需要一个资深团队投入 3 到 5 年。而 DataFusion 的核心价值在于：**它把查询引擎每一层都做成了 Trait 插槽（Extension Points）**。

这意味着下游项目不需要 Fork 魔改 DataFusion 的核心源码，只要在自己熟悉的领域实现对应的 Rust Trait，就能像拼乐高一样组装出全新的数据库或加速引擎：

- 想接入自定义存储引擎或表格式（Iceberg / Delta / 自研时序存储）？实现 **`TableProvider`**。
- 想扩展领域函数（PromQL 聚合、Spark 兼容函数、向量相似度计算）？实现 **`ScalarUDFImpl` / `AggregateUDFImpl`**。
- 想把特定 SQL 模式改写成自家索引扫描或物化视图？注册自定义 **`OptimizerRule` / `PhysicalOptimizerRule`**。
- 想插入完全自定义的物理执行算子（例如分布式 Shuffle Exchange、GPU 加速算子、倒排索引检索）？实现 **`ExecutionPlan`** + **`ExtensionPlanner`**。

下面我们先看这四大核心扩展点的真实源码签名，再看五个知名开源项目是如何组合使用它们的。

---

## 四大核心扩展 Trait 源码速览

### 1. 数据源接入点：`TableProvider`

定义于 `datafusion/session/src/table.rs:42-186`（同时在 `datafusion/catalog/src/table.rs:6-9` 重新导出以保持兼容）：

```rust
// datafusion/session/src/table.rs:42-57, 180-186 (核心方法节选)
#[async_trait]
pub trait TableProvider: Any + Debug + Sync + Send {
    /// 返回表的 Arrow Schema
    fn schema(&self) -> SchemaRef;

    /// 表类型（Base / View / Temporary）
    fn table_type(&self) -> TableType;

    /// 核心扫描入口：接收优化器下推的列裁剪 projection、过滤谓词 filters 与行数上限 limit，
    /// 返回一个可并行流式执行的物理计划 ExecutionPlan
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>>;

    // 可选重写 supports_filters_pushdown(&self, filters: &[&Expr])
    // 告知优化器每个过滤条件是 Exact（精确下推）、Inexact（粗筛需保留外层 Filter）还是 Unsupported
}
```

只要实现 `TableProvider` 并通过 `ctx.register_table("my_table", provider)` 注册，你的任意数据源（本地文件、远程 RPC、内存索引、甚至一个 REST API）立刻就能和 Parquet 表做任意 `JOIN`、`GROUP BY` 和窗口函数计算！

### 2. 自定义标量函数：`ScalarUDFImpl`

定义于 `datafusion/expr/src/udf.rs:522-583`（由外层 `ScalarUDF` 包装并在 `:254` 调用 `invoke_with_args`）：

```rust
// datafusion/expr/src/udf.rs:522-583 (核心方法节选)
pub trait ScalarUDFImpl: Debug + DynEq + DynHash + Send + Sync + Any {
    /// 函数名（SQL 中调用的名字）
    fn name(&self) -> &str;

    /// 参数类型签名与易变性（Immutable 可常量折叠；Stable 同一查询不变；Volatile 如 random() 不可合并）
    fn signature(&self) -> &Signature;

    /// 根据输入参数类型推导输出 Arrow DataType
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType>;

    /// 核心向量化求值入口：接收整批 ColumnarValue（Scalar 或 ArrayRef），返回批量结果
    /// fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue>;
}
```

注意一个关键设计：DataFusion 的内置函数（`datafusion/functions`）和用户自定义函数走的是**完全相同的 `ScalarUDFImpl` Trait**！没有任何“内置函数走特权通道、用户 UDF 性能掉一截”的问题，用户写出的 UDF 甚至可以实现 `simplify()` 钩子直接参与逻辑优化器的表达式化简！

### 3. 自定义聚合函数：`AggregateUDFImpl`

定义于 `datafusion/expr/src/udaf.rs:451-625`：

```rust
// datafusion/expr/src/udaf.rs:451, 575-625 (核心方法节选)
pub trait AggregateUDFImpl: Debug + DynEq + DynHash + Send + Sync + Any {
    fn name(&self) -> &str;

    /// 创建单分组累加器（用于无 GROUP BY 或窗口函数场景）
    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>>;

    /// 定义两阶段聚合（Partial -> Final）之间传递的中间状态字段（如 AVG 需要 sum 和 count 两列）
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { ... }

    /// 高性能向量化分组累加器开关：返回 true 时调用 create_groups_accumulator，
    /// 直接按连续 group_id 向量批量更新数组，避免每个分组一个堆对象！
    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        false
    }
}
```

### 4. 自定义优化规则与物理算子：`OptimizerRule` + `ExecutionPlan`

- **`OptimizerRule`（`datafusion/optimizer/src/optimizer.rs:72`）**：通过 `SessionStateBuilder::with_optimizer_rule` 注入，利用 `TreeNode` 重写任意逻辑计划节点。
- **`ExecutionPlan`（`datafusion/physical-plan/src/execution_plan.rs:155`）**：若配合自定义逻辑节点 `LogicalPlan::Extension`，只需再实现一个 `ExtensionPlanner` 注册到 `DefaultPhysicalPlanner`（`datafusion/core/src/physical_planner.rs:166`），就能把自定义逻辑节点无缝翻译成自定义物理算子，并完整参与 `EnsureRequirements` 的分区与排序推导！

---

## 真实工业界案例：五大项目如何扩展 DataFusion？

| 代表项目 | 项目定位 | 核心用到的 DataFusion 扩展机制 | 架构亮点 |
| :--- | :--- | :--- | :--- |
| **Apache DataFusion Comet** | Spark 原生向量化加速器 | `ExecutionPlan` + 自定义 Spark 兼容 `ScalarUDF`/`AggregateUDF` + `MemoryPool` | 跳过 DataFusion 的 SQL 前端，直接把 Spark 物理计划序列化传给 Rust 侧，用 Arrow C Data Interface 零拷贝回传 JVM |
| **Auron（原 Blaze）** | Spark/Flink 原生加速引擎 | `ExecutionPlan` + 自定义 Shuffle Reader/Writer + `ScalarUDF` | 将 Spark 的 Shuffle 读写封装为 DataFusion 物理算子，复用了完整的向量化执行与内存溢写能力 |
| **GreptimeDB** | 云原生分布式时序数据库 | `TableProvider` + 自定义 `OptimizerRule` + `ExecutionPlan` + PromQL 转换器 | 不只跑 SQL，还把 PromQL 编译成 DataFusion `LogicalPlan`，并将时序区间聚合、分布式 Region 路由注入物理计划 |
| **OpenObserve** | 高性能日志/指标/链路可观测平台 | `TableProvider` + 自定义全文倒排索引下推 + `ScalarUDF` | 借用 `TableProvider::scan` 接收 `WHERE` 谓词，先走自研倒排索引过滤 Parquet 文件与行，再用 DataFusion 跑复杂聚合 |
| **Apache Iceberg (`iceberg-rust`)** | 开放湖仓表格式 | `CatalogProvider` + `TableProvider` + `ExecutionPlan` | 通过 `TableProvider::scan` 利用 Iceberg Manifest 元数据做文件级 Partition/Snapshot 裁剪，再交给 DataFusion 并行读 Parquet |

看到这里就能体会到 DataFusion“分层解耦”的威力了：**Comet/Auron 可以不要 SQL 解析器只用执行层；GreptimeDB 可以替换 SQL 前端塞进 PromQL；Iceberg 可以只写 `TableProvider` 复用整个优化器和执行器**。

---

## 深度思考：DataFusion vs DuckDB vs Spark 的架构取舍

学完核心源码，最后我们跳出来做一次冷静的架构权衡——没有银弹，每种设计都有它的甜点区和代价。

### 1. 内存格式：原生 Arrow（DataFusion） vs 自研列存（DuckDB）

- **DataFusion 的选择**：全面拥抱 **Apache Arrow** 作为内部执行内存格式。
  - **收益**：与 Parquet、Arrow Flight、Python/Pandas/Polars、Spark（Comet）之间几乎**零拷贝（Zero-Copy）**互通，生态整合成本极低。
  - **代价**：Arrow 规范优先考虑跨语言标准与不可变性，缺少某些数据库内部专用压缩格式（如 DuckDB 的字典/常量向量压缩执行、String View 早期演进前的拷贝开销），某些极限微基准测试中不如 DuckDB 为单机极致特化的 `DataChunk` 灵活。

### 2. 并发调度：Pull-based Async Tokio Stream（DataFusion） vs Push-based Morsel-Driven（DuckDB）

- **DataFusion 的选择**：基于 Rust `async`/`futures::Stream` 的 **Pull-based 异步流**，按静态分区数（`target_partitions`）并发拉取。
  - **收益**：天生契合云原生高延迟对象存储（S3/GCS）和网络分布式流（Arrow Flight / gRPC），I/O 等待不阻塞线程，背压语义清晰，算子组合极其简洁。
  - **代价**：Rust 异步状态机加上 `Pin<Box<dyn Stream>>` 带来一定的调度与内存布局复杂度；在纯内存 CPU 密集型场景下，静态分区数若出现数据倾斜，不如 DuckDB 的 **Morsel-Driven 动态任务窃取（Work Stealing）** 负载均衡得那么丝滑。

### 3. 扩展粒度与生态定位：嵌入式引擎库（DataFusion） vs 分布式平台（Spark）

- **DataFusion vs Spark**：
  - Spark 自带集群资源调度、跨节点 Shuffle Service、容错重试（Stage Retry）和十几年沉淀的数仓运维生态；但 JVM GC 抖动、冷启动慢、内存开销大。
  - DataFusion 启动毫秒级、无 GC 停顿、内存效率极高，但**原生不解决跨机分布式容错与集群调度**。因此今天最火的架构演进方向反而是“强强联合”——**Spark 负责分布式调度与容错，DataFusion（Comet/Auron）负责单节点向量化执行**！

---

## 总结：给读者的下一步源码实践建议

如果你已经通读了这 6 篇导读，建议挑一个下午打开本地仓库 `/usr/local/google/home/warrenzhu/github/oss-study/repos/datafusion`，亲手跑两个 `datafusion-examples` 里的示例，把纸面知识彻底变成肌肉记忆：

1. 跑一遍 `EXPLAIN VERBOSE SELECT ...`（通过 `datafusion-cli`），对照第 02、03 篇亲眼看每一条逻辑规则和 `EnsureRequirements` 是如何一步步改写计划树的。
2. 写一个 50 行的自定义 `ScalarUDFImpl` 或内存 `TableProvider`，注册进 `SessionContext` 跑通一条带 `WHERE` 和 `GROUP BY` 的 SQL。

遇到不熟悉的查询引擎概念或 Rust 异步语法，随时翻阅配套的 [glossary.md](glossary.md)。
