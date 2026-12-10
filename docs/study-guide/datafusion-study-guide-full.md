# Apache DataFusion 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [datafusion-study-guide-zh-CN.epub](datafusion-study-guide-zh-CN.epub)。

## 目录

- [Apache DataFusion 原理与核心源码深度导读](#part-0)
- [01. 端到端查询生命周期：从一条 SQL 到 Arrow RecordBatch](#part-1)
- [02. 逻辑计划、表达式树与逻辑优化器](#part-2)
- [03. 物理计划、异步流与分区调度机制](#part-3)
- [04. 核心向量化算子剖析：Hash Join、聚合与外部排序](#part-4)
- [05. 内存池治理、磁盘溢写与 Parquet 多级裁剪](#part-5)
- [06. 扩展机制、生态实践与架构取舍](#part-6)
- [术语表：查询引擎与 Rust 异步核心概念速查](#part-7)

---

<a id="part-0"></a>

## Apache DataFusion 原理与核心源码深度导读

> **源码基准**：Apache DataFusion `57.0.0-dev`（commit `f0eac78`，Rust 2024 Edition，Apache Arrow `60.2.0`）。
> 本文档所有架构描述、文件路径、行号与代码片段均直接取材于本地克隆仓库，力求做到“大白话讲透原理 + 源码级精准定位”。

---

## 为什么值得精读 Apache DataFusion？

过去十年，大数据与分析型数据库圈有一个明显的演进趋势：从“大而全的单体数据库”走向“可插拔的查询引擎内核”。在 Java/JVM 生态里，Spark SQL（Catalyst + Tungsten）和 Presto/Trino 曾是绝对主角；而在云原生、Rust 与 Apache Arrow 成为新一代数据基础设施底座的今天，**Apache DataFusion** 已经成为事实上的“开源查询引擎乐高积木”。

如果你听过以下项目，它们底层或多或少都运行着 DataFusion：

- **Apache DataFusion Comet / Auron**：用 DataFusion 作为 Spark 的原生向量化执行加速层，替代 JVM 侧的 Tungsten 执行器。
- **InfluxDB 3.0 / GreptimeDB / OpenObserve**：新一代时序与可观测性数据库，直接把 DataFusion 当作 SQL 解析、优化与向量化执行内核。
- **LanceDB / Delta-rs / Iceberg-rust**：现代湖仓与向量存储引擎，通过实现 `TableProvider` 快速获得完整的 SQL 查询能力。

DataFusion 的核心定位非常清晰：**它不是一个打包好的分布式数据库，而是一个以 Apache Arrow 为原生内存格式、基于 Rust 异步流（Async Stream）构建、每一层都高度可扩展的嵌入式查询引擎库**。读懂它的源码，不仅能理解现代向量化查询引擎的完整链路（Parser -> LogicalPlan -> Optimizer -> PhysicalPlan -> Vectorized Execution），还能学到大量 Rust 在高性能系统编程中的经典范式。

---

## 阅读路线图

本系列共 6 篇深度文章 + 1 份核心术语表，建议按顺序阅读，也可以按需跳读：

| 章节 | 文件 | 核心主题 | 适合解决的问题 |
| :--- | :--- | :--- | :--- |
| 第 01 篇 | [01-query-lifecycle-sql-to-recordbatch.md](01-query-lifecycle-sql-to-recordbatch.md) | 端到端查询生命周期 | 一条 SQL 怎么变成最终的 Arrow `RecordBatch`？ |
| 第 02 篇 | [02-logical-plan-expr-and-optimizer-rules.md](02-logical-plan-expr-and-optimizer-rules.md) | 逻辑计划、表达式与优化器 | `TreeNode` 重写框架和核心逻辑优化规则如何工作？ |
| 第 03 篇 | [03-physical-plan-streams-and-partitioning.md](03-physical-plan-streams-and-partitioning.md) | 物理计划、异步流与分区调度 | Pull 模式异步流、`RepartitionExec` 和 `EnsureRequirements` 怎么协作？ |
| 第 04 篇 | [04-vectorized-operators-hash-join-and-aggregation.md](04-vectorized-operators-hash-join-and-aggregation.md) | 核心向量化算子剖析 | Hash Join、两阶段 Hash 聚合与外部归并排序底层如何实现？ |
| 第 05 篇 | [05-memory-pool-spilling-and-parquet-scan.md](05-memory-pool-spilling-and-parquet-scan.md) | 内存池、落盘与 Parquet 裁剪 | 内存不够怎么优雅 Spill？Parquet 如何跳过 99% 无关数据？ |
| 第 06 篇 | [06-extensibility-tableprovider-udf-and-lessons.md](06-extensibility-tableprovider-udf-and-lessons.md) | 扩展机制与架构取舍 | 如何通过 `TableProvider`/UDF/规则扩展 DataFusion？与 DuckDB/Spark 怎么选？ |
| 术语表 | [glossary.md](glossary.md) | 查询引擎与 Rust 异步术语表 | 遇到 Volcano、`Pin<Box<dyn Stream>>`、`Arc` 等词随时查阅 |

---

## Workspace Crate 地图：模块化设计一览

打开仓库根目录的 `Cargo.toml`（第 5–60 行），你会发现 DataFusion 并不是一个巨型单 crate，而是被拆分成 40 多个职责极其单一的 workspace member。这种拆分不仅加快了 Rust 的增量编译速度，更重要的是允许下游项目按需只引入其中几层（比如只引入 `datafusion-expr` 做表达式表示，或者只引入 `datafusion-physical-plan` 复用算子）。

核心 crate 的分层依赖关系如下：

| 分层 | 核心 Crate 路径 | 主要职责 |
| :--- | :--- | :--- |
| 基础设施层 | `datafusion/common`、`datafusion/common-runtime` | 通用错误类型 `DataFusionError`、`DFSchema`、`ScalarValue`、`TreeNode` 遍历重写框架、Tokio 运行时辅助 |
| SQL 前端层 | `datafusion/sql` | 封装 `sqlparser-rs`，通过 `SqlToRel` 将 SQL AST 翻译为 `LogicalPlan` |
| 逻辑表达层 | `datafusion/expr`、`datafusion/expr-common` | 定义 `LogicalPlan`、`Expr`、`ScalarUDF`、`AggregateUDF` 等核心逻辑抽象 |
| 逻辑优化层 | `datafusion/optimizer` | 包含 `Analyzer`（类型推导与语义校验）与 `Optimizer`（近 30 条等价重写规则） |
| 物理表达与算子层 | `datafusion/physical-expr`、`datafusion/physical-plan` | 物理表达式求值、`Partitioning` 分区定义、`ExecutionPlan` 与所有向量化执行算子 |
| 物理优化层 | `datafusion/physical-optimizer` | `JoinSelection`、`FilterPushdown`、`EnsureRequirements`（分布与排序约束）等物理改写 |
| 运行时与数据裁剪层 | `datafusion/execution`、`datafusion/pruning`、`datafusion/session` | `MemoryPool`、`DiskManager`、`SendableRecordBatchStream`、`PruningPredicate`、`TableProvider` |
| 数据源层 | `datafusion/datasource`、`datafusion/datasource-parquet`（及 csv/json/avro/arrow） | 统一的 `DataSourceExec` 抽象，以及针对 Parquet/CSV 等格式的扫描与下推实现 |
| 门面与整合层 | `datafusion/core` | 将所有模块组装成 `SessionContext`、`SessionState`、`DataFrame` 与 `DefaultPhysicalPlanner` |
| 内置函数库 | `datafusion/functions`、`functions-aggregate`、`functions-window`、`functions-nested` | 标量、聚合、窗口及嵌套类型（List/Struct/Map）内置函数集合 |

---

## 横向对比：DataFusion vs Spark vs DuckDB vs ClickHouse

为了在开始读源码前建立准确的坐标系，我们先从定位、内存格式、执行模型与扩展性四个维度，把 DataFusion 放进现代 OLAP 引擎版图中做一次横向对比：

| 对比维度 | Apache DataFusion | Apache Spark SQL (Catalyst/Tungsten) | DuckDB | ClickHouse |
| :--- | :--- | :--- | :--- | :--- |
| **核心定位** | 嵌入式、可插拔查询引擎库 | 分布式大数据批/流计算引擎 | 进程内嵌入式分析型数据库 | 分布式列式 OLAP 数据库服务 |
| **实现语言** | Rust | Scala / Java（JVM） | C++ | C++ |
| **内存数据格式** | 原生 Apache Arrow `RecordBatch` | 自定义 `UnsafeRow`（堆外二进制行存） | 自研列式 `DataChunk`（2048 行向量） | 自研列式 `Block` / `IColumn` |
| **执行模型** | Pull-based 异步流（Tokio `Stream`） | Whole-Stage Codegen + Volcano 迭代 | Push-based 向量化流水线（Morsel-Driven） | Pull/Push 混合异步图执行（Processors） |
| **分布式能力** | 内核专注单机多核；分布式由 Ballista / 上层框架扩展 | 原生分布式（Driver + Executor + Shuffle） | 单机多核为主 | 原生分布式（Shard + Replica + Distributed 表） |
| **存储引擎** | 无内置私有存储，专注开放格式（Parquet/Iceberg 等） | 无内置存储，对接 HDFS/S3/Iceberg/Delta | 自研单文件列存格式（`.duckdb`），也直读 Parquet | 自研高性能 MergeTree 家族存储引擎 |
| **扩展难度** | **极低**：Trait 清晰，几乎每一层都可替换 | 中等：扩展 Catalyst 规则容易，改 Tungsten 难 | 中等：通过 C++ Extension 机制扩展 | 较高：偏向完整数据库产品而非嵌入式库 |

**一句话总结 DataFusion 的独特生态位**：

- 如果你要做一个独立部署的实时数仓，直接上 **ClickHouse**；
- 如果你要在单机 Python/笔记本里零运维跑分析，**DuckDB** 开箱体验极佳；
- 如果你要跑跨几百台机器的超大规模 ETL，**Spark** 依然是行业标准（甚至可以挂上 DataFusion Comet 加速）；
- 如果你在构建**自己的数据库、湖仓引擎、流批工具或领域专用查询系统**，想用 Rust 直接拥有一个 Arrow 原生、可任意定制 SQL 规则和物理算子的执行内核，**Apache DataFusion 几乎是目前最好的选择**。

接下来，我们进入第一篇：[01-query-lifecycle-sql-to-recordbatch.md](01-query-lifecycle-sql-to-recordbatch.md)，从一条 SQL 字符串出发，顺着源码完整走一遍它的生命周期。


---

<a id="part-1"></a>

## 01. 端到端查询生命周期：从一条 SQL 到 Arrow RecordBatch

## 背景与直觉：一条 SQL 要闯过哪几关？

当你在 DataFusion 里写下 `ctx.sql("SELECT dept, SUM(salary) FROM emp WHERE age > 30 GROUP BY dept").await?.collect().await?` 时，表面上只有短短两行调用，底层其实完整走过了一条经典的现代编译器式查询流水线。

用大白话来说，这条流水线可以拆成六个阶段：

1. **词法与语法解析（Parsing）**：把纯文本 SQL 字符串切成 Token，再拼成一棵语法树（AST）。DataFusion 没有重复造轮子，而是复用社区成熟的 `sqlparser-rs` crate。
2. **关系代数转换（SQL -> LogicalPlan）**：语法树只关心“句子结构”，不管“表在哪里、列是什么类型”。`SqlToRel` 会查阅目录（Catalog）里的表结构，把 SQL AST 翻译成一棵声明式的关系代数树——`LogicalPlan`。此时它只表达“要算什么（What）”，还没决定“怎么算（How）”。
3. **语义分析与逻辑优化（Analyze & Optimize）**：
   - 先过 `Analyzer`：补齐隐式类型转换（比如 `Int32 + Int64` 统一转 `Int64`）、校验列是否存在、展开通配符。
   - 再过 `Optimizer`：用等价变换规则做瘦身，比如把 `WHERE age > 30` 推到最底层的表扫描、裁掉没用到的列、把相关子查询改写成 Join。
4. **物理计划生成（LogicalPlan -> ExecutionPlan）**：`DefaultPhysicalPlanner` 把抽象的逻辑节点翻译成具体可执行的物理算子树 `ExecutionPlan`。比如逻辑上的 `Aggregate` 会变成“局部聚合 `Partial` + 最终聚合 `FinalPartitioned`”两层物理算子，逻辑上的 `TableScan` 会变成底层的 `DataSourceExec`。
5. **物理优化（Physical Optimize）**：物理层开始关心“数据怎么在多核间分区、有没有排好序、哪张表更小适合建哈希表”。`PhysicalOptimizer` 会自动插入 `RepartitionExec`、`SortExec`，或者把过滤条件直接下推到 Parquet 读取器里。
6. **异步拉取执行（Pull-based Async Execution）**：真正干活的时候才开始！调用 `execute(partition, task_ctx)` 并不会立刻把所有数据算完塞进内存，而是返回一个轻量级的异步流 `SendableRecordBatchStream`。下游算子每调用一次 `.next().await`，上游才按需拉取并吐出一个 Arrow `RecordBatch`（默认 8192 行），整棵执行树像多级水泵一样流水线运转。

整个数据流可以概括为：

```text
SQL 字符串
  │  (1) sqlparser-rs (DFParser)
  ▼
SQL AST (DFStatement)
  │  (2) SqlToRel::statement_to_plan
  ▼
LogicalPlan (未优化逻辑计划)
  │  (3) Analyzer + Logical Optimizer
  ▼
LogicalPlan (优化后逻辑计划)
  │  (4) DefaultPhysicalPlanner::create_initial_plan
  ▼
ExecutionPlan (初始物理计划)
  │  (5) PhysicalOptimizer (JoinSelection / FilterPushdown / EnsureRequirements ...)
  ▼
ExecutionPlan (最终物理计划)
  │  (6) ExecutionPlan::execute(partition, task_ctx)
  ▼
SendableRecordBatchStream (Pin<Box<dyn RecordBatchStream + Send>>)
  │  stream.next().await (Pull 模式流式拉取)
  ▼
Vec<RecordBatch> (Arrow 列式内存批次)
```

下面我们沿着这条链路，逐站打开真实源码，看看每一关的具体入口与实现细节。

---

## 第一站：`SessionContext::sql` 入口与延迟执行

用户的绝大多数操作都始于 `SessionContext`。它是一个轻量级的会话句柄（内部用 `Arc<RwLock<SessionState>>` 持有状态），负责管理注册的表、配置项、UDF 以及执行入口。

打开 `datafusion/core/src/execution/context/mod.rs:616-656`：

```rust
// datafusion/core/src/execution/context/mod.rs:616-656
    #[cfg(feature = "sql")]
    pub async fn sql(&self, sql: &str) -> Result<DataFrame> {
        self.sql_with_options(sql, SQLOptions::new()).await
    }

    #[cfg(feature = "sql")]
    pub async fn sql_with_options(
        &self,
        sql: &str,
        options: SQLOptions,
    ) -> Result<DataFrame> {
        // 1. 取出当前会话状态快照，将 SQL 文本转成初始 LogicalPlan
        let plan = self.state().create_logical_plan(sql).await?;
        // 2. 校验安全选项（例如是否允许 DDL/DML/SET 语句）
        options.verify_plan(&plan)?;

        // 3. 对普通 SELECT 查询，这里只是把 LogicalPlan 包装成懒求值的 DataFrame
        self.execute_logical_plan(plan).await
    }
```

这里有一个很容易被忽略的细节：**`ctx.sql(...)` 返回 `DataFrame` 时，查询并没有真正执行**（除非是 `CREATE TABLE`、`SET` 这类立即生效的 DDL/语句）。`DataFrame` 内部只保存了 `SessionState` 和未优化的 `LogicalPlan`。用户可以继续在上面链式调用 `.filter(...)`、`.limit(...)`，直到真正调用 `.collect().await` 或 `.execute_stream().await` 时，优化与执行才会被触发。

---

## 第二站：SQL 解析与 `SqlToRel` 翻译

进入 `SessionState::create_logical_plan`，源码位于 `datafusion/core/src/execution/session_state.rs:753-761`：

```rust
// datafusion/core/src/execution/session_state.rs:753-761
    #[cfg(feature = "sql")]
    pub async fn create_logical_plan(
        &self,
        sql: &str,
    ) -> datafusion_common::Result<LogicalPlan> {
        // 读取当前方言配置（支持 Generic、PostgreSQL、MySQL、Snowflake 等）
        let dialect = self.config().options().sql_parser.dialect;
        // 第一步：调用 DFParser（封装了 sqlparser-rs）解析成 AST
        let statement = self.sql_to_statement(sql, &dialect)?;
        // 第二步：通过 SqlToRel 将 AST 转换为 LogicalPlan
        let plan = self.statement_to_plan(statement).await?;
        Ok(plan)
    }
```

这里的 `statement_to_plan` 内部会构造 `datafusion_sql::planner::SqlToRel`（定义在 `datafusion/sql/src/planner.rs:442`），然后调用 `SqlToRel::statement_to_plan`（定义在 `datafusion/sql/src/statement.rs:222`）。

`SqlToRel` 的名字来源于学术界经典概念（也是 Apache Calcite 的命名习惯）—— **SQL to Relational Algebra（SQL 到关系代数）**。它并不直接访问磁盘或表数据，而是通过一个只读接口 `ContextProvider` 向 `SessionState` 询问：

- 这张表存在吗？它的 `Schema`（列名和 Arrow 数据类型）是什么？
- 这个函数名对应哪个 `ScalarUDF` / `AggregateUDF` / `WindowUDF`？
- 当前配置选项是什么？

通过 `ContextProvider` 解耦，`datafusion/sql` 这个 crate 完全不依赖 `datafusion/core` 或执行引擎，任何第三方项目都可以只拿 `datafusion-sql` + `datafusion-expr` 把 SQL 翻译成关系代数树！

---

## 第三站：语义分析（Analyzer）与逻辑优化（Optimizer）

当用户调用 `DataFrame::collect()` 或 `SessionState::create_physical_plan()` 时，逻辑计划会先进入 `SessionState::optimize`。源码位于 `datafusion/core/src/execution/session_state.rs:836-935`（节选主干分支）：

```rust
// datafusion/core/src/execution/session_state.rs:904-935
        } else {
            // 1. 先跑 Analyzer：类型强转（TypeCoercion）、子查询检查、函数重写等
            let analyzed_plan = self.inner.analyzer.execute_and_check(
                plan.clone(),
                &self.options(),
                |_, _| {},
            )?;
            // 2. 再跑 Optimizer：多轮迭代应用逻辑优化规则直到收敛（fixed point）
            self.inner
                .optimizer
                .optimize(analyzed_plan, self, |_, _| {})
        }
    }

    pub async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        // 先完成逻辑分析 + 逻辑优化
        let logical_plan = self.optimize(logical_plan)?;
        // 再交给可插拔的 QueryPlanner（默认内部委托给 DefaultPhysicalPlanner）
        self.inner
            .query_planner
            .create_physical_plan(&logical_plan, self)
            .await
    }
```

注意这里把 **Analyzer（分析器）** 和 **Optimizer（优化器）** 严格分开了：

- **Analyzer** 保证**正确性**：例如检查 `UNION` 左右两边列数是否一致、把 `WHERE a = '123'` 中的字符串按列类型隐式转换为整数。Analyzer 规则必须全部成功，不能跳过。
- **Optimizer** 追求**性能**：每一条优化规则都是语义等价的变换，会在多轮 pass 中反复执行直到计划不再变化（到达不动点），同时具备 Schema 不变性校验，防止有 Bug 的优化规则悄悄破坏输出列结构。

关于 `LogicalPlan` 的具体结构和核心优化规则，我们会在第 02 篇详细展开。

---

## 第四与第五站：`DefaultPhysicalPlanner` 与物理优化

`SessionState::create_physical_plan` 最终会进入 `DefaultPhysicalPlanner::create_physical_plan_inner`，源码位于 `datafusion/core/src/physical_planner.rs:219-238`：

```rust
// datafusion/core/src/physical_planner.rs:219-238
    async fn create_physical_plan_inner(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // 如果是 EXPLAIN / EXPLAIN ANALYZE 语句，走专门的计划打印分支
        if let Some(plan) = self
            .handle_explain_or_analyze(logical_plan, session_state)
            .await?
        {
            return Ok(plan);
        }
        // 为物化 CTE 重新分配唯一 ID，避免同一查询中冲突
        let renumbered = renumber_materialized_ctes(logical_plan)?;
        let logical_plan = renumbered.as_ref().unwrap_or(logical_plan);
        // 第四站：递归将每个 LogicalPlan 节点翻译成初始 ExecutionPlan
        let plan = self
            .create_initial_plan(logical_plan, session_state)
            .await?;
        // 第五站：运行 PhysicalOptimizer 的全部物理优化规则
        self.optimize_physical_plan(plan, session_state, |_, _| {})
    }
```

这段不到 20 行的代码非常清晰地划分了物理规划的两步：

1. **`create_initial_plan`（`physical_planner.rs:551`）**：自底向上递归匹配 `LogicalPlan` 的每个变体：
   - `LogicalPlan::TableScan` -> 调用 `TableProvider::scan(...)` 生成数据源执行计划（如 `DataSourceExec`）；
   - `LogicalPlan::Filter` -> 生成 `FilterExec`；
   - `LogicalPlan::Projection` -> 生成 `ProjectionExec`；
   - `LogicalPlan::Aggregate` -> 通常直接生成两阶段算子：`AggregateExec(Partial)` + `AggregateExec(FinalPartitioned)`；
   - `LogicalPlan::Join` -> 生成 `HashJoinExec`（默认 `PartitionMode::Auto`，由物理优化器决定具体模式）或 `NestedLoopJoinExec`；
   - `LogicalPlan::Extension` -> 遍历 `self.extension_planners`，让外部自定义算子接管翻译。
2. **`optimize_physical_plan`**：把初始物理计划交给 `PhysicalOptimizer`，依次运行 `JoinSelection`（根据统计信息决定广播小表还是哈希重分区）、`FilterPushdown`（把过滤条件下推到 Parquet 扫描器）、`EnsureRequirements`（自动补齐 `RepartitionExec` 和 `SortExec`）等规则。

---

## 第六站：Pull 模式异步流 `SendableRecordBatchStream`

物理计划优化完毕，得到一棵 `Arc<dyn ExecutionPlan>` 树。接下来怎么把数据真正算出来？

核心接口只有两个：

1. `ExecutionPlan::execute`（`datafusion/physical-plan/src/execution_plan.rs:760-764`）：

```rust
// datafusion/physical-plan/src/execution_plan.rs:760-764
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream>;
```

2. `RecordBatchStream` 与 `SendableRecordBatchStream`（`datafusion/execution/src/stream.rs:13-47`）：

```rust
// datafusion/execution/src/stream.rs:13-47
/// 能够按批吐出 Arrow RecordBatch 的异步流 Trait
pub trait RecordBatchStream: Stream<Item = Result<RecordBatch>> {
    /// 返回流中所有 RecordBatch 共同遵守的 Schema（即使流为空也能拿到）
    fn schema(&self) -> SchemaRef;
}

/// 可跨线程传递的动态分发 RecordBatch 异步流
/// Pin<Box<...>> 固定了异步状态机在堆上的内存地址；
/// + Send 保证它可以安全交给 Tokio 多线程工作池调度
pub type SendableRecordBatchStream = Pin<Box<dyn RecordBatchStream + Send>>;
```

这里体现了 DataFusion 最核心的执行哲学——**按分区并发的 Pull-based Async Volcano 模型**：

- **为什么 `execute` 接收 `partition: usize`？**
  DataFusion 的并行度由“分区（Partition）”显式表达。如果一个 `ExecutionPlan` 有 8 个输出分区，驱动层（例如 `collect()`）会并发对 `partition = 0..8` 各调用一次 `execute`，拿到 8 条独立的 `SendableRecordBatchStream`，交给 Tokio 线程池同时拉取。
- **为什么用异步 `Stream` 而不是同步 `Iterator`？**
  在云原生时代，数据源往往在 S3/GCS 对象存储上，网络 I/O 延迟动辄几十毫秒。使用 Rust `async`/`futures::Stream` 后，当某个分区在等 Parquet 文件从对象存储拉取数据块时，Tokio 线程不会被阻塞，而是立刻切去执行其他就绪分区的 CPU 计算（如 Hash 探测或聚合），用极少的 OS 线程就能同时打满网络带宽和 CPU 核心。
- **为什么流里的元素是 `RecordBatch` 而不是单行 `Row`？**
  这就是**向量化执行（Vectorized Execution）**的精髓。经典 Volcano 模型每拉取一行就要做一次虚函数调用，CPU 分支预测和缓存局部性极差；DataFusion 每次 `poll_next` 传递一整个列式 `RecordBatch`（默认 8192 行），虚函数调度开销被摊薄了 8192 倍，算子内部则直接调用 `arrow-rs` 的 SIMD 向量化内核进行批处理。

---

## 小结：各阶段核心数据结构速查

| 阶段 | 核心类型 / 入口 | 源码位置 | 关键职责 |
| :--- | :--- | :--- | :--- |
| 会话入口 | `SessionContext::sql` | `datafusion/core/src/execution/context/mod.rs:616` | 接收 SQL，生成懒求值的 `DataFrame` |
| SQL 解析 | `SessionState::sql_to_statement` | `datafusion/core/src/execution/session_state.rs:606` | 用 `sqlparser-rs` 将 SQL 文本转为 AST |
| 逻辑规划 | `SqlToRel::statement_to_plan` | `datafusion/sql/src/statement.rs:222` | 结合 Catalog 把 AST 转为 `LogicalPlan` |
| 逻辑优化 | `SessionState::optimize` | `datafusion/core/src/execution/session_state.rs:836` | 先 `Analyzer` 语义检查，再 `Optimizer` 等价重写 |
| 物理规划 | `DefaultPhysicalPlanner::create_physical_plan_inner` | `datafusion/core/src/physical_planner.rs:219` | 翻译为初始 `ExecutionPlan` 并执行物理优化 |
| 流式执行 | `ExecutionPlan::execute` / `SendableRecordBatchStream` | `datafusion/physical-plan/src/execution_plan.rs:760`、`datafusion/execution/src/stream.rs:47` | 按分区返回异步流，Pull 模式逐批吐出 `RecordBatch` |

下一篇 [02-logical-plan-expr-and-optimizer-rules.md](02-logical-plan-expr-and-optimizer-rules.md) 将深入 DataFusion 的逻辑层，拆解 `LogicalPlan`、`Expr`、`TreeNode` 重写框架以及最关键的几条逻辑优化规则。


---

<a id="part-2"></a>

## 02. 逻辑计划、表达式树与逻辑优化器

## 背景与直觉：为什么需要一层“只谈逻辑、不谈执行”的中间表示？

如果你写过编译器，对 IR（Intermediate Representation，中间表示）一定不陌生。查询引擎本质上就是一门“把声明式 SQL 编译成数据流程序”的领域编译器，而 `LogicalPlan` + `Expr` 就是 DataFusion 的高级 IR。

为什么不直接把 SQL 翻译成物理算子？因为 **SQL 的写法千奇百怪，但等价的关系代数结构却很规整**。在这一层，引擎完全不用操心“文件有几个分区、内存够不够用、要不要走哈希表”，只需要专心做一件事：**基于关系代数等价定律，把一棵臃肿的查询树改写成一棵计算量最小、扫描数据最少的等价树**。

这一层有三大核心支柱：

1. **`LogicalPlan`**：表达“表级”的关系代数算子（扫描、过滤、投影、连接、聚合、排序等），是一棵树。
2. **`Expr`**：表达“列级/行级”的计算公式（例如 `price * (1 - discount) > 100`），同样是一棵树，嵌套在 `LogicalPlan` 节点的内部。
3. **`TreeNode` + `OptimizerRule`**：一套高度统一、零冗余拷贝的树遍历与重写基础设施，让近 30 条逻辑优化规则可以用极简、一致的代码改写 `LogicalPlan` 和 `Expr`。

---

## `LogicalPlan`：基于 Rust Enum 的封闭式关系代数树

与 Spark Catalyst 使用面向对象类继承不同，DataFusion 把 `LogicalPlan` 设计成一个 **Rust `enum`**。这种设计带来了两个巨大优势：一是模式匹配（`match`）由编译器做完备性检查，新增算子不会漏掉任何处理分支；二是所有节点数据紧凑布局，不需要为每个算子做多层虚表跳转。同时，它保留了一个 `Extension(Extension)` 变体作为逃生舱，供第三方项目插入自定义逻辑节点。

打开 `datafusion/expr/src/logical_plan/plan.rs:266-345`（节选核心变体）：

```rust
// datafusion/expr/src/logical_plan/plan.rs:266-345
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum LogicalPlan {
    /// 投影（SELECT 后的表达式列表）
    Projection(Projection),
    /// 过滤（WHERE / HAVING 谓词）
    Filter(Filter),
    /// 窗口函数（OVER 子句，如 SUM/RANK）
    Window(Window),
    /// 分组聚合（GROUP BY + 聚合函数）
    Aggregate(Aggregate),
    /// 排序（ORDER BY）
    Sort(Sort),
    /// 连接（INNER / LEFT / RIGHT / FULL / SEMI / ANTI / MARK）
    Join(Join),
    /// 逻辑重分区提示（类似其他引擎的 Exchange）
    Repartition(Repartition),
    /// 集合并集（UNION / UNION ALL）
    Union(Union),
    /// 表扫描（FROM 数据源，携带 projection / filters / fetch 下推信息）
    TableScan(TableScan),
    /// 空关系（产出 0 行或 1 行，例如 SELECT 1 + 1）
    EmptyRelation(EmptyRelation),
    /// 子查询与子查询别名
    Subquery(Subquery),
    SubqueryAlias(SubqueryAlias),
    /// 截断与偏移（LIMIT / OFFSET）
    Limit(Limit),
    /// 去重（SELECT DISTINCT）
    Distinct(Distinct),
    /// 外部自定义逻辑算子扩展点
    Extension(Extension),
    // 此外还有 Values、Explain、Analyze、Dml、Ddl、Copy、Statement 等变体
}
```

每个节点（如 `Filter`、`Projection`）的子节点通常用 `Arc<LogicalPlan>` 包装。使用 `Arc`（原子引用计数智能指针）非常关键：在优化器改写树的局部分支时，没有被修改的子树只需要 `Arc::clone` 增加引用计数，完全不需要深拷贝整棵子树！

---

## `Expr`：统一的逻辑表达式树

`LogicalPlan` 负责搭骨架，真正承载业务逻辑的是挂在节点上的 `Expr`（定义于 `datafusion/expr/src/expr.rs:314-390`）：

```rust
// datafusion/expr/src/expr.rs:314-390 (节选)
#[derive(Clone, PartialEq, PartialOrd, Eq, Debug, Hash)]
pub enum Expr {
    /// 列别名，如 `a + 1 AS b`
    Alias(Alias),
    /// 列引用，包含可选的表限定名与列名
    Column(Column),
    /// 常量字面量（ScalarValue）及可选的字段元数据
    Literal(ScalarValue, Option<FieldMetadata>),
    /// 二元运算，如 `age > 21`、`a + b`
    BinaryExpr(BinaryExpr),
    /// 逻辑非 / 空值判断 / 范围判断 / CASE WHEN
    Not(Box<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    Between(Between),
    Case(Case),
    /// 显式类型转换（Cast 失败报错，TryCast 失败返回 NULL）
    Cast(Cast),
    TryCast(TryCast),
    /// 标量函数、聚合函数、窗口函数调用
    ScalarFunction(ScalarFunction),
    AggregateFunction(AggregateFunction),
    WindowFunction(Box<WindowFunction>),
    /// 集合与子查询表达式
    InList(InList),
    Exists(Exists),
    InSubquery(InSubquery),
    SetComparison(SetComparison),
    ScalarSubquery(Subquery),
    /// 相关子查询中对外层表列的引用占位符
    OuterReferenceColumn(FieldRef, Column),
}
```

注意一个非常精妙的变体：`OuterReferenceColumn(FieldRef, Column)`。当 SQL 里出现相关子查询（比如 `WHERE EXISTS (SELECT 1 FROM orders o WHERE o.uid = u.id)`）时，`u.id` 并不在子查询的 `orders` 表里，而是引用了外层的 `users` 表。`SqlToRel` 会把 `u.id` 专门标记为 `OuterReferenceColumn`，这样后续的去相关优化规则就能精准识别它，并把它改写成高效的 Hash Join。

---

## `TreeNode`：DataFusion 的树重写发动机

在早期版本里，写一条优化规则需要手写大段递归 `match` 样板代码，既容易漏掉子节点，又容易在无变更时制造大量无意义的 `clone`。DataFusion 在 `datafusion/common/src/tree_node.rs:82` 抽象出了统一的 `TreeNode` Trait，同时被 `LogicalPlan`、`Expr`、`Arc<dyn ExecutionPlan>`、`Arc<dyn PhysicalExpr>` 四大核心树结构实现！

它的核心思想非常优雅：

- **只读遍历**：`visit` / `apply`，支持前序（`f_down`，自顶向下）和后序（`f_up`，自底向上），通过返回 `TreeNodeRecursion`（`Continue` / `Jump` 跳过子树 / `Stop` 提前终止）精细控制遍历路径。
- **所有权重写**：`transform_down`（自顶向下改写）、`transform_up`（自底向上改写）与 `rewrite`。每次改写返回 `Transformed<T>`，内部携带一个布尔标记 `transformed: bool` 和 `tnr: TreeNodeRecursion`。如果某棵子树完全没被修改，框架直接原样归还所有权，**真正做到零多余分配**。

打开 `datafusion/common/src/tree_node.rs:82-123`：

```rust
// datafusion/common/src/tree_node.rs:82-123
pub trait TreeNode: Sized {
    /// 深度优先遍历：先调 f_down(当前节点)，再遍历子节点，最后调 f_up(当前节点)
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn visit<'n, V: TreeNodeVisitor<'n, Node = Self>>(
        &'n self,
        visitor: &mut V,
    ) -> Result<TreeNodeRecursion> {
        visitor
            .f_down(self)?
            .visit_children(|| self.apply_children(|c| c.visit(visitor)))?
            .visit_parent(|| visitor.f_up(self))
    }
```

顺便注意第 114 行的 `#[cfg_attr(feature = "recursive_protection", recursive::recursive)]`：这是生产级查询引擎的防爆栈保护——遇到恶意构造的几千层嵌套 `AND` / `OR` 表达式时，自动在堆上动态扩展调用栈，防止进程 Stack Overflow 崩溃。

---

## `Optimizer` 与 `OptimizerRule`：不动点迭代调度器

DataFusion 的逻辑优化器（`datafusion/optimizer/src/optimizer.rs:72-125, 276-345`）是一个典型的**基于规则的优化器（RBO，Rule-Based Optimizer）**，采用“多轮迭代直到不动点（Fixed Point）”的驱动机制：

- 每一条规则实现 `OptimizerRule` Trait：
  - `name()`：规则名称（用于 `EXPLAIN VERBOSE` 打印每一步变化）。
  - `apply_order()`：返回 `Some(ApplyOrder::TopDown)` 或 `Some(ApplyOrder::BottomUp)` 让框架自动递归；返回 `None` 则表示规则自己接管整棵树的遍历逻辑（复杂规则如 `PushDownFilter`、`OptimizeProjections` 通常选 `None`，以便做更激进的短路优化）。
  - `rewrite(plan, config) -> Result<Transformed<LogicalPlan>>`：接收计划的所有权，返回改写后的计划以及“是否发生了变化”的标记。
- `Optimizer::optimize` 会按顺序跑完规则列表；只要某一轮里有至少一条规则返回了 `Transformed::yes`，就说明计划产生了新变化，可能触发其他规则的新机会，于是继续下一轮迭代，直到整轮没有任何规则改动计划，或达到 `max_passes` 上限。

看看 `Optimizer::new()` 里注册的内置规则流水线（`datafusion/optimizer/src/optimizer.rs:301-345`）：

```rust
// datafusion/optimizer/src/optimizer.rs:311-342
        let rules: Vec<Arc<dyn OptimizerRule + Sync + Send>> = vec![
            Arc::new(RewriteSetComparison::new()),        // 改写 = ANY / > ALL 集合比较
            Arc::new(OptimizeUnions::new()),              // 合并嵌套 UNION
            Arc::new(UnionsToFilter::new()),              // 将特定 UNION 合并为单表过滤
            Arc::new(SimplifyExpressions::new()),         // 常量折叠与布尔化简（1+2->3, x AND true->x）
            Arc::new(ReplaceDistinctWithAggregate::new()),// DISTINCT 转 GROUP BY
            Arc::new(EliminateJoin::new()),               // 消除恒假/无意义 Join
            Arc::new(DecorrelatePredicateSubquery::new()),// 相关谓词子查询去相关（EXISTS/IN -> Semi/Anti Join）
            Arc::new(ScalarSubqueryToJoin::new()),        // 标量子查询转 Left Join
            Arc::new(DecorrelateLateralJoin::new()),      // LATERAL JOIN 去相关
            Arc::new(ExtractEquijoinPredicate::new()),    // 从 Filter 提取等值连接条件进入 Join.on
            Arc::new(EliminateDuplicatedExpr::new()),     // 消除重复表达式
            Arc::new(EliminateFilter::new()),             // 消除 WHERE true / WHERE false
            Arc::new(EliminateCrossJoin::new()),          // 将可转换的笛卡尔积改写为 Inner Join
            Arc::new(EliminateLimit::new()),              // 消除 LIMIT 0 等
            Arc::new(PropagateEmptyRelation::new()),      // 向上传播空表（短路掉上层整棵子树）
            Arc::new(FilterNullJoinKeys::default()),      // 为 Inner Join 键提前加上 IS NOT NULL
            Arc::new(EliminateOuterJoin::new()),          // 外连接退化为内连接（当右侧列有非空过滤时）
            // 过滤条件不能越过 Limit 下推，因此先推 Limit 再推 Filter
            Arc::new(PushDownLimit::new()),               // Limit 下推
            Arc::new(PushDownFilter::new()),              // 谓词下推（核心！）
            Arc::new(EliminateAggregateDistinct::new()),  // 消除冗余 DISTINCT 聚合
            Arc::new(SingleDistinctToGroupBy::new()),     // 单列 COUNT(DISTINCT x) 转两层聚合
            Arc::new(EliminateGroupByConstant::new()),    // 剔除 GROUP BY 中的常量列
            Arc::new(CommonSubexprEliminate::new()),      // 公共子表达式消除（CSE）
            Arc::new(ExtractLeafExpressions::new()),      // 提取叶子表达式
            Arc::new(PushDownLeafProjections::new()),     // 叶子投影下推
            Arc::new(OptimizeProjections::new()),         // 投影下推与死列裁剪（核心！）
            Arc::new(ReplaceFilterTop1::new()),           // 特定 Top-1 过滤改写
        ];
```

这段顺序注释非常讲究，比如第 329 行明确写着：**过滤不能越过 `Limit` 下推，所以必须先做 `PushDownLimit`，再做 `PushDownFilter`**；而 `OptimizeProjections` 放在接近末尾，因为前面的 `PushDownFilter` 和子查询去相关可能会新增或消除某些列引用，最后统一做一次全局列裁剪最干净。

---

## 四大核心逻辑优化规则精讲

为了把抽象列表落到实处，我们挑出对查询性能影响最大的四条核心规则，讲清楚它们各自解决什么问题。

### 1. 谓词下推：`PushDownFilter`

- **源码位置**：`datafusion/optimizer/src/push_down_filter.rs:163`（`rewrite` 在 `:854`）
- **核心思想**：越早扔掉不需要的行，后面 Join、Aggregate、Sort 要处理的数据量就越少。
- **典型改写**：
  - 把 `WHERE` 条件拆成合取范式（多个 `AND` 子句），逐个判断能否穿过下层算子：
    - 穿过 `Projection`：把条件里的列别名替换回底层原表达式。
    - 穿过 `Join`：只涉及左表的条件推给左子树，只涉及右表的推给右子树；注意 **Outer Join 的语义陷阱**——`LEFT JOIN` 右表的 `WHERE` 条件不能随便推入右表扫描（否则会把未匹配行过滤掉，除非该条件能先让 `EliminateOuterJoin` 把它退化成 `INNER JOIN`）。
    - 穿过 `Aggregate`：只引用 `GROUP BY` 键的 `HAVING` 条件可以直接推到聚合下方，提前过滤原始行。
    - 推入 `TableScan`：调用 `TableSource::supports_filters_pushdown`，把数据源支持的过滤条件塞进 `TableScan.filters`，如果是 `Exact`（数据源保证精确过滤），甚至可以直接删掉外层的 `Filter` 节点；如果是 `Inexact`（例如 Parquet 只按 Row Group 统计信息粗筛），则既塞进 `TableScan` 又保留外层 `Filter` 做精确兜底。

### 2. 投影下推与列裁剪：`OptimizeProjections`

- **源码位置**：`datafusion/optimizer/src/optimize_projections/mod.rs:74`（`rewrite` 在 `:92`）
- **核心思想**：列式存储（如 Parquet）最大的威力在于“只读查询真正用到的列”。如果一张宽表有 200 列，SQL 只查其中 3 列，`OptimizeProjections` 会自顶向下追踪每个算子真正需要的列索引集合（`required_indices`），一路把“只需要这 3 列”的需求传递到底层的 `TableScan.projection`，直接省掉 98.5% 的磁盘 I/O 和反序列化开销。同时它还会合并连续多余的 `Projection` 节点、消除只做恒等映射的空投影。

### 3. 公共子表达式消除：`CommonSubexprEliminate`（CSE）

- **源码位置**：`datafusion/optimizer/src/common_subexpr_eliminate.rs:60`（`rewrite` 在 `:554`）
- **核心思想**：业务 SQL 里经常写出 `SELECT a + b + 1, a + b + 2 FROM t WHERE a + b > 10` 这样反复计算同一子表达式的语句。`CommonSubexprEliminate` 会遍历 `Projection`、`Filter`、`Aggregate`、`Window` 中的表达式树，为每个确定性（非 `Volatile`，比如不能把 `random()` 合并！）子表达式生成结构哈希标识。一旦发现某个子表达式出现超过 1 次，就在下方插入一层 `Projection` 先把它算出来并起一个临时别名，上层全部改用列引用复用结果。

### 4. 子查询去相关：`DecorrelatePredicateSubquery` & `ScalarSubqueryToJoin`

- **源码位置**：
  - `datafusion/optimizer/src/decorrelate_predicate_subquery.rs:42`（处理 `EXISTS` / `NOT EXISTS` / `IN` / `NOT IN`）
  - `datafusion/optimizer/src/scalar_subquery_to_join.rs`（处理标量子查询 `SELECT (SELECT MAX(x) FROM b WHERE b.id = a.id) FROM a`）
- **核心思想**：如果按字面意思执行相关子查询，外层每扫描一行就要重新跑一遍内层子查询，复杂度是灾难性的 O(M * N)。去相关规则会把内层子查询中的 `OuterReferenceColumn` 提取出来，把整个子查询重写成高效的集合运算：
  - `EXISTS` / `IN` -> `LeftSemi Join`
  - `NOT EXISTS` / `NOT IN` -> `LeftAnti Join`（针对 `NOT IN` 的三值 NULL 逻辑，还会配合 `HashJoinExec` 的 `null_aware` 模式处理）
  - 标量子查询 -> `Left Join`（并在内层按关联键先做聚合，同时确保单行语义约束）

---

## 小结：逻辑优化前后直观对比

| 优化规则 | 典型 SQL 模式 | 优化前瓶颈 | 优化后效果 |
| :--- | :--- | :--- | :--- |
| `PushDownFilter` | `SELECT * FROM a JOIN b ON a.id=b.id WHERE a.dt='2026-01-01'` | 全表 Join 后再过滤 | 扫描 `a` 表前即跳过无关分区/RowGroup |
| `OptimizeProjections` | `SELECT id FROM wide_200_cols_table` | 读取并解码全部 200 列 | `TableScan` 只读 `id` 1 列，减少 99% I/O |
| `CommonSubexprEliminate` | `SELECT sin(x)+1, sin(x)+2 FROM t` | `sin(x)` 重复计算 2 次 | 下层预计算一次，上层直接列引用 |
| `DecorrelatePredicateSubquery` | `WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)` | 逐行嵌套循环 O(M * N) | 转为向量化 `LeftSemi HashJoin`，近似 O(M + N) |

逻辑计划优化完毕后，下一步就是落地到多核 CPU 和异步流上执行。第 03 篇 [03-physical-plan-streams-and-partitioning.md](03-physical-plan-streams-and-partitioning.md) 将深入 `ExecutionPlan`、分区模型以及最新的 `EnsureRequirements` 物理优化器。


---

<a id="part-3"></a>

## 03. 物理计划、异步流与分区调度机制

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


---

<a id="part-4"></a>

## 04. 核心向量化算子剖析：Hash Join、聚合与外部排序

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


---

<a id="part-5"></a>

## 05. 内存池治理、磁盘溢写与 Parquet 多级裁剪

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


---

<a id="part-6"></a>

## 06. 扩展机制、生态实践与架构取舍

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


---

<a id="part-7"></a>

## 术语表：查询引擎与 Rust 异步核心概念速查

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

