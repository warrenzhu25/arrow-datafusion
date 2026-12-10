# 01. 端到端查询生命周期：从一条 SQL 到 Arrow RecordBatch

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
