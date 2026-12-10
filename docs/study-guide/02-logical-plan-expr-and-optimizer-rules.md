# 02. 逻辑计划、表达式树与逻辑优化器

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
