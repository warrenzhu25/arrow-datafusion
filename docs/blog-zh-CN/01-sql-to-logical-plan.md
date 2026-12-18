# 01 从 SQL 到逻辑计划：词法语法解析、Schema 绑定与表达式树

当你把一条 SQL 字符串交给数据库时，在计算机眼里它只是一串毫无意义的 UTF-8 字节流。查询引擎做的第一件大事，就是把这串“人类自然语言风格的愿望单”，翻译成机器能够精确校验、等价推理和自动化改写的**结构化编译中间表示（IR，Intermediate Representation）**。

这一章，我们把 DataFusion 的整个前端链路彻底拆开：从 `SessionContext::sql` 接住字符串开始，经历 `sqlparser-rs` 词法语法解析、`SqlToRel` 关系代数翻译、`DFSchema` 元数据绑定、`Expr` 表达式树构建，直到 `Analyzer` 完成语义校验与隐式类型转换。读完本章，你将不用打开源码也能在脑海里还原出每个核心数据结构的真实模样。

---

## 一、零门槛前置背景：用编译器视角看懂 SQL 前端

哪怕你没有学过《编译原理》，也可以用“餐厅点菜与厨房派单”的直觉，迅速掌握四个高频核心概念。

### 1. 词法分析、语法分析与 AST（抽象语法树）

假设你在餐厅写了一张点菜单：“要一份微辣的宫保鸡丁，不要花生，再来两碗米饭。”
服务员的大脑会瞬间完成两步：

1. **词法分析（Tokenizing / Lexing）**：把连续字符切分成有意义的单词（Token），如 `SELECT`（关键字）、`user_id`（标识符）、`>`（运算符）、`100`（数字字面量）。
2. **语法分析（Parsing）**：按照 SQL 语法文法（Grammar）检查这些 Token 的排列顺序合不合法，并组装成一棵树——这就是 **AST（Abstract Syntax Tree，抽象语法树）**。

**AST 的核心特点是“只看语法，不懂语义”**。哪怕你写下：

```sql
SELECT age + 'hello' FROM non_existent_table WHERE 1 = 2;
```

只要括号配对、关键字顺序正确，AST 就能顺利生成。它根本不知道 `non_existent_table` 存不存在，也不知道 `age` 是整数而 `'hello'` 不能和整数相加。

### 2. 关系代数与 `LogicalPlan`（逻辑计划）

拿到语法树后，查询引擎必须把“怎么写出来的句子”翻译成“数学上要算什么”——这就是埃德加·科德（Edgar F. Codd）在 1970 年奠定的**关系代数（Relational Algebra）**。

SQL 的写法千奇百怪（子查询、CTE 即 `WITH` 公用表表达式、视图、别名、不同方言），但落到关系代数上，绝大多数分析查询都可以归约成少数几个标准算子的组合：

- **TableScan（扫描）**：从某张表读出原始数据。
- **Filter（选择 / σ）**：按布尔谓词筛掉不满足条件的行（对应 `WHERE` / `HAVING`）。
- **Projection（投影 / π）**：挑选需要的列，或计算派生表达式列（对应 `SELECT`）。
- **Join（连接 / ⋈）**：按连接条件把两张表拼在一起。
- **Aggregate（分组聚合 / γ）**：按 `GROUP BY` 键分组并计算 `SUM`/`COUNT`/`AVG` 等聚合值。
- **Sort / Limit**：按指定列排序并截取前 K 行。

由这些抽象节点拼成的树，就是 **LogicalPlan（逻辑计划）**。它严格只表达 **“要算什么（What）”**，绝不掺杂 **“怎么算（How）”**——它不关心底层文件是 Parquet 还是 CSV，也不关心 Join 到底走 Hash 还是排序归并，更不关心机器有 4 核还是 64 核。

### 3. `Expr`（表达式树）

`LogicalPlan` 搭的是“表级流水线骨架”，而挂在每个骨架节点内部的列级/行级计算公式，就是 **Expr（表达式树）**。例如 `o.amount * (1.0 - o.discount) > 50 AND o.status = 'PAID'` 本身就是一棵嵌套的树：

```text
                AND
               /   \
             >       =
           /   \   /   \
          *    50 status 'PAID'
        /   \
    amount   -
           /   \
         1.0  discount
```

叶子节点是列引用（`Column`）或字面量（`Literal`），内部节点是二元运算（`BinaryExpr`）或函数调用（`ScalarFunction`）。把公式也表示成树，优化器就能用同一套树遍历框架去折叠常量、化简布尔逻辑、甚至提取公共子表达式。

### 4. `SessionContext`、`SessionState` 与懒求值 `DataFrame`

在 DataFusion 里，用户写代码通常从三行开始：

```rust
let ctx = SessionContext::new();
let df = ctx.sql("SELECT ...").await?;   // 注意：此时尚未真正执行！
let batches = df.collect().await?;       // 此时才触发优化与流式执行
```

这三个角色分工极清晰：

- **`SessionContext`**：对外暴露的轻量会话句柄，内部通过 `Arc<RwLock<SessionState>>`（`Arc` 为多线程原子引用计数指针，`RwLock` 为并发读写锁）持有会话状态。它负责管理注册表、UDF、配置项和对象存储。
- **`SessionState`**：某次查询执行时的**不可变状态快照**（包含 `CatalogProviderList` 多目录列表、`ConfigOptions`、`Analyzer`、`Optimizer`、`QueryPlanner` 物理规划器接口、`RuntimeEnv` 持有内存池与磁盘/对象存储的运行时环境）。每次调用 `ctx.sql()` 时，会快速拍一份 `SessionState` 快照，确保查询执行过程中即使其他并发请求修改了会话配置或注册了新表，也不会干扰当前查询的确定性。
- **`DataFrame`**：懒求值（Lazy Evaluation）的查询构造器。调用 `ctx.sql(...)` 返回 `DataFrame` 时（除 `CREATE TABLE`、`SET` 等立即生效的 DDL 数据定义语言语句外），DataFusion **连优化器都还没跑，更没有读任何文件**——`DataFrame` 里只是安静地存着一份 `SessionState` 和未优化的 `LogicalPlan`。用户可以继续链式追加 `.filter(...)`、`.limit(...)`，直到真正调用 `.collect().await` 或 `.execute_stream().await` 时，整套优化与执行流水线才会被点燃。

---

## 二、现有方案的痛点与前端架构竞品对比

很多业务团队在自研查询引擎或 DSL 解释器时，最容易踩两个致命的架构坑：

1. **把语法解析与执行揉成一团**：拿到 AST 后直接一边递归遍历 AST 一边查表过滤。结果一旦业务需要支持 CTE（`WITH` 语句）、相关子查询、作用域别名消歧，或者想加一条“谓词下推”优化规则，整个代码瞬间沦为无法维护的意大利面条。
2. **SQL 与编程式 API（DataFrame）各自为政**：如果 SQL 走一套解析逻辑，DataFrame 走另一套执行逻辑，很快就会出现“同一个类型转换在 SQL 里能过，在 DataFrame 里报错”的割裂。

对比四大主流查询引擎在“前端到逻辑计划”的设计哲学：

| 引擎 | SQL 解析方案 | 逻辑计划层设计 | 多前端/自定义 DSL 扩展难度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 独立开源库 `sqlparser-rs`，通过 `SqlToRel` 翻译 | 独立 `datafusion-expr` crate（`LogicalPlan` + `Expr`），SQL 与 DataFrame 共享 | 极易：只需翻译出 `LogicalPlan`，即可 100% 复用后续优化与执行 |
| Apache Spark SQL | ANTLR4（开源语法解析器生成工具）生成 SQL Parser | Catalyst `LogicalPlan`（Scala Case Class 树），SQL 与 DataFrame 统一 | 较易：Catalyst 设计成熟，但强绑定 JVM 与 Scala 生态 |
| DuckDB | 改造自 PostgreSQL 的 C++ Parser（`libpg_query` 演进） | 内部 Bound Logical Plan，高度集成在 C++ 内核中 | 中等：PostgreSQL 方言兼容性极佳，但逻辑层不作为独立库对外暴露 |
| Meta Velox | 无内置 SQL 解析器 | 无独立逻辑计划层，直接接收外部引擎编译好的执行计划 | 需自行搭建前端与优化器（如配合 Presto 或 Substrait） |

DataFusion 前端最精妙的战略布局在于：**它把 `LogicalPlan` 做成了整个引擎的“通用普通话”**。无论是 SQL 文本、Rust DataFrame API、Python 接口、跨引擎标准协议 Substrait，还是 InfluxDB 3 的 **InfluxQL**、GreptimeDB 的 **PromQL**，只要上游写一个轻量翻译器吐出 `LogicalPlan`，后面的类型检查、近 30 条逻辑优化、物理规划和异步向量化执行全部“白嫖”复用！

---

## 三、核心内部结构与五步翻译流水线深度剖析

下面我们沿着一条 SQL 进入前端的真实轨迹，把五个关键组件的内部数据结构和设计权衡彻底讲透。

### 1. 词法与语法解析：`DFParser` 与 `sqlparser-rs`

DataFusion 没有把 SQL 解析器写死在核心库里，而是把通用 SQL 语法解析拆成了独立开源项目 **`sqlparser-rs`**，自身仅在 `datafusion/sql` 中做了一层薄包装 `DFParser`（用于支持 DataFusion 专属扩展语法，如 `CREATE EXTERNAL TABLE`、`COPY TO`、`EXPLAIN ANALYZE`）。

`SqlParserOptions` 中有几个在工程实践中非常关键的默认行为：

- **14 种内置方言（`sql_parser.dialect`）**：默认为 `Generic`，同时支持 `PostgreSQL`、`MySQL`、`Hive`、`SQLite`、`Snowflake`、`Redshift`、`MsSQL`、`ClickHouse`、`BigQuery`、`Ansi`、`DuckDB`、`Databricks`、`Spark`。切换方言会影响引号规则（反引号 vs 双引号）、标识符大小写折叠和特定语法糖。
- **递归深度防爆栈（`sql_parser.recursion_limit = 51`）**：面对机器生成的超深嵌套 SQL（例如几百层 `((...))` 或 `UNION`），解析器在递归深度超过阈值时直接返回语法错误，防止恶意查询把服务端线程栈打爆（Stack Overflow）。
- **字符串默认映射 `Utf8View`（`sql_parser.map_string_types_to_utf8view = true`）**：SQL 里的 `VARCHAR`、`TEXT`、`CHAR` 在规划期默认映射为 Arrow 的 `Utf8View` 而非传统的 `Utf8`，享受 12 字节内联与 4 字节前缀比较的加速红利。
- **默认 NULL 排序语义（`sql_parser.default_null_ordering = "nulls_max"`）**：遵循 PostgreSQL 惯例——升序（`ASC`）时 `NULL` 排在最后，降序（`DESC`）时 `NULL` 排在最前；同时可配置为 `nulls_min`、`nulls_first`、`nulls_last`。

### 2. 关系代数翻译：`SqlToRel` 与 `ContextProvider` 解耦

拿到 AST（`DFStatement`）后，`SessionState::statement_to_plan` 会构造 `SqlToRel`（意为 SQL to Relational Algebra，致敬 Java 生态著名的开源 SQL 优化框架 Apache Calcite），把语法树翻译成初始 `LogicalPlan`。

这里藏着一个极干净的解耦设计：**`datafusion/sql` 这个 crate 完全不依赖 `datafusion/core`，也不依赖任何物理执行代码！** 它是怎么做到的？

`SqlToRel` 并不直接持有 `SessionState`，而是只接收一个轻量级只读接口 **`ContextProvider`**。在翻译过程中，`SqlToRel` 只需要向 `ContextProvider` 提三个问题：

1. `get_table_source(name: TableReference)`：这张表（或视图）存在吗？它的 `TableSource`（提供 Arrow `Schema` 和下推能力声明）是什么？
2. `get_function_meta` / `get_aggregate_meta` / `get_window_meta`：SQL 里调用的 `SUM`、`COALESCE` 或自定义函数对应哪个 UDF 定义？
3. `options()`：当前会话的解析与类型配置是什么？

当遇到表名时，DataFusion 按三层命名空间 **`catalog.schema.table`** 解析（默认 `catalog = "datafusion"`，`schema = "public"`）。如果查到的是一个视图（View），`SqlToRel` 会直接把视图对应的子逻辑计划内联展开为 `SubqueryAlias`；对于 `WITH` CTE 和递归查询 `WITH RECURSIVE`，则分别展开为子查询或专门的 `LogicalPlan::RecursiveQuery`；如果是普通表，则生成一个 `LogicalPlan::TableScan` 节点。若 SQL 中出现未限定表名的歧义列（如 `SELECT id FROM orders JOIN users`），规划期会直接抛出 `SchemaError::AmbiguousReference` 错误；对于 `ORDER BY` 引用了未在 `SELECT` 中投影的列，`SqlToRel` 会先补齐该列再在外层投影裁掉。

值得一提的是，DataFusion 的 SQL 路径与 DataFrame API 底层共享同一套 **`LogicalPlanBuilder`** 构造器（通配符 `*` 也是在这一阶段展开为具体列清单）；同时社区还提供了反向的 **`Unparser`**（位于 `datafusion-sql`），可以把 `LogicalPlan` 重新反编译回不同方言的 SQL 文本——这正是多源联邦查询网关（把子计划下推给远端 PostgreSQL/MySQL/Snowflake 执行）的核心基础设施。

### 3. `LogicalPlan` 枚举与 `DFSchema`：为什么不用普通 Arrow Schema？

与 Spark Catalyst 采用 Scala Case Class（ADT 代数数据类型）树不同，DataFusion 把 `LogicalPlan` 设计为一个**封闭的 Rust `enum`**，核心变体一览：

```text
pub enum LogicalPlan {
    Projection(Projection),       // 选列与派生表达式计算
    Filter(Filter),               // WHERE / HAVING 过滤谓词
    Window(Window),               // 窗口函数 (OVER PARTITION/ORDER)
    Aggregate(Aggregate),         // GROUP BY + 聚合函数
    Sort(Sort),                   // ORDER BY 排序
    Join(Join),                   // Inner/Left/Right/Full/Semi/Anti
    Repartition(Repartition),     // 逻辑重分区提示
    Union(Union),                 // UNION / UNION ALL
    TableScan(TableScan),         // 表扫描 (projection/filters/fetch)
    EmptyRelation(EmptyRelation), // 空关系 (0/1 行, 如 SELECT 1+1)
    Subquery(Subquery),           // 子查询
    SubqueryAlias(SubqueryAlias), // 表/子查询别名包装
    Limit(Limit),                 // LIMIT / OFFSET
    Distinct(Distinct),           // SELECT DISTINCT
    Unnest(Unnest),               // 展开数组/List 列为多行
    RecursiveQuery(RecursiveQuery), // WITH RECURSIVE 递归 CTE
    Extension(Extension),         // 第三方自定义逻辑算子逃生舱
    // 此外还有 Values / Explain / Analyze / Dml / Ddl / Copy 等变体
}
```

这个设计有三大显著优势：
1. **编译期完备性检查**：Rust 编译器强制每个 `match` 处理所有变体，内核新增一种算子时，优化器里任何遗漏分支都会立刻编译报错，杜绝静默 Bug。
2. **`Arc<LogicalPlan>` 写时共享零拷贝**：每个节点的子节点都用 `Arc<LogicalPlan>`（原子引用计数指针）包裹。优化器只改写树的局部节点时，未改动的子树只需 `Arc::clone` 增加引用计数，完全不深拷贝整棵子树。
3. **`Extension` 逃生舱**：通过 `Arc<dyn UserDefinedLogicalNode>`，第三方项目（如 GreptimeDB 的时序降采样算子）可以无缝把自定义逻辑节点插进树里，同时完全享受 `TreeNode` 遍历框架。

**另一个关键结构是 `DFSchema`（DataFusion Schema）**。为什么逻辑层不直接用 Arrow 的 `arrow::datatypes::Schema`，而要专门封装一个 `DFSchema`？

想象下面这条极其普通的自连接查询：

```sql
SELECT o.id, u.id FROM orders o JOIN users u ON o.user_id = u.id;
```

在 Arrow `Schema` 里，字段只有名字 `id` 和数据类型 `Int64`，如果把两张表的字段拼在一起，就会出现两个完全同名的 `id`，根本分不清哪个属于 `orders`、哪个属于 `users`！

`DFSchema` 专门解决了三个逻辑编译期难题：
- **表限定名（Qualifier）**：每个字段都附带可选的 `Option<TableReference>`，因此 `o.id` 和 `u.id` 在 `DFSchema` 中是两个清晰可区分的合法列。
- **元数据与可空性追踪**：精确记录每列是否允许 `NULL`（`nullable`），供后续优化器做空值消除（例如若列非空，则 `col IS NOT NULL` 直接化简为 `true`）。
- **函数依赖（`FunctionalDependencies`）**：当表在 DDL 中显式声明了 `PRIMARY KEY`/`UNIQUE` 约束，或自定义数据源通过 `TableProvider::constraints()` 上报唯一键约束时（DataFusion 不会自动猜测推断），`DFSchema` 会追踪主键/唯一键决定关系（例如 `users.id → users.region`），让优化器允许在 `GROUP BY u.id` 时合法引用函数依赖列并简化分组键。

### 4. `Expr` 表达式树与相关子查询占位符

逻辑计划节点内部的计算公式由 `Expr` 枚举承载，核心变体包括：

- **基础项**：`Column(Column)`（带可选表限定名的列引用）、`Literal(ScalarValue, Option<FieldMetadata>)`（常量字面量）、`Placeholder(Placeholder)`（参数化查询占位符如 `$1`，用于 `PREPARE`/`EXECUTE`）、`Alias(Alias)`（如 `SUM(...) AS net_revenue`）。
- **运算与控制流**：`BinaryExpr`（`+`、`*`、`>`、`AND`、`OR` 等）、`Not`、`IsNull`、`IsNotNull`、`Between`、`Case`（`CASE WHEN ... THEN ... ELSE ... END`）、`InList`、`GroupingSet`（`ROLLUP`/`CUBE`）、`Unnest`。
- **类型转换**：`Cast`（转换失败报错）与 `TryCast`（转换失败返回 `NULL`，绝不中断查询）。
- **函数调用**：`ScalarFunction`、`AggregateFunction`、`WindowFunction`。
- **子查询与外层引用**：`Exists`、`InSubquery`、`ScalarSubquery`、`SetComparison`，以及极为精妙的 **`OuterReferenceColumn(FieldRef, Column)`**。

为什么要专门发明 `OuterReferenceColumn`？看一条相关子查询：

```sql
SELECT u.name FROM users u
WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id);
```

在翻译内层子查询 `FROM orders o WHERE o.user_id = u.id` 时，`u.id` 并不在 `orders` 的 `DFSchema` 里。如果找不到列就直接报错，相关子查询就无法编译；于是 `SqlToRel` 会向上查找外层作用域，发现 `u.id` 属于外层 `users` 表，便把它专门标记为 `OuterReferenceColumn(Arc::new(Field::new("id", Int64, false)), Column::from("u.id"))`。这个标记就像一面醒目的小红旗，第 02 章的去相关优化规则（`DecorrelatePredicateSubquery`）看到它，就能精准识别外层依赖，把 O(M × N) 的嵌套循环彻底改写成 O(M + N) 的 `LeftSemi HashJoin`（左半连接，只返回左表中在右表存在匹配的行且不重复输出）！

### 5. `Analyzer`（语义分析器）：为什么与 `SqlToRel` 拆成两阶段？

很多初学者会疑惑：既然 `SqlToRel` 已经查了 Catalog 拿到了每列的类型，为什么不顺手把 `o.amount * (1.0 - o.discount)` 的隐式类型转换（比如把 `Int64` 和 `Float64` 统一转成 `Float64`）也做了？

DataFusion 刻意把 **翻译（`SqlToRel`）** 和 **语义分析（`Analyzer`）** 拆成严格分离的两阶段，核心原因有两个：

1. **多入口绝对一致**：记住 DataFusion 不仅接受 SQL，还接受 Rust DataFrame API、Python API 和 Substrait 反序列化。如果把类型检查和隐式强转写在 `SqlToRel` 里，那通过 DataFrame 拼出来的 `LogicalPlan` 就会绕过这些检查！把它们统一收口到 `Analyzer` 后，无论 `LogicalPlan` 从哪条路进来，都必须经过同一道“安检门”。
2. **正确性（Analyzer）与性能（Optimizer）解耦**：`Analyzer` 负责**语义正确性**，所有规则必须全部执行成功，不允许跳过；而后面的 `Optimizer` 负责**等价性能优化**。

`Analyzer` 内置的默认规则非常精炼（注意：通配符 `*` 展开已提前在 `SqlToRel` / `LogicalPlanBuilder` 完成）：
- **`ResolveGroupingFunction`**：解析并校验 `GROUPING(...)` 函数与 `GROUP BY` / `GROUPING SETS` / `ROLLUP` / `CUBE` 的列合法性。
- **`TypeCoercion`（核心）**：按照统一的类型提升矩阵，在算术、比较、`UNION`、`IN`、`CASE WHEN` 和函数调用中自动插入 `Expr::Cast`。例如当一侧为 `Int64`（或 128 位高精度定点数 `Decimal128`）而另一侧为 `Float64` 时，`TypeCoercion` 会自动插入 `Cast(... AS Float64)`，保证下游向量化内核永远拿到类型严格对齐的 Arrow 数组。
- **函数重写（`ApplyFunctionRewrites`）**：若会话注册了扩展语法重写器（如特定操作符映射为内置函数），在此阶段统一展开。
- **内置计划合法性巡检（`check_plan` / `check_subquery_expr`）**：在所有 Analyzer 规则跑完后自动执行，校验标量子查询是否只返回 1 列、聚合函数是否被错误嵌套（如 `SUM(COUNT(x))`）、`WHERE` 子句是否非法包含了聚合函数。

提示：在任意 SQL 前加上 **`EXPLAIN VERBOSE`**（详细计划诊断命令），DataFusion 会把 `initial_logical_plan`、每一条 `Analyzer` 与 `Optimizer` 规则改写后的中间计划逐一打印出来，是理解前端编译与排障的最佳显微镜。

---

## 四、全链路手把手追踪：解剖贯穿全书的实战 SQL

现在，让我们把第 00 章约定好的电商分析 SQL 放进 DataFusion 前端，一步步看它如何“脱水变身”：

```sql
SELECT
    u.region,
    COUNT(DISTINCT o.order_id) AS order_cnt,
    SUM(o.amount * (1.0 - o.discount)) AS net_revenue
FROM orders o
JOIN users u ON o.user_id = u.id
WHERE o.order_date >= DATE '2026-01-01'
  AND o.status = 'PAID'
  AND u.tier = 'VIP'
  AND o.amount > 10 * 5
GROUP BY u.region
ORDER BY net_revenue DESC
LIMIT 10;
```

假设表结构如下：
- `orders`（50 列）：`order_id: Int64`, `user_id: Int64`, `amount: Int64`, `discount: Float64`, `status: Utf8View`, `order_date: Date32`（32 位整型天数日期）, ...
- `users`（30 列）：`id: Int64`, `region: Utf8View`, `tier: Utf8View`, ...

### 第 1 步：`DFParser` 解析为 AST

`sqlparser-rs` 把 SQL 文本拆解成 `Statement::Query`，其中 `SetExpr::Select` 里按 SQL 书写顺序原样挂着 `projection`（3 个表达式）、`from`（`orders o JOIN users u`）、`selection`（4 个 `AND` 连接的 `WHERE` 表达式）、`group_by`（`u.region`），外层 `Query` 挂着 `order_by`（`net_revenue DESC`）和 `limit`（`10`）。注意此时 `10 * 5` 仍是未计算的二元表达式，`net_revenue` 在 `ORDER BY` 中还是一个未绑定的标识符。

### 第 2 步：`SqlToRel` 查 Catalog 翻译为未校验 `LogicalPlan`

`SqlToRel` 按照 SQL 标准的逻辑求值顺序（`FROM/JOIN` → `WHERE` → `GROUP BY/AGG` → `SELECT` → `ORDER BY` → `LIMIT`），自底向上拼出初始逻辑计划树：

```text
Limit: skip=0, fetch=10
  └── Sort: net_revenue DESC NULLS FIRST
        └── Projection: u.region,
              COUNT(DISTINCT o.order_id) AS order_cnt,
              SUM(o.amount * (1.0 - o.discount)) AS net_revenue
              └── Aggregate: groupBy=[[u.region]],
                    aggr=[[COUNT(DISTINCT o.order_id),
                           SUM(o.amount * (1.0 - o.discount))]]
                    └── Filter: o.order_date >= DATE '2026-01-01'
                          AND o.status = 'PAID' AND u.tier = 'VIP'
                          AND o.amount > 10 * 5
                          └── Inner Join: o.user_id = u.id
                                ├── SubqueryAlias: o
                                │     └── TableScan: orders (50 列)
                                └── SubqueryAlias: u
                                      └── TableScan: users  (30 列)
```

仔细看这棵刚翻译出来的朴素逻辑树，有两个极其值得注意的细节：
1. **虽然 `SELECT` 写在 SQL 第一行，但在树里 `Projection` 在 `Aggregate` 之上、`Sort` 之下**。并且 `ORDER BY net_revenue` 引用了 `SELECT` 里的别名，所以 `Sort` 必须位于 `Projection` 之上。
2. **极其臃肿**：此刻 `orders` 和 `users` 还是全量 50 列和 30 列扫描，过滤条件高高挂在 `Join` 之上，`10 * 5` 也没化简。但没关系——这正是前端“只求语义忠实、不管优化”的职责所在。

### 第 3 步：`Analyzer` 补齐类型强转与语义校验

当 `SessionState::optimize` 启动 `Analyzer` 后，树上发生三处关键变化：

1. **算术与比较类型对齐（`TypeCoercion`）**：
   - `o.amount` 是 `Int64`，而 `1.0 - o.discount` 是 `Float64`，因此自动改写为：`CAST(o.amount AS Float64) * (Float64(1.0) - o.discount)`。
   - `o.status = 'PAID'` 中，左侧是 `Utf8View`，右侧字符串字面量自动对齐为 `Utf8View("PAID")`。
   - `10 * 5` 中两个整数字面量对齐为 `Int64(10) * Int64(5)`，与 `o.amount: Int64` 类型一致。
2. **明确每层 `DFSchema`**：
   - `Join` 节点输出 80 列（50 列带限定名 `o`，30 列带限定名 `u`）；
   - `Aggregate` 节点输出 3 列（`u.region: Utf8View`, `COUNT(DISTINCT o.order_id): Int64`, `SUM(...): Float64`）；
   - `Projection` 将后两列重命名为别名 `order_cnt` 和 `net_revenue`。
3. **语义安全通过**：校验确认 `u.region` 在 `GROUP BY` 中，聚合函数未嵌套，无未定义列。

至此，一棵**100% 合法、类型严丝合缝、但尚未瘦身**的 `LogicalPlan` 就正式交棒给了下一站——查询优化器。

---

## 五、性能收益、工程实践与适用边界

### 设计带来的核心收益

- **极低编译延迟**：相比 JVM 引擎（如 Spark）首次解析与类加载动辄数百毫秒的预热抖动，Rust 实现的 `sqlparser-rs` + `SqlToRel` + `Analyzer` 对常规分析 SQL 的编译耗时通常在 **0.2–2 ms**（注：包含十余张表 Join 或深层 CTE 的 TPC-DS（业界标准的决策支持型数仓基准测试集）级超复杂查询可能需要数十毫秒，可通过 `EXPLAIN ANALYZE` 精确观测），非常适合高并发短查询场景。
- **零成本接入多查询语言**：因为 `LogicalPlan` 与 SQL 彻底解耦，团队可以轻松在 DataFusion 之上嫁接 PromQL、InfluxQL、GraphQL（开源图式 API 查询语言）或业务专属 JSON 查询 DSL，直接继承整套后端优化器与向量化执行引擎。
- **编译期防错**：`DFSchema` 限定名机制与独立 `Analyzer` 阶段，把大量可能引起运行时崩溃的类型不匹配与歧义列问题提前拦截在编译期。

### 生产落地时的四个常见边界与避坑点

1. **外部 Catalog 元数据网络延迟**：DataFusion 默认内置的是轻量级内存目录（`MemoryCatalogProvider`）。如果你的表元数据存在远程 Hive Metastore、AWS Glue 或 Iceberg REST Catalog（三大主流数据湖元数据目录服务），每次 `SqlToRel` 查表都发一次远程 RPC 会把 1 ms 的编译拖成 200 ms。生产环境必须在自定义 `CatalogProvider` / `SchemaProvider` 中加上带 TTL（生存时间，Time To Live，即缓存过期时长）的本地元数据缓存。
2. **SQL 方言差异与标识符大小写**：默认 `enable_ident_normalization = true` 会把未加双引号的标识符全部转成小写（遵循 PostgreSQL 风格）。如果你的 Parquet 文件或上游系统列名是大小写敏感的驼峰命名（如 `userId`），在 SQL 中需要写成 `"userId"`，或在配置中显式关闭归一化。
3. **`Utf8View` 与老旧 UDF 的兼容性**：DataFusion 57 默认将字符串映射为 `Utf8View`。如果你自己编写的自定义 `ScalarUDFImpl` 只匹配了 `DataType::Utf8` 而没处理 `DataType::Utf8View`，运行时会报类型不匹配——务必在 UDF 签名中优先支持 `Utf8View` 或使用 `Coercion` 声明。
4. **超复杂机器生成 SQL 的解析上限**：某些 BI（商业智能，Business Intelligence，如报表分析工具）工具会生成包含数百层嵌套 `OR` / `UNION` 的 SQL，可能触发默认的 `sql_parser.recursion_limit = 51`。按需调大该参数，并确保开启了 `recursive_protection` feature 防止栈溢出。

---

拿到类型完备的 `LogicalPlan` 后，真正的“百倍加速魔法”才刚刚拉开帷幕。下一章 [02-query-optimizer-magic.md](02-query-optimizer-magic.md) 我们将深入 DataFusion 的逻辑优化器（RBO 不动点引擎）、`TreeNode` 零拷贝树重写框架以及 Parquet `PruningPredicate` 区间裁剪魔法。
