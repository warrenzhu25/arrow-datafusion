# 02 查询优化器的魔法：RBO 不动点引擎、核心改写规则与 Parquet 五级裁剪

SQL 是一门声明式语言——你只负责告诉引擎“我要什么结果”，而不用操心“先过滤还是先连接、先读哪几列、要不要跳过无关文件”。如果引擎老老实实照着 SQL 的字面结构执行，一条查询扫描 500 GB 数据、跑上十分钟是家常便饭；但经过**查询优化器**的一连串等价变换，同一条 SQL 往往只需读取几百 MB 数据、几百毫秒就能出结果——性能差距高达 **100× 甚至 1000×**。

这种百倍加速几乎不靠换更快的 CPU，全靠优化器把“无效工作”在执行前就彻底砍掉。这一章，我们深入 DataFusion 的逻辑优化引擎（`datafusion-optimizer`）和数据裁剪引擎（`datafusion-pruning`），把 `TreeNode` 重写框架、不动点迭代调度器、六大王牌改写规则以及 Parquet 五级裁剪漏斗的内部机理彻底讲透。

---

## 一、零门槛前置背景：RBO、CBO 与千倍 I/O 缩减算术

### 1. RBO（基于规则）vs CBO（基于代价）

现代查询优化器按决策方式分为两大流派：

- **RBO（Rule-Based Optimizer，基于规则的优化器）**：手握几十条“永远成立的数学等价定律”（例如先过滤再连接一定比先连接再过滤处理的行更少、只读 4 列一定比读 50 列快），按规则反复改写逻辑计划树。它不依赖复杂的数据分布直方图，极其稳健、预测性强。
- **CBO（Cost-Based Optimizer，基于代价的优化器）**：根据表的行数、列直方图、NDV（Number of Distinct Values，唯一值基数）和 CPU/IO 代价模型，枚举多种等价执行计划（尤其是多表 Join 顺序和物理算法），估算每种方案的综合成本，挑出理论代价最低的一个。

很多工程师以为“CBO 一定比 RBO 高级”，但在云原生数据湖场景下，纯 CBO 面临一个极其现实的痛点：**维护精准统计信息的成本极高，且统计信息极易过期**。当数据以 Parquet 文件形式随时在 S3 上增删时，根本没有传统数据库那种集中维护的精确直方图；一旦基数估算（Cardinality Estimation）偏差一个数量级，激进的 CBO 反而会选出灾难性的执行计划。

因此，DataFusion 走了一条非常务实的路线：**逻辑层以极致扎实、高度模块化的 RBO 为核心，辅以基于文件统计信息的轻量级物理代价决策（如 `JoinSelection`、`join_reordering`）**。

### 2. 四大瘦身魔法的精确 I/O 算术

回到我们贯穿全书的 500 GB `orders` 表（50 列，10 亿行，按天分区，存有 2024–2026 年共 3 年数据）：

1. **列裁剪（Projection Pushdown）**：SQL 只用到 `orders` 里的 **6 列**（`order_id`、`user_id`、`amount`、`discount`、`status`、`order_date`），其余 44 列完全不读不解压。扫描量立刻从 **500 GB → 约 60 GB**（缩减 8.3×）。
2. **谓词下推（Predicate Pushdown）+ 分区剪枝**：把 `o.order_date >= DATE '2026-01-01'` 推到 `TableScan` 层，直接跳过 2024 和 2025 两年的分区目录（3 年留 1 年）。扫描量从 **60 GB → 约 20 GB**（再缩减 3×）。
3. **常量折叠（Constant Folding）**：把 `o.amount > 10 * 5` 在查询规划期提前算成 `o.amount > 50`，避免对 10 亿行重复计算乘法，同时使该条件可以被底层的统计信息裁剪器直接识别。
4. **Parquet 统计信息与页级裁剪（Statistics & Page Index Pruning）**：利用每个 Row Group 和 Data Page 的 `min`/`max` 跳过大量不满足 `status = 'PAID'` 或 `amount > 50` 的数据块，再加上第 04 章会讲到的运行时动态过滤，实际网络读取量常可压到几百 MB——总 I/O 缩减轻松达到 **数百倍**！

---

## 二、主流查询引擎优化器路线对比

| 引擎 | 优化器核心架构 | 多表 Join 重排与代价模型 | 自定义规则扩展难度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | RBO 不动点引擎 + 轻量统计信息 + 独立物理优化器 | 支持基础 `join_reordering` 与基于统计的物理选型，保持架构克制 | 极易：实现 `OptimizerRule` 或 `PhysicalOptimizerRule`（物理优化规则接口）插入管线 |
| Apache Spark SQL | Catalyst（RBO）+ 可选 CBO（需手动 `ANALYZE TABLE`） | RBO 极成熟；CBO 依赖 Hive Metastore 统计信息 | 较易：支持注入自定义 Catalyst Rule |
| DuckDB | 规则化多 Pass 优化器 + DPhyp 超图动态规划 | 单机多表 Join 顺序搜索（DPhyp + 贪心回退）极强，针对本地列存深度调优 | 较难：优化器紧耦合在 C++ 内核中 |
| ClickHouse | 新版 Analyzer + RBO 优化器 | 强项在单宽表 MergeTree 主键索引与稀疏索引裁剪 | 较难：偏向完整单体数据库产品 |

DataFusion 作为“数据库底座”，面对的数据源千奇百怪（有的带完整 Parquet 统计信息，有的只是实时内存队列或外部 RPC 接口）。把 RBO 做到极度干净、模块化，并允许数据库厂商（如 GreptimeDB、InfluxDB）往优化流水线里插拔自己的领域规则，正是它最聪明的工程取舍。

---

## 三、逻辑优化器内核架构深度剖析

不讲“请自行翻看源码”，我们直接把 DataFusion 优化器最核心的三大引擎拆开来看。

### 1. `TreeNode`：驱动整座引擎的零拷贝树重写发动机

在查询引擎里，优化规则本质上就是“遍历一棵树，找到符合模式的子树，替换成更优的新子树”。如果每条规则都手写几十行递归 `match`，不仅极易漏掉子节点，还会在没有命中改写时制造大量无意义的 `clone`。

DataFusion 在 `datafusion/common` 中抽象了一套统一的 **`TreeNode` Trait**，被引擎里四大核心树结构共同实现：`LogicalPlan`、`Expr`、`Arc<dyn ExecutionPlan>`、`Arc<dyn PhysicalExpr>`（物理层直接对 Arrow 数组求值的表达式接口）。它的核心机制由三个精巧原语构成：

1. **所有权驱动的写时共享重写（`Transformed<T>`）**：
   改写方法（`transform_down` 自顶向下、`transform_up` 自底向上、`rewrite`）接管节点的所有权，返回一个包装结构体 `Transformed { data: T, transformed: bool, tnr: TreeNodeRecursion }`。如果某棵子树完全没有命中优化规则（`transformed == false`），框架直接把原节点原样归还，不发生分配；当节点需要修改且其 `Arc` 引用计数唯一时，通过 `Arc::unwrap_or_clone` 原地复用（仅在共享引用时克隆）。
2. **精细的遍历流控制（`TreeNodeRecursion`）**：
   每个回调可以返回三个信号之一：
   - `Continue`：继续遍历子节点或兄弟节点；
   - `Jump`：跳过当前节点的全部子树（例如发现某个 `Filter` 已经是 `WHERE false`，直接整棵子树换成空表，无需再往下遍历）；
   - `Stop`：立刻终止整棵树的遍历。
3. **防爆栈保护（`recursive_protection` feature）**：
   在 `TreeNode::visit` 等递归入口上挂有 `#[cfg_attr(feature = "recursive_protection", recursive::recursive)]` 宏（默认开启，可按需配置）。当遇到机器生成的超深嵌套 `AND` / `OR` 表达式时，如果当前线程栈剩余空间不足，运行时会自动在堆上动态扩展栈帧，有效防护 Stack Overflow 崩溃。

### 2. `Optimizer` 与 `OptimizerRule`：不动点迭代调度器

每条逻辑优化规则只需实现 `OptimizerRule` Trait 的三个方法：

- `name(&self) -> &str`：规则名（运行 `EXPLAIN VERBOSE` 时，每一条规则改写前后的计划都会按此名字打印出来，极利于排障）。
- `apply_order(&self) -> Option<ApplyOrder>`：
  - 返回 `Some(ApplyOrder::TopDown)` 或 `Some(ApplyOrder::BottomUp)` 时，`Optimizer` 调度器自动调用 `TreeNode` 帮你递归遍历每个节点，规则作者只需写“单个节点怎么改”（例如 `PushDownFilter` 返回 `Some(ApplyOrder::TopDown)`，并在单个节点内部自行处理跨层下推）；
  - 返回 `None` 时，表示规则自己接管整棵树的遍历（例如 `OptimizeProjections` 需要携带跨层列需求上下文自顶向下传播，因此返回 `None`）。
- `rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>>`：核心改写逻辑。

**为什么需要多轮“不动点迭代（Fixed-Point Iteration）”？**
因为优化规则之间存在连锁反应！例如：
- 第 1 轮：`SimplifyExpressions` 把 `WHERE a = 1 AND 1 = 2` 化简为 `WHERE false`；
- 紧接着：`EliminateFilter` 把它改写为 `EmptyRelation`；
- 再紧接着：`PropagateEmptyRelation` 把空表向上穿过 `Join`，把整棵 `Inner Join` 子树直接消灭！
- 又比如：`DecorrelatePredicateSubquery` 把 `EXISTS` 子查询改写成 `LeftSemi Join` 之后，原本藏在子查询里的过滤条件暴露了出来，下一轮 `PushDownFilter` 就能把它继续推到底层 `TableScan`！

`Optimizer::optimize` 会按预设顺序依次跑完所有规则；只要某一轮里有任意规则返回 `Transformed::yes`，就开启下一轮，直到整轮没有任何变化（达到**不动点**），或达到 `optimizer.max_passes` 上限（**默认值为 `3`**）。并且，每条规则执行完毕后，调度器还会自动执行 **Schema 不变性断言校验**（`optimizer.skip_failed_rules` 默认为 `false`）：一旦自定义规则写出破坏输出 Schema 的 Bug，会在查询优化阶段立即返回 `Err`，而不会悄悄算错数据。

### 3. 内置规则流水线的排兵布阵（为什么顺序如此讲究？）

DataFusion 57 的默认逻辑优化流水线按严格顺序排列了约 27 条规则，大致分为五个逻辑梯队：

```text
梯队 1：结构归一化与表达式化简
  RewriteSetComparison → OptimizeUnions → UnionsToFilter →
  SimplifyExpressions (常量折叠/布尔化简) → ReplaceDistinctWithAggregate

梯队 2：子查询去相关与等值连接提取
  EliminateJoin → DecorrelatePredicateSubquery → ScalarSubqueryToJoin →
  DecorrelateLateralJoin → ExtractEquijoinPredicate

梯队 3：死分支剪枝、笛卡尔积消除与外连接降级
  EliminateDuplicatedExpr → EliminateFilter → EliminateCrossJoin →
  EliminateLimit → PropagateEmptyRelation → FilterNullJoinKeys →
  EliminateOuterJoin

梯队 4：下推黄金组合（单轮内最大化收敛效率）
  PushDownLimit  ──► 先推 Limit，为后续 Filter 下推留出更简洁结构
  PushDownFilter ──► 拆分 AND 谓词，一路推向 TableScan

梯队 5：聚合重写、公共子表达式消除与最终列裁剪
  EliminateAggregateDistinct → SingleDistinctToGroupBy →
  EliminateGroupByConstant → CommonSubexprEliminate (CSE) →
  ExtractLeafExpressions → PushDownLeafProjections →
  OptimizeProjections (放末尾：把前面所有改写后不再需要的列一网打尽!)
```

> **图注（首次出现术语速览）**：`Equijoin`（等值连接，如 `a.id = b.id`）；`LateralJoin`（横向关联连接，允许右表子查询引用左表当前行）；`CSE`（Common Subexpression Elimination，公共子表达式消除，下文详述）。

每条优化规则本身都是严格保语义的，规则顺序影响的是**收敛速度与有限轮次（`max_passes = 3`）内的最终计划质量**，而非正确性：
- **为什么把 `EliminateOuterJoin` 放在 `PushDownFilter` 之前？** 假设 SQL 是 `SELECT * FROM orders o LEFT JOIN users u ON o.user_id = u.id WHERE u.tier = 'VIP'`。对于左外连接，未匹配行的 `u.tier` 一定是 `NULL`，而 `NULL = 'VIP'` 为假，所以未匹配行最终都会被 `WHERE` 扔掉——这意味着该 `LEFT JOIN` 在数学上等价于 `INNER JOIN`。先降级成 `INNER JOIN`，同一轮里的 `PushDownFilter` 就能直接把 `u.tier = 'VIP'` 推到右表扫描层，不必等到下一轮迭代。
- **为什么把 `PushDownLimit` 放在 `PushDownFilter` 之前？** 因为 `Filter` 不能越过 `Limit` 下推，先让 `PushDownLimit` 把能下沉的 `Limit` 归位，可以减少无谓的迭代轮次。

### 4. 六大王牌逻辑优化规则精讲

1. **`SimplifyExpressions`（表达式化简与常量折叠）**
   - 常量折叠：`10 * 5` → `50`，`DATE '2026-01-01' + INTERVAL '7 days'` → `DATE '2026-01-08'`。
   - 布尔代数化简：`x AND true` → `x`、`x AND false` → `false`、`NOT (a > 5)` → `a <= 5`。
   - 区间与保证分析（Guarantee Analysis）：发现 `a > 5 AND a > 10` 直接合并为 `a > 10`；若 `DFSchema` 标明某列不可为空，直接把 `col IS NOT NULL` 化简为 `true`。
2. **`PushDownFilter`（谓词下推）**
   - 先把 `WHERE` 谓词按 `AND` 拆成多个独立合取子句，逐一向下试探：
     - 穿过 `Projection`：把别名替换回原始表达式；
     - 穿过 `Join`：只引用左表列的条件推给左子树，只引用右表列的推给右子树，同时引用两侧列的留在 `Join.filter`（若为等值条件则由 `ExtractEquijoinPredicate` 提进 `Join.on`）；
     - 穿过 `Aggregate`：只引用 `GROUP BY` 键的 `HAVING` 条件直接下推到聚合之前，提前砍掉原始行；
     - 抵达 `TableScan`：调用 `TableProvider::supports_filters_pushdown`，根据数据源返回的三态结果决定去留——`Exact`（数据源保证精确过滤，删掉外层 `Filter`）、`Inexact`（数据源仅能粗筛，既塞进 `TableScan.filters` 又保留外层 `Filter` 兜底）、`Unsupported`（保留外层 `Filter`）。
3. **`OptimizeProjections`（投影下推与死列裁剪）**
   - 自顶向下维护每个节点向上游索要的列索引集合 `required_indices`。
   - 不仅把不用的列一路剪到底层 `TableScan.projection`，还会合并连续的 `Projection` 节点、消除只做原样透传的空投影，使 `Join` 输出只保留必要列（到了物理优化阶段，物理规则 `ProjectionPushdown` 会进一步把投影嵌入 `HashJoinExec.projection`，避免连接后先拼出宽表再丢弃）。
4. **`CommonSubexprEliminate`（CSE，公共子表达式消除）**
   - 面对 `SELECT a * (1 - d), a * (1 - d) * 0.1 FROM orders`，CSE 为每个子表达式生成结构哈希，统计出现频次。对出现超过 1 次的表达式，在下方插入一层 `Projection` 先算好并赋予临时列别名，上层直接引用该列。
   - **安全铁律**：严格检查函数的易变性（`Volatility`），绝不会合并 `Volatile` 函数（如 `random()`、`uuid()`）；同时对 `CASE`、`AND`/`OR` 等短路求值分支内的子表达式不做盲目提取，防止原本不会执行的除零分支被提前求值报错。
5. **`DecorrelatePredicateSubquery` & `ScalarSubqueryToJoin`（子查询去相关）**
   - 相关子查询如果按嵌套循环执行，复杂度是灾难性的 O(M × N)。去相关规则识别第 01 章标记的 `OuterReferenceColumn`，把子查询拉平为向量化集合连接：
     - `EXISTS` / `IN` → `LeftSemi Join`
     - `NOT EXISTS` / `NOT IN` → `LeftAnti Join`（左反连接，仅保留左表中在右表无匹配的行；针对 `NOT IN` 棘手的 SQL 三值 NULL 语义——只要子查询结果里含一个 `NULL`，`x NOT IN (...)` 恒不为真——配合 `HashJoinExec` 的 NULL-aware 机制精确处理）
     - 标量子查询（如 `SELECT (SELECT MAX(x) FROM b WHERE b.id = a.id) FROM a`）→ 按关联键聚合后转为 `Left Join`。
6. **`SingleDistinctToGroupBy`（单列 `COUNT(DISTINCT)` 改写）**
   - 我们的实战 SQL 里有一项 `COUNT(DISTINCT o.order_id)`。如果直接跑单层分组聚合，必须在内存里为每个 `region` 维护一个巨大的 `HashSet<order_id>`，且无法有效做两阶段局部压缩。
   - `SingleDistinctToGroupBy` 会把它巧妙改写成**两层 `Aggregate`**：
     - 内层先按 `(u.region, o.order_id)` 做分组去重（同时顺带算出部分 `SUM`）；
     - 外层再按 `u.region` 对去重后的行直接做普通 `COUNT(o.order_id)`！
   - 这样一来，昂贵的去重工作就可以通过两阶段 `Partial → FinalPartitioned`（先各分区局部预聚合，再按分组键重分区汇总最终结果）在 16 个 CPU 核心上完全并行化，还能享受溢写落盘保护！

---

## 四、Parquet 五级裁剪漏斗与 `PruningPredicate` 黑科技

逻辑优化器把过滤条件下推到 `TableScan` 后，接力棒交给了底层数据源扫描器（`DataSourceExec` + `ParquetSource`）。

一个 Parquet 文件并不是一整块铁板，而是按层级切分的：**文件（File） → 行组（Row Group，通常几十万到 100 万行） → 列块（Column Chunk） → 数据页（Data Page，默认约 20,000 行或 1 MB）**。文件末尾的 Footer（元数据尾区）记录了每个 Row Group 的 `min`、`max`、`null_count` 以及指向文件主体中 **Page Index（ColumnIndex/OffsetIndex）** 和可选 **Bloom Filter**（布隆过滤器，一种极省内存的概率型数据结构，可快速判定某值“一定不存在”以跳过整个数据块）的字节偏移。

DataFusion 的 `ParquetOpener` 与 `ParquetAccessPlan` 沿着**五级漏斗**层层拦截无效数据：

```text
下推谓词: order_date >= '2026-01-01' AND status = 'PAID' AND amount > 50
   │
   ▼ [第 1 级] 分区目录与文件级裁剪 (ListingTable / FilePruner)
   │  直接跳过 order_date < '2026-01-01' 的全部 Hive 分区目录和文件
   ▼ [第 2 级] Row Group 统计信息裁剪 (RowGroupAccessPlanFilter)
   │  读 Footer 中每个 Row Group 的 min/max/null_count，整块跳过无关行组
   ▼ [第 3 级] Row Group Bloom Filter 裁剪 (bloom_filter_on_read=true)
   │  高基数等值查询 (如 user_id=42891)，布隆过滤器判否直接整块跳过
   ▼ [第 4 级] Page Index 页级裁剪 (enable_page_index=true)
   │  读 ColumnIndex/OffsetIndex 生成 RowSelection，仅发命中 Range GET
   ▼ [第 5 级] 行级过滤与延迟物化 (RowFilter / pushdown_filters)
      先只解码过滤列算出布尔掩码，再按掩码只解码命中行的其他投影列！
```

> **图注（首次出现术语速览）**：`Hive 分区`（按目录路径如 `order_date=2026-01-01/` 组织的分区布局）；`RowSelection`（记录哪些行需解码、哪些行需跳过的行选择掩码）；`Range GET`（仅拉取对象存储特定字节区间的 HTTP 请求）。

### 核心引擎：`PruningPredicate` 如何把任意 SQL 谓词变成向量化区间公式？

你可能会问：用户写的 `WHERE` 条件千变万化，比如 `amount > 50 AND (status = 'PAID' OR discount IS NULL)`，而 Parquet 只存了每个块的 `min`、`max`、`null_count`，引擎怎么自动判断一个块“绝对不可能包含匹配行”？

答案就是 `datafusion-pruning` crate 里的 **`PruningPredicate`**。它在查询规划期把用户输入的布尔表达式自动改写成**关于 `min`、`max`、`null_count` 的等价区间判定公式**：

| 原始 SQL 谓词 | `PruningPredicate` 自动改写后的统计判定公式 | 返回 `false` 时的数学含义 |
| :--- | :--- | :--- |
| `amount > 50` | `amount_max > 50 AND amount_null_count != row_count` | 整块全为空或最大值 ≤ 50，安全跳过 |
| `amount = 50` | `amount_min <= 50 AND 50 <= amount_max` | 50 落在 `[min, max]` 之外，绝无匹配行 |
| `status IN ('PAID', 'SHIPPED')` | `(status_min <= 'PAID' AND 'PAID' <= status_max) OR (...)` | 列表不超过 20 项时展开区间判断；均不落入则跳过 |
| `discount IS NULL` | `discount_null_count > 0` | 整块空值数为 0，绝无 NULL 行 |
| `discount IS NOT NULL` | `discount_null_count < row_count` | 整块全为 NULL，绝无非空行 |
| 无法分析的复杂 UDF（如 `my_udf(x) = 1`） | 恒为 `true` | 保守策略：宁可不剪，绝不误剪，保证 100% 正确性 |

补充几条实战中极重要的 Parquet 裁剪边界：
- **Bloom Filter 仅在写入端显式启用时生效**：`parquet.bloom_filter_on_write` 默认是 `false`，且布隆过滤器只支持 `=` 与 `IN` 等值谓词；
- **Page Index 仅处理单列谓词**：因为不同列的 Data Page 边界并不对齐，多列组合条件（如 `a + b > 10`）无法在页级直接剪枝；
- **长 `IN` 列表与截断字符串统计**：当 `IN` 列表超过 `parquet.max_in_list_size`（默认 `20`）时不会展开为统计公式；若字符串统计信息被截断或缺失，则退化为保守判定。

更惊艳的是它的求值方式：**`PruningPredicate::prune` 本身就是一次 Arrow 向量化计算！** 哪怕一个 Parquet 文件有 1000 个 Row Group，引擎把 1000 个 Row Group 的 `min`/`max` 拼成一个 1000 行的 Arrow `RecordBatch`，一次性向量化算出一个长度为 1000 的 `Vec<bool>`，**几十微秒**就能完成全部行组筛选。

同样的 `PruningPredicate` 机制还会被直接复用在第 4 级的 **Page Index 页级裁剪** 中：筛选出存活的 Data Page 后，生成精确的 `RowSelection`，底层的 `ObjectStore` 读取器会合并相邻的字节区间，向 S3 只发起命中字节范围的 HTTP Range GET 请求，连多余的网络流量都一并省掉。

> **一个重要的生产细节（第 5 级延迟物化默认关闭）**：
> 细心的读者可能注意到，第 2、3、4 级裁剪在 DataFusion 57 中都是**默认开启**的（`parquet.pruning = true`、`parquet.bloom_filter_on_read = true`、`parquet.enable_page_index = true`），但第 5 级行级过滤 **`parquet.pushdown_filters` 默认是 `false`**。原因在于：行级延迟物化可能导致过滤列被解码两次，且当过滤条件**命中率高 / 过滤性弱**（例如 80%–90% 的行都命中）时，`RowSelection` 高度碎片化，额外开销反而比直接顺序批量解码更高；只有在**命中率低 / 过滤性强（如命中率 < 10%）+ 宽表查询**时，显式开启 `parquet.pushdown_filters = true` 和 `parquet.reorder_filters = true` 才能收获显著提速。

---

## 五、实战 SQL 的优化前后全追踪

现在我们把第 01 章经过 `Analyzer` 后的电商分析逻辑计划送入 `Optimizer`，亲眼见证它如何经历三轮以内的不动点迭代彻底脱胎换骨：

```text
【优化前】臃肿逻辑树（读 80 列，先大表 Join 再过滤）：

Limit: fetch=10
  └── Sort: net_revenue DESC
        └── Projection: u.region, order_cnt, net_revenue
              └── Aggregate: groupBy=[u.region],
                    aggr=[COUNT(DISTINCT o.order_id),
                          SUM(CAST(o.amount) * (1.0 - o.discount))]
                    └── Filter: o.order_date >= '2026-01-01'
                          AND o.status = 'PAID' AND u.tier = 'VIP'
                          AND o.amount > 10 * 5
                          └── Inner Join: o.user_id = u.id
                                ├── TableScan: orders (全部 50 列)
                                └── TableScan: users  (全部 30 列)

         │
         ▼  DataFusion Optimizer (多轮不动点改写)
         │  1. SimplifyExpressions: 10 * 5 → 50
         │  2. PushDownFilter: 拆解 AND，推入 orders/users TableScan
         │     (非分区列 Parquet 返回 Inexact，保留外层 Filter 兜底!)
         │  3. SingleDistinctToGroupBy: COUNT(DISTINCT) 拆为两层聚合
         │  4. OptimizeProjections: 80 列 → 只留 8 列 (+分区列共 9 列)
         ▼

【优化后】精瘦逻辑树（只读必要列，过滤下沉，聚合可高度并行）：

Limit: fetch=10
  └── Sort: net_revenue DESC
      └── Projection: u.region, COUNT(o.order_id) AS order_cnt,
                      SUM(partial_rev) AS net_revenue
          └── Aggregate (外层): groupBy=[u.region],
                aggr=[COUNT(o.order_id), SUM(partial_rev)]
              └── Aggregate (内层): groupBy=[u.region, o.order_id]
                    aggr=[SUM(CAST(o.amount)*(1.0-o.discount))]
                  └── Inner Join: o.user_id = u.id
                      ├── Projection: [order_id,user_id,amt,disc]
                      │   └── Filter: status='PAID' AND amt>50
                      │       └── TableScan: orders (5 列)
                      │           proj=[order_id,user_id,amt,
                      │                 disc,status]
                      │           filters=[date>='2026-01-01',
                      │                    status='PAID',amt>50]
                      └── Projection: [id, region]
                          └── Filter: tier='VIP'
                              └── TableScan: users (3 列)
                                  proj=[id, region, tier]
                                  filters=[tier='VIP']
```

注意看 `orders` 与 `users` 的 `TableScan`：由于 Parquet 对非分区列（`status`、`amount`、`tier`）返回的是 **`Inexact`**（仅做块级粗筛），优化器既把它们塞进 `TableScan.filters` 用于 Row Group/Page 剪枝，又严格在扫描上方保留了精确的 `Filter` 节点；过滤完成后，紧接着的 `Projection` 立刻将 `status` 和 `tier` 裁掉，使后续 `Join` 与 `Aggregate` 仅流转最精简的 6 列宽数据！而 `order_date` 作为 Hive 分区目录列属于 `Exact` 裁剪，无需再进入文件列投影。

---

## 六、常见优化失效盲区与 SQL 编写避坑指南

优化器虽强，但并非万能。在生产中，以下四种写法最容易让百倍优化瞬间“哑火”：

1. **在普通数据列上套函数，破坏 `PruningPredicate` 统计信息剪枝**
   - 反模式：`WHERE EXTRACT(YEAR FROM created_at) = 2026` 或 `WHERE LOWER(status) = 'paid'`。
   - 后果：需要区分两种列——如果该列是 Hive 分区目录列，目录剪枝会直接对分区值求值，仍可跳过目录；但对于文件内的普通数据列，`PruningPredicate` 无法把 `EXTRACT`/`LOWER` 反向推导到 Parquet 的 `min`/`max` 上，只能保守返回 `true`，导致 Row Group 与 Page 级剪枝全部失效！
   - 正解：改写为半开区间范围查询 `WHERE created_at >= DATE '2026-01-01' AND created_at < DATE '2027-01-01'`。
2. **类型不匹配触发隐式 `Cast` 包裹列本身**
   - 如果 `user_id` 在 Parquet 里是 `Utf8View`，你却写了 `WHERE user_id = 42891`（整数），`TypeCoercion` 可能会生成 `CAST(user_id AS Int64) = 42891`，同样可能干扰部分统计信息或布隆过滤器下推。始终保证字面量类型与列类型一致。
3. **复杂多表（6 表以上）星型/雪花型 Join**
   - 虽然 DataFusion 57 已提供 `optimizer.join_reordering = true`，但在缺乏精确多列直方图的湖仓场景下，多表连接顺序仍高度依赖文件统计信息。如果某张表是无统计信息的外部数据源，务必在 SQL 中把过滤最狠的事实表与小维表合理组织，并通过 `EXPLAIN` 确认最终物理计划的 Build（构建哈希表侧）/Probe（流式扫描探测侧）方向。
4. **机器生成超巨型 SQL 的优化耗时**
   - 当 SQL 包含上千个 `CASE WHEN` 或几十层 `UNION` 时，多轮规则迭代可能消耗数百毫秒。此时可针对该会话调低 `optimizer.max_passes`（如设为 `1` 或 `2`），或通过 `EXPLAIN VERBOSE` 定位耗时最长的单条规则。

---

至此，逻辑层已经把查询树打磨到极致精瘦。但它依然只是一张“静态的逻辑蓝图”——还没决定跑在几个 CPU 核心上、数据怎么分区流转、以及如何把网络 I/O 和多核计算重叠起来。下一章 [03-physical-plan-and-vectorized-streams.md](03-physical-plan-and-vectorized-streams.md)，我们将正式踏入物理执行层，揭秘 Pull 模式异步向量化流、`ExecutionPlan` 契约以及 `EnsureRequirements` 物理优化器。
