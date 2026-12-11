# 02 查询优化器的魔法：谓词下推、列裁剪、常量折叠与分区剪枝如何让查询快百倍

SQL 是一种声明式语言——用户只说自己要什么结果，却很少关心怎么查才最快。如果引擎老老实实照着 SQL 字面顺序去执行，一条查询扫上百 GB 数据、跑上十分钟是常事；但经过**查询优化器**的一通“等价变换”，同一条 SQL 往往只需读几 MB 数据、几十毫秒就能出结果。

这一章，我们揭开 DataFusion 逻辑优化器与数据裁剪层的底层魔法。

---

## 一、前置背景知识（零门槛）

现代查询优化器里，最常用、收益最大的一类叫做 **基于规则的优化器**（RBO，Rule-Based Optimizer）。它像一位经验老道的大厨，手握几十条“永远成立的数学等价规则”，反复打磨你的逻辑计划树，直到计划不再变瘦为止。

四大最立竿见影的“瘦身魔法”是：

1. **谓词下推**（Predicate Pushdown）
   所谓“谓词”，就是 `WHERE` 里的过滤条件。如果你要先 `JOIN` 两张千万行的大表，再过滤出 `country = 'US'` 的数据，代价极高。谓词下推会把过滤条件一路往下推，推到 `JOIN` 之前，甚至直接推到读取文件的那一刻，把无关数据扼杀在摇篮里。
2. **列裁剪**（Projection Pushdown）
   假设一张宽表有 200 个字段，但你的 SQL 只查了 `SELECT user_id, amount`。列裁剪会从顶层往下追踪真正用到的列，告诉底层文件扫描器：“剩下 198 列别从磁盘读，也别解压！”对于 Parquet 这种列式文件，这一招直接省掉 99% 的磁盘 I/O 和反序列化开销。
3. **常量折叠（Constant Folding）与表达式化简**
   如果 SQL 里写了 `WHERE created_at > NOW() - INTERVAL '7 days'` 或者 `WHERE price > 10 * 2 + 5`，与其对一亿行数据重复算一亿次 `10 * 2 + 5`，优化器在真正读数据前就提前算好 `25`，甚至把 `x = 1 AND false` 直接化简成空结果，连表都不用扫。
4. **分区与统计信息剪枝**（Partition & Statistics Pruning）
   Parquet 文件内部把数据切成一个个 Row Group（行组）和 Page（数据页），每个块头部都记录着每一列的**最小值**（Min）和**最大值**（Max）。如果你的条件是 `amount > 10000`，而某个行组的 `Max(amount) = 500`，引擎看一眼元数据就能确定整个块里绝对没有命中行，直接整块跳过！

---

## 二、现有方案的痛点与竞品对比

很多开发者在刚接触优化器时，会听说另一类高大上的优化器：**基于代价的优化器**（CBO，Cost-Based Optimizer），它会根据数据直方图和代价模型枚举成百上千种执行方案（尤其是多表 Join 顺序），挑出理论成本最低的一个。

但现实工程中，纯 CBO 往往面临一个尴尬的痛点：**维护精准的统计信息非常昂贵且极易过期**。在数据湖场景下，文件随时在 S3 上增删，根本没有传统数据库那种集中管理的精确直方图。如果代价估算偏差了一个数量级，CBO 反而会选出灾难性的执行计划。

对比四大引擎的优化器路线：

| 引擎 | 优化器核心架构 | 多表 Join 重排与代价模型 | 扩展自定义优化规则的难度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | RBO 规则迭代引擎 + 轻量统计信息 + 物理优化 | 核心侧重精准 RBO 与基于统计信息的物理选择（如小表广播），保持架构克制 | 极易：实现 `OptimizerRule` 接口插入流水线即可 |
| Apache Spark SQL | Catalyst（RBO）+ 可选 CBO（需手动 `ANALYZE TABLE`） | 具备较成熟的 RBO，CBO 依赖 Hive/Metastore 维护统计信息 | 较易：支持注入自定义 Catalyst Rule |
| DuckDB | 自研现代 Cascades/动态规划风格混合优化器 | 单机多表 Join 重排能力极强，针对内存与本地列存深度调优 | 较难：优化器深度内嵌于 C++ 内核 |
| ClickHouse | 早期极简，近年引入新版 Analyzer 与 RBO 优化 | 偏重单大宽表扫描与 MergeTree 主键索引裁剪，多表 Join 并非传统强项 | 较难：偏向完整数据库产品 |

DataFusion 的策略非常务实：因为它是给各类存储引擎做底座的，下游数据源五花八门（有的有统计信息，有的只是实时内存流或外部 API）。因此它选择把 **RBO 做到极致扎实、高度模块化**，同时允许各个数据库厂商（如 InfluxDB、GreptimeDB）往优化流水线里插拔自己的领域专属规则（例如针对时间序列分区键的特殊下推规则）。

---

## 三、核心设计原理与架构权衡

让我们看一个具体例子，直观感受优化器是如何把一棵“臃肿的树”改写成“精瘦的树”的：

```sql
SELECT u.name, o.amount
FROM orders o
JOIN users u ON o.user_id = u.id
WHERE o.amount > 100 + 50 AND u.region = 'APAC'
```

优化前（照字面翻译的朴素逻辑计划）与优化后的对比如下：

```text
【优化前】先全量扫表并做大表 Join，最后才过滤和选列：

  Projection: u.name, o.amount
    └── Filter: o.amount > (100 + 50) AND u.region = 'APAC'
          └── Join: o.user_id = u.id
                ├── TableScan: orders (读取全部 50 列，1000 万行)
                └── TableScan: users  (读取全部 30 列，100 万行)

           │
           ▼  DataFusion Optimizer（多轮规则迭代）
           │  1. SimplifyExpressions: 100 + 50 -> 150
           │  2. PushDownFilter: 拆分 AND，分别推给 orders 和 users
           │  3. PushDownProjection: 只留连接键和输出列
           │  4. PruningPredicate: 把过滤条件转为 Parquet Min/Max 裁剪公式
           ▼

【优化后】只读 2~3 列，且在读文件阶段直接过滤掉 95% 数据：

  Projection: u.name, o.amount
    └── Join: o.user_id = u.id
          ├── TableScan: orders [projection=(user_id, amount), filter=(amount > 150)]
          └── TableScan: users  [projection=(id, name), filter=(region = 'APAC')]
```

在这套设计背后，有三个核心架构权衡：

### 权衡 1：多轮不动点迭代（Fixed-Point Iteration）

优化规则之间存在微妙的联动效应。比如“常量折叠”把一个复杂条件算成常量后，可能触发“消除死分支”；而“子查询改写为 Join”之后，又会暴露出新的“谓词下推”机会。

DataFusion 的优化器按预设顺序依次跑过近 30 条规则，并且会循环执行多轮，直到**整棵树不再发生任何变化**（达到不动点）或达到最大轮次上限。这种设计让每条规则只需专注做好自己的一件小事，不用彼此耦合。

### 权衡 2：逻辑优化 vs 物理优化的分工

DataFusion 刻意没有把所有优化塞进逻辑层，而是分成两段：

- **逻辑优化器**（Logical Optimizer）：只做“永远正确、与具体硬件无关”的数学变换（下推过滤、裁剪列、化简表达式、公共子表达式消除、消除多余 Limit/Sort）。
- **物理优化器**（Physical Optimizer）：结合数据分区、排序属性和文件统计信息，决定“怎么把小表放进 Hash Join 的构建端”、“是否需要插入重分区算子”、“是否能直接利用 Parquet 文件已有排序省掉一次全局排序”。

### 权衡 3：把复杂表达式翻译成 `PruningPredicate`（数据裁剪谓词）

面对 `WHERE a > 100 AND (b = 'X' OR c < 5)` 这种任意组合的过滤条件，怎么自动用来判断 Parquet 的 Min/Max 元数据？DataFusion 引入了独立的**裁剪谓词重写器**，自动把任意布尔表达式改写成针对 `[col_min, col_max]` 的区间判断公式（例如把 `a > 100` 改写为 `a_max > 100`）。只要区间判断返回 `false`，就能 100% 保证整块数据里绝无匹配行，安全跳过。

---

## 四、性能收益与适用边界

### 性能收益

在真实分析型负载中，优化器带来的收益往往远超“换更快的编程语言”：

- **I/O 缩减 10x–100x**：列裁剪加上 Parquet Row Group / Page 级剪枝，经常能把 100 GB 的逻辑扫描量压缩到不到 1 GB 的物理读取。
- **内存与 CPU 缩减一个数量级**：谓词下推让数据在进入昂贵的 Join 和 Aggregation 之前就被砍掉大半，大幅降低内存峰值。

### 适用边界与常见盲区

- **复杂多表星型/雪花型 Join**（例如 6 表以上 Join）：由于 DataFusion 尚未内置传统商业数据库那样完备的全局动态规划 CBO，对于极复杂的多表 Join 顺序选择，有时仍需要依赖表统计信息或合理编写 SQL 顺序。
- **对列做函数计算会破坏下推与剪枝**：如果你写 `WHERE YEAR(created_at) = 2025`，优化器很难直接把函数套在 Parquet 的 `Min/Max` 上做剪枝；改写成范围查询 `WHERE created_at >= '2025-01-01' AND created_at < '2026-01-01'`，性能往往瞬间飙升几十倍。
- **优化耗时与规则轮次权衡**：对于包含成百上千个 `UNION` 或超深嵌套表达式的机器生成 SQL，多轮遍历改写本身可能耗时变长，此时需要按需调优优化器轮次配置。

---

## 五、下一步看源码

如果你好奇 DataFusion 的近 30 条优化规则如何排兵布阵，以及 Parquet 的 Min/Max 和布隆过滤器裁剪是如何落地的，请继续阅读对应源码导读：

- 逻辑优化器与 `TreeNode` 重写机制：[../study-guide/02-logical-plan-expr-and-optimizer-rules.md](../study-guide/02-logical-plan-expr-and-optimizer-rules.md)
- `PruningPredicate` 与 Parquet 多级裁剪：[../study-guide/05-memory-pool-spilling-and-parquet-scan.md](../study-guide/05-memory-pool-spilling-and-parquet-scan.md)
