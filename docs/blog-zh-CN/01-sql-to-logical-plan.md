# 01 从 SQL 到逻辑计划：词法语法解析、类型绑定与抽象表达式树

当你把一条 SQL 字符串丢给数据库时，计算机眼里它只是一串毫无意义的字符。查询引擎的第一件大事，就是把这串“人类自然语言风格的声明”，翻译成机器能够精确推理、校验和改写的**结构化蓝图**。

这一章，我们拆解 DataFusion 前端最关键的两步：从 SQL 到 AST，再从 AST 到 LogicalPlan。

---

## 一、前置背景知识（零门槛）

如果你没学过编译原理，也没关系。我们用“点菜与厨房派单”来理解这三个核心术语：

### 1. AST（抽象语法树，Abstract Syntax Tree）

假设你在餐厅写了一张纸条：“要一份微辣的宫保鸡丁，不要花生，再来两碗米饭。”
服务员先把你的句子拆成一个个词（**词法分析**），再按照语法规则理清主谓宾关系（**语法分析**），得到一棵结构化的树——这就是 **AST**。

对 SQL 来说，AST 只关心“句子写得合不合法”，完全不管“菜谱上有没有这道菜”。比如你写 `SELECT age + 'abc' FROM ghost_table`，只要语法没错，AST 照样能顺利生成，因为它压根不知道 `ghost_table` 存不存在，也不知道 `age` 是不是数字。

### 2. LogicalPlan（逻辑计划）与 PhysicalPlan（物理计划）

拿到点菜单后，系统需要区分两件事：

- **LogicalPlan**（逻辑计划）：表达“**要算什么**”（What）。它基于关系代数，由 `Scan`（扫表）、`Filter`（过滤）、`Projection`（选列）、`Aggregate`（聚合）、`Join`（连接）等抽象节点拼成一棵树。它不关心数据在内存还是磁盘，也不关心 Join 到底用 Hash 还是排序。
- **PhysicalPlan**（物理计划）：表达“**具体怎么算**”（How）。同一个逻辑上的 `Join`，在物理层面可以是 `HashJoin`，也可以是 `SortMergeJoin`，甚至可以决定跑在几个 CPU 线程上。

### 3. Expr（表达式树）

在 `Filter` 或 `Projection` 节点内部，往往藏着计算公式，比如 `price * quantity > 100 AND status = 'PAID'`。这些公式本身也是一棵树，叫做**表达式树**（Expr）。叶子节点是列名或常量，中间节点是运算符或函数调用。

---

## 二、现有方案的痛点与竞品对比

很多业务团队在尝试自研简易查询引擎时，经常会踩两个坑：

1. **把语法解析和执行逻辑揉在一起**：拿到 AST 后直接一边遍历一边查数据。结果一旦想支持子查询、CTE（`WITH` 语句）、别名作用域或者想加个“谓词下推”优化，代码瞬间变成难以维护的意大利面条。
2. **只支持 SQL，不支持编程式 API**：现代数据工程师有时写 SQL，有时喜欢在代码里用链式调用写 DataFrame（类似 Spark 或 Polars）。如果前端和逻辑层没有彻底解耦，两套入口就得维护两套完全不同的逻辑。

对比一下主流引擎在“前端到逻辑层”的设计差异：

| 引擎 | SQL 解析方案 | 逻辑计划层设计 | 扩展前端的难易度 |
| :--- | :--- | :--- | :--- |
| Apache DataFusion | 复用独立的 `sqlparser-rs`，通过 `SqlToRel` 翻译 | 独立的 `LogicalPlan` + `Expr` 模块，SQL 与 DataFrame 共享同一套逻辑树 | 极高：可跳过 SQL 直接构造 `LogicalPlan`，也可自定义 SQL 方言 |
| Apache Spark SQL | ANTLR4 生成解析器 | Catalyst `LogicalPlan`，支持 SQL 与 DataFrame 统一入口 | 较高：Catalyst 成熟，但强绑定 JVM 与 Scala 类型系统 |
| DuckDB | 改造自 PostgreSQL 的 C++ Parser（libpg_query 演进） | 内部 Bound Logical Plan，高度集成在引擎内部 | 中等：SQL 兼容性极佳，但逻辑树不作为独立库对外暴露 |
| Velox | 无内置 SQL 解析器 | 无独立逻辑计划层，直接接收外部引擎（如 Presto）生成的执行计划 | 需自行搭配前端（例如 Substrait 或外部优化器） |

DataFusion 的高明之处在于：**它把 `LogicalPlan` 做成了系统的通用普通话**。无论上游是 SQL 文本、Rust DataFrame API、Python 接口，还是跨引擎协议 Substrait，最终都会汇聚成同一棵 `LogicalPlan` 树。这也是为什么 InfluxDB 3 可以同时支持 SQL 和自己的 InfluxQL——只需要给 InfluxQL 写一个翻译器，吐出 DataFusion 的 `LogicalPlan`，后面的优化器和执行器就能 100% 复用！

---

## 三、核心设计原理与架构权衡

让我们跟踪一条真实的查询，看看它在前端是如何一步步“脱水变身”的：

```sql
SELECT user_id, SUM(amount) AS total
FROM orders
WHERE status = 'PAID' AND amount > 100
GROUP BY user_id
```

它在 DataFusion 前端经历的流水线如下：

```text
  SQL 文本
     │
     ▼  [1] sqlparser-rs（纯语法层，无业务语义）
  SQL AST（Statement::Query）
     │
     ▼  [2] SqlToRel（查 Catalog 目录，把表名绑定为 Schema）
  未校验的 LogicalPlan
     │
     │   Projection: user_id, SUM(amount) AS total
     │     └── Aggregate: groupBy=[user_id], aggr=[SUM(amount)]
     │           └── Filter: status = 'PAID' AND amount > 100
     │                 └── TableScan: orders
     ▼  [3] Analyzer（语义校验 + 隐式类型转换 + 通配符展开）
  合法且类型完备的 LogicalPlan（每个节点都附带精确的 DFSchema）
```

这里面有三个非常值得品味的架构权衡：

### 权衡 1：为什么把“语法解析”完全外包给独立的 `sqlparser-rs`？

写一个支持 ANSI SQL、PostgreSQL、MySQL、Snowflake 等多种方言的解析器是个巨大的无底洞。DataFusion 社区没有把解析器写死在内部，而是共同维护了一个独立的开源库 `sqlparser-rs`。这样一来，DataFusion 专注于关系代数和执行，而 `sqlparser-rs` 收获了整个 Rust 生态的共同打磨。

### 权衡 2：为什么把“翻译（SqlToRel）”和“类型分析（Analyzer）”拆成两阶段？

很多初学者会问：为什么不在翻译 AST 的时候顺手就把 `amount > '100'` 的类型转换也做了？

原因在于**多入口统一**。前面提到，用户不仅可以通过 SQL 构造计划，还可以通过 DataFrame API 直接拼出 `LogicalPlan`。如果把类型推导、隐式类型转换（Type Coercion，比如把 `Int32` 和 `Int64` 相加自动提升为 `Int64`）、函数签名校验全都放到独立的 **Analyzer** 阶段，那么无论计划是从 SQL 来的、从 DataFrame 来的，还是从外部反序列化进来的，都能享受到完全一致的安全检查，绝不会出现“SQL 能跑但 DataFrame 报错”的割裂。

### 权衡 3：用不可变的树结构（`LogicalPlan` + `Expr`）配合统一的 `TreeNode` 模式

在 DataFusion 里，逻辑计划和表达式树都被设计成**值语义的树形枚举**，并且提供了一套通用的自顶向下/自底向上遍历改写接口（`TreeNode`）。虽然每次改写树都会产生新节点（带来极小的内存分配开销），但它换来了极高的正确性：任何优化规则都不必担心“改坏了别人的共享引用”，代码写起来像函数式编程一样干净、可预测。

---

## 四、性能收益与适用边界

### 设计带来的核心收益

- **编译期极低开销**：相比 JVM 系引擎需要预热，Rust 编写的解析与逻辑规划通常在**亚毫秒到几毫秒**内完成，非常适合高并发短查询场景（如监控面板刷新）。
- **天然支持多查询语言**：因为 `LogicalPlan` 与 SQL 彻底解耦，团队可以轻松在 DataFusion 上嫁接 PromQL、InfluxQL、GraphQL 或自研 DSL，白嫖整套后端优化和向量化引擎。

### 需要注意的边界

- **SQL 方言兼容性并非 100% 覆盖**：虽然覆盖了绝大部分标准分析型 SQL（包括窗口函数、CTE、相关子查询等），但面对某些老旧商业数据库（如 Oracle、SQL Server）极其冷门的专有语法时，仍可能需要扩展方言或改写 SQL。
- **元数据查找依赖外部 Catalog**：DataFusion 默认只带轻量级内存目录（Catalog），如果你有成千上万张表躺在 Hive Metastore、AWS Glue 或 Iceberg Catalog 里，需要自行实现目录对接并做好元数据缓存，否则解析阶段的网络延迟会成为瓶颈。

---

## 五、下一步看源码

建立好“AST → SqlToRel → Analyzer → LogicalPlan”的心智模型后，你可以直接去源码导读里查看具体的数据结构定义与调用入口：

- SQL 解析与规划主链路：[../study-guide/01-query-lifecycle-sql-to-recordbatch.md](../study-guide/01-query-lifecycle-sql-to-recordbatch.md)
- `LogicalPlan`、`Expr` 与 `TreeNode` 遍历框架：[../study-guide/02-logical-plan-expr-and-optimizer-rules.md](../study-guide/02-logical-plan-expr-and-optimizer-rules.md)
