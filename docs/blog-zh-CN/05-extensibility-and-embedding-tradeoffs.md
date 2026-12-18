# 05 极致可扩展性与嵌入权衡：如何用 TableProvider、UDF 与 ObjectStore 打造自己的数据库

前四章我们走完了 Apache DataFusion 从 SQL 解析、RBO 逻辑优化、异步向量化流到 Hash Join、分组聚合与内存溢写的全部核心链路。现在，我们切换为**系统架构师视角**，回答那个最根本的工程问题：

**如果你准备基于 DataFusion 打造自己的数据库、湖仓查询层、日志分析平台或嵌入式计算引擎，它究竟开放了哪些扩展插槽、每个插槽有哪些必须守住的契约陷阱，以及什么时候该跳出单机走向分布式？**

---

## 一、零门槛前置背景：什么是“全栈 Trait 插槽”架构？

在软件工程里，“可扩展”经常是一句空洞的宣传语。很多数据库号称支持插件，实际只允许你写一个简单的标量函数；一旦你想接入自研存储格式、把自家倒排索引接入谓词下推、或者新增一条领域专属优化规则，就只能去 Fork 几十万行内核源码，从此踏上“再也合不上上游更新”的维护噩梦。

DataFusion 从架构第一天就把 Rust 的 **Trait（接口契约）** 用到了极致，把查询引擎的每一层都做成了标准化的可替换插槽，**无需 Fork 任何一行内核代码**：

```text
  [插槽 1] 查询前端: SQL / DataFrame / Substrait / PromQL / InfluxQL
           ──► 只要翻译为 LogicalPlan，即可 100% 复用下方全部引擎
                                   │
                                   ▼
  [插槽 2] CatalogProvider / SchemaProvider（对接外部元数据目录）
  [插槽 3] AnalyzerRule / OptimizerRule / PhysicalOptimizerRule
                                   │
                                   ▼
  [插槽 4] ScalarUDFImpl / AggregateUDFImpl / WindowUDFImpl
  [插槽 5] UserDefinedLogicalNode + ExtensionPlanner + ExecutionPlan
                                   │
                                   ▼
  [插槽 6] TableProvider（列裁剪/过滤/Limit 下推）+ FileFormat
  [插槽 7] ObjectStore（S3 / GCS / 本地盘 / 装饰器缓存层）
```

> **图注（首次出现术语速览）**：`AnalyzerRule`（语义分析规则扩展接口）；`WindowUDFImpl`（用户自定义窗口函数接口，简称 UDWF）；`FileFormat`（Parquet/CSV 等底层文件格式读写抽象）。

更关键的是，DataFusion 通过 `SessionStateBuilder` 让你像组装管线一样精细配置上述所有插槽——既可以全盘使用默认组件，也可以精准替换其中某一个零件。

---

## 二、作为“数据库底座”的主流方案深度对比

当你决定不从零手写查询引擎（从零写完 SQL 解析、子查询去相关、向量化 Hash Join、外排溢写和 Parquet 页裁剪通常需要 5–10 名资深工程师投入 2–3 年），摆在面前的四条路线各有得失：

| 对比维度 | 嵌入 Apache DataFusion | 嵌入 DuckDB | 集成 Meta Velox | 基于 Spark SQL 扩展 |
| :--- | :--- | :--- | :--- | :--- |
| 接入自有存储的成本 | 极低：实现 `TableProvider` 即获完整 SQL 与下推 | 中等：通过 Table Function 或 C++ Extension | 较高：需自行拼接 SQL 前端与逻辑优化器 | 中等：DataSource V2（Spark 现代数据源 API）成熟，但受限于 JVM |
| 定制优化器与算子能力 | 极强：每层均为公开 Trait，无需 Fork 内核 | 较弱：优化器与核心算子高度封闭在 C++ 内核 | 强：专注 C++ 向量化算子与执行层 | 强（Catalyst 规则易写），但改 Tungsten 执行难 |
| 跨生态数据互通 | 原生 Arrow，零拷贝对接 Python/Parquet/Flight | 需经 Arrow C Data Interface 转换 | 需在 Velox Vector 与 Arrow 之间转换 | 跨语言/跨进程序列化开销较大 |
| 长期升级与维护成本 | 低：以标准 Cargo 依赖升级（需包薄适配层） | 中等：适合“原样嵌入”，不适合深度拆改 | 较高：C++ 依赖链与编译构建体系较重 | 中等：集群运维和 JVM 调优负担较重 |

---

## 三、四大核心扩展插槽的契约细节与实战避坑

下面我们直接拆解四个最高频使用的核心扩展接口，把每个接口的真实契约、性能分水岭和最容易踩的坑讲透。

### 插槽 1：`TableProvider` 与三态下推协商协议

`TableProvider`（定义于 `datafusion/session/src/table.rs`，并在 `datafusion/catalog/src/table.rs` 重新导出）是把任何数据源变成“一张 SQL 表”的核心入口之一（此外还支持表函数 `TableFunctionImpl`）。无论是内存数组、自研时序存储、Kafka（分布式消息流）、Elasticsearch（全文搜索引擎）还是远程 gRPC 服务，只要实现它并调用 `ctx.register_table("my_table", provider)`，就能立刻和 Parquet 表做任意 `JOIN`、`GROUP BY` 和窗口函数！

它的四个核心方法：
1. `schema(&self) -> SchemaRef`：返回表的完整 Arrow `Schema`；
2. `table_type(&self) -> TableType`：声明是基表（`Base`）、视图（`View`）还是临时表（`Temporary`）；
3. `supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>>`：与逻辑优化器 `PushDownFilter` 协商过滤条件下推；
4. `async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>>`：接收优化器下推的列裁剪索引、过滤谓词和行数上限，返回一个可并行拉取的物理执行计划。

#### 极其优雅的“三态下推协商协议”

你的自定义存储引擎未必能精确执行所有 SQL 过滤条件（比如你的时序索引只支持 `ts >= X` 和标签等值过滤，不支持 `regex_match(msg, 'err.*')`）。DataFusion 为每个过滤条件定义了三种返回值：

- **`TableProviderFilterPushDown::Exact`（精确下推）**：你的数据源向引擎立下军令状——“吐出来的每一行都 100% 满足这个条件”。逻辑优化器会**直接删掉** `TableScan` 上方的逻辑 `Filter` 节点，省掉一次重复计算。
- **`TableProviderFilterPushDown::Inexact`（粗粒度下推）**：你的数据源告诉引擎——“我可以用这个条件跳过大部分无关分片或布隆过滤器块，但吐出来的行里可能还有少量漏网之鱼”。优化器会把条件同时传给 `scan()`，并**保留上层的逻辑 `Filter`**（最终生成 `FilterExec`）做二次精确过滤。
- **`TableProviderFilterPushDown::Unsupported`（不支持，也是默认返回值）**：数据源直接忽略，全部交由上层过滤处理。

#### 实现 `TableProvider` 的三个必踩避坑点

1. **严格遵守 `projection` 的列顺序与 Schema**：`scan()` 返回的 `ExecutionPlan::schema()` 必须与 `projection` 指定的列索引及顺序完全一致，否则会触发物理规划期的 Schema 校验错误。
2. **`limit` 下推与 `Exact` 过滤的正确性契约**：当存在 `Inexact` 或 `Unsupported` 过滤条件时，逻辑 `Filter` 会留在 `TableScan` 之上，`PushDownLimit` 不会越过 `Filter` 下推 `limit`（`scan()` 收到的是 `limit = None`）。真正的契约是：**`limit` 的语义是在传入 `scan()` 的过滤条件全部生效之后的行数上限**——生产中最容易犯的静默算错 Bug，是声明了 `Exact` 却在应用过滤前就提前按 `limit` 截断，或者把只做了粗筛的条件误标成了 `Exact`！
3. **提供统计信息赋能物理优化器**：在自定义 `TableProvider` 返回的 `ExecutionPlan` 中实现 `partition_statistics()`（对应 `TableProvider::statistics()` 的表级接口）返回 `Precision::Exact` 或 `Precision::Inexact` 的行数与字节数，`JoinSelection` 才能准确识别小表走 `CollectLeft` 广播模式，而不是默认走昂贵的 `Partitioned` 重分区。

---

### 插槽 2：`ScalarUDFImpl` 与 `AggregateUDFImpl`——零特权差距的原生向量化扩展

DataFusion 有一个让其他数据库非常羡慕的架构特质：**它的全部内置函数（`datafusion/functions`）和用户自定义函数走的是完全相同的 `ScalarUDFImpl` / `AggregateUDFImpl` Trait！** 没有任何“内置函数走 C++ 特权通道、用户 UDF 性能掉十倍”的鸿沟。

#### 1. `ScalarUDFImpl` 四大关键设计点

- **`signature(&self) -> &Signature`**：声明参数类型签名和极其重要的 **`Volatility`（易变性）**：
  - `Volatility::Immutable`：纯函数（相同输入永远返回相同输出，如 `sha256`、`cos`），允许优化器做**常量折叠**和 **CSE 公共子表达式消除**；
  - `Volatility::Stable`：同一查询内不变但跨查询可变（如 `now()`），允许同查询内复用，禁止跨查询缓存；
  - `Volatility::Volatile`：每次调用结果都可能不同（如 `random()`、`uuid()`），**严禁常量折叠和 CSE 合并**！写错 `Volatility` 是自定义 UDF 最常见的隐蔽 Bug。
- **`invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue>`**：核心向量化求值入口。注意输入参数是 `ColumnarValue` 枚举，既可能是 `ColumnarValue::Array(ArrayRef)`（整列 8192 行），也可能是 `ColumnarValue::Scalar(ScalarValue)`（单值常量）。**性能优化要点**：如果某个参数是常量（如 `regex_match(log_col, '^ERR')` 中的正则模式），直接读取 `ScalarValue` 编译一次正则表达式，切忌盲目把 `Scalar` 展开成 8192 行的数组再逐行编译正则！
- **参与逻辑优化的 `simplify()` 钩子**：用户甚至可以为自己的 UDF 实现 `simplify()` 方法，把 `my_custom_func(x, 0)` 在逻辑优化阶段直接改写成 `x`，与内置函数享有完全同等的编译器级待遇。
- **适配 `Utf8View`**：记住 DataFusion 57 默认将字符串映射为 `Utf8View`，编写字符串 UDF 时应使用 `as_string_view_array` 或借助 `Coercion` 兼容 `Utf8`/`LargeUtf8`/`Utf8View`。

#### 2. `AggregateUDFImpl` 的十倍性能分水岭：`GroupsAccumulator`

编写自定义聚合函数时，接口提供两套累加机制：
- 基础版 **`Accumulator`**（`fn accumulator(...) -> Box<dyn Accumulator>`）：每个分组在堆上实例化一个独立对象。仅适合无 `GROUP BY` 的全局聚合、窗口函数，或快速原型验证。
- 向量化版 **`GroupsAccumulator`**（`fn groups_accumulator_supported(...) -> true` + `fn create_groups_accumulator(...)`）：只创建一个实例，内部用扁平 `Vec` 按连续 `group_id` 批量更新整批 8192 行。

**在百万级高基数 `GROUP BY` 场景下，实现 `GroupsAccumulator` 的性能通常比普通 `Accumulator` 快 5×–10×，内存占用低 3× 以上！** 同时，别忘了正确定义 `state_fields()`（例如自定义加权平均需要传递 `weighted_sum` 和 `weight_total` 两个中间状态列），让你的聚合函数天生支持多核两阶段 `Partial → FinalPartitioned` 并行与内存溢写。

---

### 插槽 3：`OptimizerRule`、`LogicalPlan::Extension` 与自定义 `ExecutionPlan`

如果你的产品有极其独特的领域算子——例如向量数据库的 **HNSW（分层可导航小世界图，主流向量近似近邻索引）近邻检索算子**、时序数据库的 **PromQL 区间对齐降采样算子**，或分布式引擎的 **跨节点 Arrow Flight Shuffle 算子**——DataFusion 提供了端到端贯通的扩展通路：

1. **定义逻辑节点**：实现 `UserDefinedLogicalNodeCore`，包装进 `LogicalPlan::Extension`；
2. **编写优化规则**：实现 `OptimizerRule`（通过 `SessionStateBuilder::with_optimizer_rule` 注入），利用 `TreeNode` 把特定的 `Filter + Sort + Limit` 或函数模式改写成你的自定义逻辑节点；
3. **注册物理翻译器**：实现 `ExtensionPlanner` 并通过自定义 `QueryPlanner` 包装进 `DefaultPhysicalPlanner::with_extension_planners(...)`，再经 `SessionStateBuilder::with_query_planner(...)` 注入会话，将自定义逻辑节点翻译为自定义 `ExecutionPlan`；
4. **无缝接入 `EnsureRequirements`**：只要你的自定义 `ExecutionPlan` 在 `properties()` 中诚实声明输出分区与排序属性，在 `input_distribution_requirements()` 中声明输入要求，`EnsureRequirements` 就会自动在你的算子上下游补齐最精简的 `RepartitionExec` 和 `SortExec`，宛如原生内置算子一般。

---

### 插槽 4：`ObjectStore` 与装饰器模式（零侵入加缓存）

DataFusion 与底层文件系统的交互全部经由独立的 `object_store` crate（`ObjectStore` Trait），统一屏蔽了本地磁盘（`LocalFileSystem`）、AWS S3、GCP（谷歌云）GCS、Azure Blob（微软云对象存储）和 HTTP。

这套抽象带来一个在云原生架构中极受青睐的玩法——**装饰器模式（Decorator Pattern）**：你可以在 `AmazonS3` 客户端外层包一层自定义的 `CachedObjectStore`（实现 `ObjectStore` Trait），把 Parquet Footer 元数据和热点字节范围（Byte Range）透明缓存在本地 NVMe SSD 或内存 LRU（最近最少使用淘汰缓存，Least Recently Used）中。对于 DataFusion 上层而言完全零感知，却能把 S3 重复查询延迟从 300 ms 压到 10 ms 以内！

---

## 四、五大工业界标杆案例：他们如何组合 DataFusion 乐高？

| 标杆项目 | 产品定位 | 复用了 DataFusion 哪些层？ | 核心扩展机制与架构亮点 |
| :--- | :--- | :--- | :--- |
| **Apache DataFusion Comet** | Apache Spark 原生向量化加速器 | **仅物理执行层**（跳过 SQL 前端与逻辑优化） | 将 Spark 物理计划序列化传给 Rust，实现 Spark 兼容语义的 `ScalarUDF`/`AggregateUDF` 与专用 `MemoryPool`，通过 Arrow C Data Interface 零拷贝回传 JVM |
| **Auron（原 Blaze）** | Spark / Flink（分布式流批计算引擎）原生加速引擎 | **仅物理执行层** | 将 Spark Shuffle 读写封装为自定义 `ExecutionPlan`，直接复用 DataFusion 向量化算子与外排溢写 |
| **GreptimeDB** | 云原生分布式时序与分析数据库 | 全栈（逻辑 + 优化 + 物理执行） | 把 **PromQL** 也编译成 DataFusion `LogicalPlan`；通过自定义 `TableProvider`、`OptimizerRule` 和 `ExecutionPlan` 注入分布式 Region 路由与时序区间算子 |
| **OpenObserve** | 高性能日志/指标/链路可观测平台 | 全栈 | 在 `TableProvider::scan` 中截获下推谓词，先走自研全文倒排索引过滤 Parquet 文件与行，再用 DataFusion 跑复杂聚合与排序 |
| **Apache Iceberg (`iceberg-rust`)** | 开放湖仓表格式 | 全栈 | 实现 `CatalogProvider` + `TableProvider`，利用 Iceberg Manifest（数据文件清单元数据）做 Snapshot（表历史版本快照）与分区文件级裁剪，再交给 DataFusion 并行读取 Parquet |

看懂这五个案例，就彻底领悟了 DataFusion 的模块化威力：**Comet 可以不要前端只要执行层；GreptimeDB 可以换掉前端塞进 PromQL；OpenObserve 可以把倒排索引塞进存储下推层——各取所需，互不绑架。**

---

## 五、嵌入式架构落地的三大核心权衡

### 权衡 1：何时停留在单机嵌入？何时、以及如何走向分布式？

DataFusion 内核专注单机多核，面对数据规模增长，业界演化出清晰的**三级演进阶梯**：

```text
第 1 级：纯单机多核嵌入（裁剪后单次查询扫描 ≤ 数百 GB）
  ──► 零网络 Shuffle、低延迟、运维极简，满足大多数分析场景

第 2 级：轻量 Scatter-Gather 扇出（如 OpenObserve 等日志/指标平台）
  ──► Coordinator 按时间片/分片拆分查询，经 Arrow Flight (避免编解码)
      扇出给 N 个无状态 Worker 并行做 Partial 聚合，最后汇总 Final。
      适合日志、指标等“高过滤、少大表跨分片 Join”场景。

第 3 级：完整分布式 Shuffle 执行（百节点 PB 级大表 Join / ETL）
  ──► 需跨节点哈希 Shuffle、Stage 容错重试与集群调度：
      路线 A：Apache DataFusion Ballista（原生 Rust 分布式调度器）
      路线 B：Spark + Apache DataFusion Comet（Spark 管调度容错，
             DataFusion 管单机向量化；同路线还有 Apache Gluten+Velox）
```

**分布式落地的隐藏必修课：计划序列化**。只要跨机器分发子计划，就需要把 `LogicalPlan` 或 `ExecutionPlan` 序列化过网：DataFusion 官方提供 **`datafusion-proto`**（基于 Google 开源二进制序列化格式 Protobuf，支持通过 `LogicalExtensionCodec` / `PhysicalExtensionCodec` 序列化你的自定义算子和 UDF）以及跨引擎开放标准 **Substrait**。另外，若评估 Ballista，务必提前调研其社区活跃度与容错成熟度，结合团队运维能力做取舍。

### 权衡 2：应对高频版本演进——务必包一层薄适配层（Adapter）

Apache DataFusion 社区极其活跃，几乎每个月都有大版本发布（持续演进 `ExecutionPlan`、`ScalarUDFImpl` 或物理优化器签名）。工程实践上，**千万不要把 DataFusion 的内部 Trait 散落渗透到你业务代码的几百个文件里**：
- 在你的项目中设立一个独立的 `query-engine-adapter` crate，集中封装 `SessionContext` 初始化、`SessionConfig`、`TableProvider` 桥接和 UDF 注册；
- 这样既能持续白嫖社区每个月带来的性能提升（如 `Utf8View`、Dynamic Filter、Perfect Hash Join），又能把升级大版本的改动范围牢牢锁死在单一模块内。

### 权衡 3：多租户安全与资源隔离铁律

把 DataFusion 嵌进线上多租户服务进程时，必须从第一天就定好四条红线：
1. **全局有界 `FairSpillPool` + 租户/查询级隔离**：切勿使用默认的 `UnboundedMemoryPool`；注意 `FairSpillPool` 是按单个算子消费者公平、而非按查询/租户公平——如需限制单条查询或单个租户的内存上限，可为每条查询构造独立的 `RuntimeEnv` 或封装嵌套内存池，并配合 `TrackConsumersPool` 记录大内存消费者用于告警；
2. **计算与控制面双 Tokio Runtime 物理隔离**（第 03 章详解），同时结合准入控制（并发查询数上限）和流 Drop 超时取消；
3. **不可信 SQL 安全拦截**：对外部用户输入的 SQL，务必通过 `ctx.sql_with_options(sql, SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false))` 禁用 DDL、DML 和 `SET` 配置修改；
4. **进程内 UDF 信任边界**：Rust 自定义 UDF 直接运行在查询引擎进程内，没有沙箱隔离，严禁加载不受信任的第三方动态代码。

---

## 六、实战蓝图：把一个自定义时序/日志存储接入 DataFusion 的完整设计清单

为了把上面的 Trait 插槽落到实处，假设你正在为自家服务构建一个“按时间分片 + 倒排索引”的日志存储引擎，准备在两周内通过嵌入 DataFusion 获得完整 SQL 能力。一条最小可行且生产就绪的接入清单如下：

1. **目录与元数据接入（`CatalogProvider` + `SchemaProvider`）**：
   - 将你的租户（Tenant）映射为 `Catalog`，业务数据集映射为 `Schema`，每张日志表映射为一个实现了 `TableProvider` 的结构体；
   - 在 `SchemaProvider::table(name)` 中接入带 TTL（例如 30 秒）的本地 `moka`（Rust 高并发内存缓存库）/ LRU 元数据缓存，防止高并发查询反复请求远程元数据中心。
2. **`TableProvider::supports_filters_pushdown` 精准分级**：
   - 时间范围条件（如 `ts >= T1 AND ts < T2`）：返回 `Inexact`（用于按分片目录裁剪）或 `Exact`（如果底层分片内严格按时间过滤）；
   - 倒排索引命中条件（如 `service = 'payment'` 或全文词项检索）：返回 `Inexact`，在扫描阶段先通过倒排位图跳过 98% 无关文件与行块，再交由上层 `FilterExec` 做 100% 精确核验；
   - 复杂表达式（如 `json_extract(body, '$.code') = 500`）：返回 `Unsupported`，交由 DataFusion 向量化引擎处理。
3. **自定义 `ExecutionPlan` 声明真实物理属性**：
   - 在 `properties()` 中准确声明 `Partitioning::UnknownPartitioning(num_shards)`，使下游 `FilterExec`、`ProjectionExec` 和 `AggregateExec(Partial)` 自动按分片数并行拉取；
   - 如果每个时间分片内部天然按 `ts ASC` 排好序，务必在 `EquivalenceProperties` 中声明该排序属性——这样当用户查 `ORDER BY ts ASC LIMIT 100` 时，`EnsureRequirements` 会直接消除昂贵的全量 `SortExec`，仅剩极轻量的 `SortPreservingMergeExec(fetch=100)`！（若需 `ORDER BY ts DESC LIMIT 100`，则要求数据源支持逆序扫描或声明降序属性，否则仍会走 TopK 堆。）
   - 实现 `partition_statistics()` 返回分片估算行数与字节数，让 `JoinSelection` 正确识别小维表走 `CollectLeft`。
4. **领域 UDF 与 `ObjectStore` 加速**：
   - 用 `ScalarUDFImpl` 封装高频日志解析函数（正确标记 `Volatility::Immutable`、优先适配 `Utf8View`、对常量模式做一次编译复用）；
   - 在 `AmazonS3` 外层包裹 `CachedObjectStore`，把高频访问的 Parquet Footer 与倒排索引头部缓存到本地 NVMe SSD。

走完这四步，经验量级上往往只需要千行左右的干净 Rust 胶水代码，你的自研存储就能立刻拥有工业级 ANSI SQL（国际通用标准 SQL 规范）、窗口函数、CTE、多核并行与防 OOM 外部溢写能力（注：若自定义 `ExecutionPlan` 还希望接入动态过滤下推，需进一步实现相应的物理过滤下推接收接口）。

---

至此，我们已经完整覆盖了 Apache DataFusion 的原理、内核数据结构与扩展架构。最后一章 [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) 将完全聚焦**真实生产落地**：给出精确的容量与并行度算账公式、经过源码核验的核心参数调优矩阵、`EXPLAIN ANALYZE` 排障实战指南，以及 10 道面试与架构评审级深度 FAQ。
