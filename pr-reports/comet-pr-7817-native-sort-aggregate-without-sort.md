# Apache DataFusion Comet PR #7817: Run Native Sort Aggregates Without the Sort on Their Grouping Keys

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **PR URL** | https://github.com/apache/datafusion-comet/pull/7817 |
| **Branch** | `sort-aggregate-without-sort` → `main` |
| **Status** | OPEN (Review comments from `@comphead` addressed; CI fork checks completed) |
| **Author** | Warren Zhu (`warrenzhu25`) |
| **Created / Updated** | 2026-12-01 / 2026-12-02 |
| **Linked Issues** | Closes #7146; Related: #6936, #7249 (DataFusion 56 upgrade), #7664 (Arrow Java 20), upstream `apache/datafusion#27914` & `apache/datafusion#27920` |
| **Changed Files & Diff Stats** | 5 files changed, +431 additions / -3 deletions (pure Scala / Spark planner change; zero native Rust changes) |
| **Commits (3)** | 1. `ff176c8f` — `feat: run native sort aggregates without the sort on their grouping keys`<br>2. `0e5de7f4` — `address review: drop only partial sort, override sparkFallback, include droppedInputSort in equals`<br>3. `1009c6d3` — `fix: remove unused Complete import in CometExecRule` |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

本 PR 用于解决 **#7146**（`Run SortAggregateExec as a native hash aggregate without its input sort`）。

### 1.1 问题根因

在 Spark 中，当聚合缓冲区无法在定长/可变的 `UnsafeRow` 中就地存储状态（最典型的是字符串/二进制 `min`/`max`）时，Spark 无法规划 `HashAggregateExec`，只能规划 **`SortAggregateExec`**，并由 `EnsureRequirements` 在其下方插入一个按分组键排序的 **`SortExec`**。

当 Comet 将该物理计划转换为原生算子时，虽然底层 DataFusion 聚合算子本身就能按哈希表完成分组聚合，但 Comet 此前**原样保留了底部的 `CometSortExec`**。这导致两个严重问题：
1. **极高的排序开销**：对整个输入数据先进行全量外部排序，尤其在字符串键或多列分组键上代价高昂；
2. **内存压力下的严重可靠性缺陷（#7146 生产事故）**：
   - `ExternalSorter` 为每个缓冲批次预留约 2 倍内存，且在 DataFusion 55 中 spill 释放内存后必须重新竞争配额（`apache/datafusion#24739`，DataFusion 56 修复）；
   - 更致命的是，当输入按全部自分组键排序时，DataFusion 运行 `OrderedPartialAggregateStream`，该流式聚合**无法 spill**，一旦内存预留被拒便直接任务失败；而哈希模式的 Partial 聚合则可以提前 emit 并 spill。
   - 在 #7146 报告的真实作业中（87 列 `GROUP BY` + 字符串 `min`/`max`），**40 个 Map Task 中有 39 个因 `Additional allocation failed for OrderedPartialAggregateStream[0]` 失败**，重试又在 `ExternalSorterMerge[0]` 中失败。

### 1.2 为什么默认关闭（以及与上下游 Issue/PR 的关联）

本 PR 新增开关 `spark.comet.exec.sortAggregate.dropInputSort.enabled`（**默认 `false`**），原因有二：
1. **DataFusion 55 哈希聚合内存低报问题（#6936）**：在 DataFusion 55.2 中，分组字符串 `min`/`max` 的 `MinMaxBytesAccumulator` 保留历史最大 `Vec<u8>` 容量却只按当前值长度上报 `size()`（4 组 64 个分组实测占用 16.78 MB 仅上报 6.4 KB）。上游修复 `apache/datafusion#26154` 合入 DataFusion 56.0.0，将在 Comet 的 **#7249**（`deps: upgrade to DataFusion 56.0.0`）升级后引入。在此之前默认启用存在原生内存超出预留的风险。
2. **高基数（低聚合率）场景存在性能权衡**：在每组仅几行、总计百万分组的场景下，哈希聚合随机更新分组的缓存未命中及 DataFusion 分组字符串 `min`/`max` 累加器开销可能慢于先排序再流式聚合（慢约 15%–20%）。作者同步在 DataFusion 上游发起了 **`apache/datafusion#27914`** 与优化 PR **`apache/datafusion#27920`**（使分组字符串 `min`/`max` 累加器在微基准测试中提速 8%–27%）。未来默认开启需要同时具备 DataFusion 56 以及上述上游优化或运行期自适应选择。

---

## 2. 核心改动总览

共修改 **5 个 Scala 文件**（+431 / -3），**无需任何 Rust 侧改动**：

| 文件路径 | 改动行数 | 核心职责 |
| :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +13 / -0 | 新增布尔配置 `COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED`（`spark.comet.exec.sortAggregate.dropInputSort.enabled`，默认 `false`），遵循文档规范 Rule T3 |
| `spark/src/main/scala/org/apache/comet/rules/CometExecRule.scala` | +91 / -2 | 新增 `ORDER_SENSITIVE_AGGREGATES`、`withoutAggregateInputSort`（Protobuf 计划改写）、`dropSortAggregateInputSorts` 与 `withoutInputSort`；在转换阶段之后调用该 Pass；将 3 处聚合回退点统一改为调用 `agg.sparkFallback(...)` |
| `spark/src/main/scala/org/apache/spark/sql/comet/operators.scala` | +24 / -1 | 在 `CometBaseAggregateExec` 中新增 `droppedInputSort` 及其 `equals`/`hashCode` 参与；在 `CometSortAggregateExec` 中重写 `outputOrdering`（丢弃排序时返回 `Nil`）与 `sparkFallback`（回退 Spark 时重新套回 `SortExec`） |
| `spark/src/test/scala/org/apache/comet/exec/CometAggregateSuite.scala` | +198 / -0 | 新增 9 个端到端/计划测试（覆盖 AQE 开/关、投影重排、`nativeOp` Protobuf 校验、顺序敏感聚合、Sort-Merge Join、无 Shuffle 直连、多列/Null/NaN/±0.0、Distinct 多阶段、Transition Revert、Spark Final 混合） |
| `spark/src/test/scala/org/apache/spark/sql/benchmark/CometSortAggregateBenchmark.scala` | +105 / -0 | 新增专用基准测试类，覆盖 800 万行下 1K/10K/100K/1M 整型键、10K 字符串键及三列复合键的 Spark vs Comet（带排序 / 去排序）对比 |

---

## 3. 解决方案与实现细节

### 3.1 `CometExecRule` 中的后置改写 Pass（`dropSortAggregateInputSorts`）

在 `CometExecRule` 完成算子转换（以及 `revertRedundantColumnarShuffle`）之后、设置 logical links 之前执行：

```scala
if (CometConf.COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED.get(conf)) {
  newPlan = dropSortAggregateInputSorts(newPlan)
}
```

运行在转换 Pass 之后的优势在于：**只触碰与自身聚合算子一起成功转为原生执行的 `CometSortExec`**，绝不触碰留在 Spark 执行的 `SortAggregateExec` 下方的排序。

改写规则 `dropSortAggregateInputSorts` 使用 `plan.transformUp` 精确匹配**紧邻 Shuffle 下方的 Partial / PartialMerge `CometSortAggregateExec`**：

```scala
def isPartial(agg: CometSortAggregateExec): Boolean =
  agg.modes.nonEmpty && agg.modes.forall(m => m == Partial || m == PartialMerge)

plan.transformUp { case exchange: ShuffleExchangeLike =>
  exchange.child match {
    case agg: CometSortAggregateExec if isPartial(agg) =>
      withoutInputSort(agg)
        .map(newAgg => exchange.withNewChildren(Seq(newAgg)))
        .getOrElse(exchange)
    case _ => exchange
  }
}
```

- **为何只处理直接位于 `ShuffleExchangeLike` 下方的 Partial**：
  1. Shuffle 本身就会打乱顺序，且 Spark 会在 Shuffle 之后的 Final 聚合下方重新插入排序；
  2. 更关键的是，Shuffle 标志着一个 Comet 原生执行块的结束，因此该 Partial **绝不可能有上层原生祖先算子将其旧 `nativeOp` 嵌入内部**，彻底规避了 `nativeOp` 过期问题；
  3. 性能基准表明全部收益（与高基数回退）几乎都来自 Partial 阶段。

### 3.2 安全校验与 Protobuf 计划拼接（`withoutInputSort` / `withoutAggregateInputSort`）

`withoutInputSort(agg: CometSortAggregateExec)` 执行严格的四重安全检查，任一不满足即返回 `None` 保持原计划不变：
1. **子节点必须是 `CometSortExec`**；
2. **确认该排序正是聚合所需的分组键排序**：
   ```scala
   val required = agg.originalPlan.requiredChildOrdering.headOption.getOrElse(Nil)
   val isGroupingSort = required.nonEmpty && sort.sortOrder.length == required.length &&
     SortOrder.orderingSatisfies(sort.sortOrder, required)
   ```
3. **排除输入顺序敏感的聚合函数**：检查 `agg.aggregateExpressions` 中是否包含 `ORDER_SENSITIVE_AGGREGATES = Set("First", "Last", "CollectList", "ListAgg")`（按类名匹配）；
4. **原生计划尚未序列化**：`agg.serializedPlanOpt.isEmpty`。

校验通过后，调用 `CometExecRule.withoutAggregateInputSort(agg.nativeOp)` 直接改写 Protobuf `Operator` 树：
- 处理聚合顶层可能存在的输出重排 `Projection` 节点（`if (op.hasProjection && op.getChildrenCount == 1)`）；
- 定位内部的 `HashAgg` 节点及其唯一子节点 `Sort`；
- 将 `HashAgg` 的子节点直接替换为 `sort.getChildren(0)`（跳过 `Sort`），并将 `HashAgg.ordered_by_grouping_keys` 设为 `false`；
- 返回 `agg.copy(nativeOp = nativeOp, child = sort.child, droppedInputSort = Some(sort.sortOrder))`。

### 3.3 `CometSortAggregateExec` 的输出顺序与 Spark 回退修复

在 `spark/src/main/scala/org/apache/spark/sql/comet/operators.scala` 中：
1. **记录已移除排序**：在 `CometBaseAggregateExec` 定义 `def droppedInputSort: Option[Seq[SortOrder]] = None`，并在 `CometSortAggregateExec` 中作为构造参数 `override val droppedInputSort: Option[Seq[SortOrder]] = None`。
2. **计划等价性（`equals` / `hashCode`）**：将 `droppedInputSort` 加入 `CometBaseAggregateExec.equals` 与 `hashCode`，确保带有与不带 `droppedInputSort` 的两个计划节点不会被 Spark/Comet 误判为相同计划（修复了 CI 中 `CometPlanEqualitySuite` 报错）。
3. **声明输出顺序**：
   ```scala
   override def outputOrdering: Seq[SortOrder] =
     if (droppedInputSort.isDefined) Nil else super.outputOrdering
   ```
4. **通过 `sparkFallback` 恢复 Spark 排序**：
   ```scala
   override def sparkFallback(newChildren: Seq[SparkPlan]): SparkPlan =
     droppedInputSort match {
       case Some(order) =>
         super.sparkFallback(newChildren.map(SortExec(order, global = false, _)))
       case None => super.sparkFallback(newChildren)
     }
   ```
   同时将 `CometExecRule` 中 3 处回退聚合算子的代码（`restoreSparkPartial`、上层回退传播以及 `revertChain`）统一改为调用 `agg.sparkFallback(...)`。如此一来，不仅是 `CometExecRule` 内部回退，连 `RevertNativeForTransitionHeavyStages`（`spark.comet.exec.transitionRevert.enabled=true`）和 `MakeDateEvaluation` 这类外部规则触发回退时，也会自动在 Spark `SortAggregateExec` 下方恢复 `SortExec`，避免 Spark 对未排序输入产生重复分组的正确性 Bug。

---

## 4. 遇到的问题、权衡与演进过程

### 4.1 三个 Commit 的关键演进

1. **Commit 1 (`ff176c8f`) — 初版（同时丢弃 Partial 与 Final/Complete 的输入排序）**：
   - 最初同时支持了 `Partial`/`PartialMerge`（丢弃排序且无输出顺序）和 `Final`/`Complete`（丢弃输入排序但保持 `orderedOutput = true`，依赖 DataFusion 在聚合后对输出排序）；
   - 新增了自定义方法 `restoreSparkPlan` 用于回退。
2. **Commit 2 (`0e5de7f4`) — 全面响应 `@comphead` Review 与 CI 诊断**：
   - **修复 `nativeOp` 过期陷阱**：删除了 `Final`/`Complete` 分支及 `orderedOutput` 参数，仅对 Shuffle 下方的 Partial 丢弃排序；
   - **修复 `transitionRevert` 正确性漏洞**：移除 `restoreSparkPlan`，改为重写标准钩子 `CometExec.sparkFallback`，覆盖所有回退路径，并新增 `transitionRevert.enabled=true` 测试；
   - **定位并修复 `Spark 4.1, JDK 17 [exec]` CI 失败**：排查发现是 `CometPlanEqualitySuite` 检测到 `CometSortAggregateExec` 新增的 `droppedInputSort` 字段未包含在 `CometBaseAggregateExec.equals`/`hashCode` 中；补齐后 `CometPlanEqualitySuite` 与全部 18 个 `SortAggregate` 测试通过；
   - **加固测试与文档**：测试新增 `hasSortBelowHashAgg(partial.nativeOp)` 直接校验 Protobuf，补全 `assert(partials.nonEmpty, plan)`，按 Rule T3 修订 `CometConf.scala` 文档。
3. **Commit 3 (`1009c6d3`) — 清理无用 import**：
   - 移除删除 `Complete` 分支后残留的未用 `Complete` import，消除编译告警。

### 4.2 构建环境插曲（#7664）

PR 提交时 `main` 刚通过 **#7664** 升级至 Arrow Java 20.0.0，作者本地环境暂无法拉取该依赖，因此在 #7664 前一个 commit 上 cherry-pick 本 PR 代码完成本地构建与全量验证（零冲突且不涉及任何 Arrow Java 代码），由 GitHub CI 覆盖最新 `main`。

---

## 5. Review 评论与社区讨论

本 PR 共收到 **6 条 Review** 和 **10 条行内评论**（`@comphead` 提出 5 条高质量核心评审意见，作者逐条回复并落地）：

1. **`@comphead`（行内评论 #4762657204 — Final 聚合的 `nativeOp` 过期 Bug）**：
   - **问题**：深刻指出当 `Final` 聚合上方有原生父算子（如 `CometSortMergeJoinExec`、`CometProjectExec`、`CometFilterExec`）时，父算子转换阶段已经将旧子节点的 `nativeOp` 嵌入了自己的 Protobuf，而 `convertBlock` 只序列化块根节点的 `nativeOp`。因此仅修改 `Final` 聚合的 `nativeOp` 并不会生效——Spark 计划看起来去掉了 `CometSortExec`，实际底层仍在跑 `HashAgg` 套 `Sort`！鉴于 PR 基准已证明收益全部来自 Partial，且 Shuffle 下方的 Partial 绝无原生祖先，建议简化为只丢弃 Partial 排序并移除 `Final`/`Complete` 与 `orderedOutput`。
   - **作者回复（#4763242459）**：完全采纳，在 `0e5de7f4a` 中简化为仅处理 Shuffle 下方的 Partial，彻底消除 `nativeOp` 过期隐患。

2. **`@comphead`（行内评论 #4762657211 — `sparkFallback` vs `restoreSparkPlan` 正确性 Bug）**：
   - **问题**：指出 Comet 已有标准钩子 `CometExec.sparkFallback`（文档明确规定改变 Spark 计划形态的算子必须重写它）。`RevertNativeForTransitionHeavyStages.revertToSpark` 与 `MakeDateEvaluation` 调用的是 `sparkFallback` 而非新建的 `restoreSparkPlan`。一旦同时开启 `spark.comet.exec.transitionRevert.enabled`，回退后的 Spark `SortAggregateExec` 会直接读取未排序的 Shuffle 输出，导致**结果出现重复分组**。
   - **作者回复（#4763242684）**：在 `0e5de7f4a` 中移除 `restoreSparkPlan`，改为重写 `CometSortAggregateExec.sparkFallback`，统一 `CometExecRule` 的 3 处调用点，并新增 `transitionRevert.enabled=true` 回归测试。

3. **`@comphead`（行内评论 #4762657220 — 测试未验证实际序列化 `nativeOp`）**：
   - **问题**：指出 Sort-Merge Join 和多列键测试即便 Final 的输出排序未生效也能通过（因为 Join 内部仍嵌着旧 `Sort`），建议直接断言序列化 `nativeOp` Protobuf 中 `HashAgg` 下方没有 `Sort`。
   - **作者回复（#4763242897）**：在 `0e5de7f4a` 中新增 `hasSortBelowHashAgg(op: Operator)` 辅助方法，在所有相关测试中同时断言 `droppedInputSort.isDefined` 与 `!hasSortBelowHashAgg(partial.nativeOp)`。

4. **`@comphead`（行内评论 #4762657223 — 空集合 `foreach` 静默通过）**：
   - **问题**：指出 `sortAggregates(plan).filter(_.modes == Seq(Partial)).foreach { ... }` 若过滤结果为空会静默通过，应先断言 `nonEmpty`。
   - **作者回复（#4763243089）**：在 `0e5de7f4a` 中补上 `assert(partials.nonEmpty, plan)`。

5. **`@comphead`（行内评论 #4762657227 — 文档风格规范 Rule T3）**：
   - **问题**：指出 `docs/source/contributor-guide/style_guide.md` 的 Rule T3 要求避免单独使用 `"native"`，应改用 `"Rust-implemented"` 或 `"runs in Comet"`，并随逻辑简化精简配置文档。
   - **作者回复（#4763243298）**：在 `0e5de7f4a` 中按 Rule T3 改写并精简了 `COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED` 的 `.doc(...)`。

6. **`@comphead`（总评 — CI `Spark 4.1, JDK 17 [exec]` 失败排查）**：
   - **问题**：提醒 Fork CI 中 `Spark 4.1, JDK 17 [exec]` 失败，要求确认是否由新增测试导致。
   - **作者回复（Issue 评论 #7331130294）**：确认失败源为 `CometPlanEqualitySuite` 报告 `droppedInputSort`/`orderedOutput` 缺失于 `equals`，已在 `0e5de7f4a` 中补齐 `CometBaseAggregateExec.equals`/`hashCode` 并本地验证全部通过。

---

## 6. 测试覆盖与性能验证

### 6.1 新增测试（`CometAggregateSuite.scala`，共 9 个测试方法）

1. **`SortAggregate drops the sort on its grouping keys when enabled`**：覆盖基础聚合与结果列重排（触发 `Projection` 包裹 `HashAgg`），在 AQE 开/关下验证结果一致、Partial 去掉 `CometSortExec` 且 `!hasSortBelowHashAgg(partial.nativeOp)` 且 `outputOrdering.isEmpty`、Final 保留排序和顺序、`partial.sparkFallback(...)` 恢复 `SortExec`、配置关闭时保留排序。
2. **`SortAggregate keeps its input sort for an order-sensitive aggregate`**：验证含 `first(...)` 时保留排序。
3. **`SortAggregate without its partial input sort still feeds a sort-merge join in key order`**：验证 AQE 开/关下聚合结果直接驱动 Sort-Merge Join，Partial 去掉了排序且结果匹配 Spark。
4. **`SortAggregate keeps a partial's input sort when no shuffle follows it`**：使用 `/*+ REPARTITION(_1) */` 使输入已按分组键分区，Final 直接读取 Partial（中间无 Shuffle），断言 `partials.nonEmpty` 且保留排序。
5. **`SortAggregate without its partial input sort handles null, float and multi-column keys`**：覆盖 `null`、`Double.NaN`、`-0.0`/`0.0`、`NegativeInfinity`、空字符串三列复合键聚合及下游 Join。
6. **`SortAggregate drops the input sort of a distinct aggregate's bottom partial`**：验证 `count(DISTINCT _3)` 多阶段计划中，仅最底层 Shuffle 下的 `Partial` 丢弃排序，而直接喂给上层聚合的 `PartialMerge` 与 `Final` 均保留排序。
7. **`SortAggregate with dropped input sort stays correct when transition revert is enabled`**：同时开启 `spark.comet.exec.transitionRevert.enabled=true` 验证回退正确性。
8. **`SortAggregate without its input sort feeds a Spark final aggregate correctly`**：关闭 `COMET_ENABLE_FINAL_HASH_AGGREGATE` 使 Final 留在 Spark，验证混合执行正确。
9. **`SortAggregate keeps its input sort for every order-sensitive aggregate`**：覆盖 `last(...)` 与 `collect_list(...)`。

此外，作者在本地强制开启该配置跑通了 `CometAggregateSuite`、`CometExecRuleSuite` 与 `CometInMemoryCacheSuite`（**386 passed, 0 failed**，1 canceled 仅限 Spark 4.2），修订后本地跑通 `CometPlanEqualitySuite` 及全部 18/18 个 `SortAggregate` 测试。

### 6.2 性能基准与内存抗压验证（`CometSortAggregateBenchmark`）

**吞吐量对比**（800 万行，字符串 `min`/`max`，`local[1]`）：

| GROUP BY | 每组平均行数 | Spark | Comet（带输入排序） | Comet（去输入排序） | 相对带排序变化 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| int key, 1,000 groups | ~8,400 | 3,845 ms | 1,701 ms | 576 ms | **3.0x faster** |
| int key, 10,000 groups | ~840 | 3,918 ms | 1,896 ms | 677 ms | **2.8x faster** |
| int key, 100,000 groups | ~84 | 4,026 ms | 2,085 ms | 2,392 ms | 15% slower |
| int key, 1,000,000 groups | ~8 | 5,912 ms | 3,424 ms | 4,105 ms | 20% slower |
| string key, 10,000 groups | ~840 | 8,815 ms | 4,272 ms | 751 ms | **5.7x faster** |
| three keys, 11,100 groups | ~760 | 9,526 ms | 4,920 ms | 823 ms | **6.0x faster** |

**内存压力下的可靠性验证**（复现 #7146：12 列 `GROUP BY` + 字符串 `min`/`max`，420 万行，近乎 1 行/组，`local[1]`）：

| 堆外内存池 | 带输入排序（现网行为） | 去掉输入排序（本 PR） |
| :--- | :--- | :--- |
| 64 MB | 失败：`Additional allocation failed for OrderedPartialAggregateStream[0]` | **成功**，22.6 s（自动 spill） |
| 128 MB | 失败：同上 | **成功**，18.3 s（自动 spill） |
| 256 MB | 失败：同上 | **成功**，19.0 s（自动 spill） |

---

# English Report

## 1. Background & Problem Statement

This PR closes **#7146** (`Run SortAggregateExec as a native hash aggregate without its input sort`).

### 1.1 Root Cause

Spark plans a `SortAggregateExec` whenever an aggregation buffer cannot hold a value in an `UnsafeRow` (e.g., string/binary `min`/`max`), and `EnsureRequirements` places a `SortExec` on the grouping keys underneath it. Previously, Comet preserved that `CometSortExec` even though DataFusion's aggregate hashes its groups regardless of input order. This caused:
1. **Unnecessary full-input sorting overhead**, especially expensive for string and multi-column keys.
2. **Severe OOM/spill failures under memory pressure (#7146)**:
   - `ExternalSorter` reserves ~2× per buffered batch and suffers from spill-memory re-acquisition contention in DataFusion 55 (`apache/datafusion#24739`, fixed in 56).
   - On input sorted by all grouping keys, DataFusion runs `OrderedPartialAggregateStream`, which **cannot spill** and fails immediately when an allocation is denied—whereas hash partial aggregation emits early and spills.
   - In #7146 (87 grouping columns with string `min`/`max`), **39 of 40 map tasks failed** with `Additional allocation failed for OrderedPartialAggregateStream[0]`, and retries failed in `ExternalSorterMerge[0]`.

### 1.2 Why Off by Default & Cross-Repo Context

The new config `spark.comet.exec.sortAggregate.dropInputSort.enabled` defaults to **`false`** for two reasons:
1. **DataFusion 55 memory under-reporting (#6936)**: `MinMaxBytesAccumulator` retains peak `Vec<u8>` capacity while reporting only current string length in `size()`. Fixed upstream in `apache/datafusion#26154` (DataFusion 56.0.0), arriving in Comet via **#7249**.
2. **High-cardinality regression**: With very few rows per group across millions of groups, hash aggregation is 15%–20% slower than sorting + streaming due to random cache misses and grouped string `min`/`max` accumulator overhead. The author opened **`apache/datafusion#27914`** and **`apache/datafusion#27920`** upstream (speeding up the accumulator by 8%–27% in micro-benchmarks).

---

## 2. Overview of Key Changes

**5 Scala files modified** (+431 / -3), **zero Rust changes**:

| File Path | Diff | Summary |
| :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +13 / -0 | Added `COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED` (`spark.comet.exec.sortAggregate.dropInputSort.enabled`, default `false`), compliant with documentation Rule T3 |
| `spark/src/main/scala/org/apache/comet/rules/CometExecRule.scala` | +91 / -2 | Added `ORDER_SENSITIVE_AGGREGATES`, `withoutAggregateInputSort`, `dropSortAggregateInputSorts`, and `withoutInputSort`; wired pass after conversion; unified 3 aggregate fallback sites onto `agg.sparkFallback(...)` |
| `spark/src/main/scala/org/apache/spark/sql/comet/operators.scala` | +24 / -1 | Added `droppedInputSort` to `CometBaseAggregateExec` (including `equals`/`hashCode`); overrode `outputOrdering` and `sparkFallback` on `CometSortAggregateExec` |
| `spark/src/test/scala/org/apache/comet/exec/CometAggregateSuite.scala` | +198 / -0 | Added 9 test suites covering AQE on/off, projections, protobuf `nativeOp` inspection, order-sensitive aggregates, SMJ, repartitioned partial, null/NaN/±0.0/multi-col keys, distinct aggregates, transition revert, and Spark final |
| `spark/src/test/scala/org/apache/spark/sql/benchmark/CometSortAggregateBenchmark.scala` | +105 / -0 | New benchmark comparing Spark vs Comet (with/without input sort) across 6 cardinalities/key shapes on 8M rows |

---

## 3. Solution Design & Implementation Details

### 3.1 Post-Conversion Pass (`dropSortAggregateInputSorts`)

Runs in `CometExecRule` after conversion and `revertRedundantColumnarShuffle`, ensuring only a `CometSortExec` converted alongside its `CometSortAggregateExec` is touched (never a sort under a Spark aggregate).

Matches only `ShuffleExchangeLike` whose direct child is a `Partial` or `PartialMerge` `CometSortAggregateExec`:
- The shuffle discards input ordering anyway and Spark re-sorts below the final aggregate;
- Because the shuffle ends the native execution block, the partial aggregate has **no native ancestor** whose embedded `nativeOp` protobuf could become stale;
- Benchmarks show all performance gains (and high-cardinality slowdowns) come from the partial stage.

### 3.2 Safety Checks & Protobuf Splicing (`withoutInputSort` / `withoutAggregateInputSort`)

`withoutInputSort` returns `None` unless:
1. `agg.child` is a `CometSortExec`;
2. `sort.sortOrder` matches `agg.originalPlan.requiredChildOrdering.headOption` in length and `SortOrder.orderingSatisfies`;
3. None of `agg.aggregateExpressions` is in `ORDER_SENSITIVE_AGGREGATES = Set("First", "Last", "CollectList", "ListAgg")`;
4. `agg.serializedPlanOpt.isEmpty`.

`withoutAggregateInputSort(op: Operator)` splices out the `Sort` under `HashAgg` (handling an optional enclosing `Projection` node), rewires `HashAgg`'s child to `sort.getChildren(0)`, and sets `ordered_by_grouping_keys = false`.

### 3.3 Ordering, Equality & Fallback Safety (`operators.scala`)

- `CometBaseAggregateExec` adds `def droppedInputSort: Option[Seq[SortOrder]] = None` and includes it in `equals` and `hashCode` (fixing `CometPlanEqualitySuite`).
- `CometSortAggregateExec` overrides:
  - `outputOrdering`: returns `Nil` when `droppedInputSort.isDefined`.
  - `sparkFallback(newChildren)`: re-wraps each child in `SortExec(order, global = false, _)` before delegating to `super.sparkFallback`.
- All three fallback sites in `CometExecRule` (`restoreSparkPartial`, ancestor fallback propagation, and `revertChain`) now call `agg.sparkFallback(...)`, and external rules (`RevertNativeForTransitionHeavyStages`, `MakeDateEvaluation`) automatically get the restored `SortExec` as well.

---

## 4. Challenges, Trade-offs & Evolution

- **Commit 1 (`ff176c8f`)**: Initial implementation dropped input sorts on both `Partial`/`PartialMerge` and `Final`/`Complete` aggregates (keeping `orderedOutput = true` for Final) and introduced a separate `restoreSparkPlan` method.
- **Commit 2 (`0e5de7f4`)**: Simplified to partial-under-shuffle only (eliminating stale ancestor `nativeOp` bugs), replaced `restoreSparkPlan` with `CometExec.sparkFallback`, added `droppedInputSort` to `equals`/`hashCode` (fixing CI's `CometPlanEqualitySuite` failure), updated `CometConf` docs for Rule T3, and strengthened tests with `hasSortBelowHashAgg(partial.nativeOp)` and `transitionRevert` coverage.
- **Commit 3 (`1009c6d3`)**: Removed the unused `Complete` import in `CometExecRule.scala`.
- **Build note**: Local testing was cherry-picked onto the commit right before #7664 (Arrow Java 20.0.0) due to local artifact fetch restrictions; GitHub CI verified current `main`.

---

## 5. Reviewer Comments & Discussion

Received **6 reviews** and **10 inline comments**, led by `@comphead`:

1. **Stale `nativeOp` on Final aggregates with native parents (`#4762657204`)**: `@comphead` caught that rewriting a `Final` aggregate's `nativeOp` does not reach the serialized native block when a native parent (e.g., `CometSortMergeJoinExec`, `CometProjectExec`, `CometFilterExec`) already embedded the old child `nativeOp`. Recommended dropping only the partial's sort under a shuffle and removing `Final`/`Complete`/`orderedOutput`. Author adopted this in `0e5de7f4a`.
2. **`sparkFallback` vs `restoreSparkPlan` correctness bug (`#4762657211`)**: `@comphead` pointed out that `RevertNativeForTransitionHeavyStages` and `MakeDateEvaluation` invoke `CometExec.sparkFallback`, not `restoreSparkPlan`, which would cause duplicate groups under `spark.comet.exec.transitionRevert.enabled=true`. Author overrode `sparkFallback`, unified the 3 `CometExecRule` call sites, and added a `transitionRevert` test.
3. **Asserting on serialized `nativeOp` (`#4762657220`)**: `@comphead` noted the SMJ and multi-key tests could pass even if the native `Sort` remained; author added `hasSortBelowHashAgg(partial.nativeOp)` assertions.
4. **Non-empty assertion before `foreach` (`#4762657223`)**: `@comphead` flagged a vacuous `foreach` in the repartitioned partial test; author added `assert(partials.nonEmpty, plan)`.
5. **Docs Style Guide Rule T3 (`#4762657227`)**: `@comphead` asked to replace standalone `"native"` in `CometConf.scala` with `"running in Comet"` / `"Rust-implemented"` and shorten the doc; author updated it.
6. **CI `Spark 4.1, JDK 17 [exec]` failure**: `@comphead` asked to check the failure; author traced it to `CometPlanEqualitySuite` flagging `droppedInputSort` missing from `equals`/`hashCode`, fixed it, and verified `CometPlanEqualitySuite` + 18/18 `SortAggregate` tests pass.

---

## 6. Test Coverage & Verification

### 6.1 Unit & Integration Tests (`CometAggregateSuite.scala`)

9 new tests covering: basic & projected aggregates (AQE on/off, `nativeOp` protobuf check, `sparkFallback` check, config off), order-sensitive `first`/`last`/`collect_list`, Sort-Merge Join input ordering, repartitioned partial without shuffle, null/NaN/±0.0/infinity/null-string multi-column keys + join, multi-stage `count(DISTINCT)` aggregates, `transitionRevert.enabled=true`, and Spark Final hybrid execution. Also verified `CometAggregateSuite`, `CometExecRuleSuite`, and `CometInMemoryCacheSuite` with the flag forced on (**386 passed, 0 failed**).

### 6.2 Benchmarks & Memory-Pressure Reliability (`CometSortAggregateBenchmark`)

**Throughput (8M rows, string `min`/`max`, `local[1]`)**:
- `int key, 1,000 groups` (~8,400 rows/group): 1,701 ms → 576 ms (**3.0× faster**)
- `int key, 10,000 groups` (~840 rows/group): 1,896 ms → 677 ms (**2.8× faster**)
- `int key, 100,000 groups` (~84 rows/group): 2,085 ms → 2,392 ms (15% slower)
- `int key, 1,000,000 groups` (~8 rows/group): 3,424 ms → 4,105 ms (20% slower)
- `string key, 10,000 groups` (~840 rows/group): 4,272 ms → 751 ms (**5.7× faster**)
- `three keys, 11,100 groups` (~760 rows/group): 4,920 ms → 823 ms (**6.0× faster**)

**Reliability under memory pressure (12-column `GROUP BY`, string `min`/`max`, 4.2M rows, ~1 row/group, `local[1]`)**:
- Off-heap pool 64 / 128 / 256 MB: **input sort fails at all three sizes** (`Additional allocation failed for OrderedPartialAggregateStream[0]`); **no input sort succeeds at all three** (22.6 s / 18.3 s / 19.0 s, spilling cleanly).
