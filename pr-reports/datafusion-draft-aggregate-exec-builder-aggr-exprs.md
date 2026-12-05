# Draft PR (Local/Fork Branch): `fix(physical-plan): recompute derived state in AggregateExec::with_new_aggr_exprs`

| Field | Value |
|---|---|
| **Repository** | `apache/datafusion` (local/fork branch, not yet submitted as an upstream PR) |
| **Branch** | `fix-aggregate-exec-builder-aggr-exprs` |
| **Status** | DRAFT / UNSUBMITTED (prepared local commit) |
| **Author** | Warren Zhu (`warren.zhu25@gmail.com`) |
| **Linked Issues / PRs** | None yet (prepared draft branch) |
| **Changed Files** | 3 files (`+413 / -33`):<br>- `datafusion/physical-optimizer/src/update_aggr_exprs.rs` (`+1 / -1`)<br>- `datafusion/physical-plan/src/aggregates/mod.rs` (`+333 / -2`)<br>- `datafusion/physical-plan/src/aggregates/optimizations.rs` (`+79 / -30`) |
| **Commits** | `f6a78a00` — `fix(physical-plan): recompute derived state in AggregateExec::with_new_aggr_exprs` (2026-12-02) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

在 Apache DataFusion 的物理计划中，`AggregateExec::with_new_aggr_exprs`（位于 `datafusion/physical-plan/src/aggregates/optimizations.rs`，标记为 `# Public Only for Internal Use`，主要供物理优化规则 `OptimizeAggregateOrder` 在 `datafusion/physical-optimizer/src/update_aggr_exprs.rs` 中调用）用于替换聚合算子内部的聚合表达式列表 `aggr_expr`。

修改前的实现仅执行 `self.clone()`，直接覆盖 `new.kind` 里的 `aggr_expr` 并重置 `metrics`，而将维护一切不变量的责任推给调用方（注释仅写了 *"The caller must preserve the schema, filters, and ordering requirements"*）：

```rust
pub fn with_new_aggr_exprs(
    &self,
    aggr_expr: impl Into<Arc<[Arc<AggregateFunctionExpr>]>>,
) -> Self {
    let mut new = self.clone();
    match &mut new.kind {
        AggregateKind::General { aggr_expr: old, .. } => *old = aggr_expr,
        ...
    }
    new.metrics = ExecutionPlanMetricsSet::new();
    new
}
```

这种“浅克隆 + 直接覆写字段”的实现存在四个隐患：
1. **派生排序需求与计划属性陈旧（Stale derived state）**：`AggregateExec` 内部缓存了基于 `aggr_expr` 计算出的 `required_input_ordering`、`input_order_mode`、等价属性和计划属性（`PlanProperties`）。一旦新表达式引入或移除了 `ORDER BY`（例如将普通 `array_agg(b)` 替换为 `array_agg(b ORDER BY b)` 或反之），旧的 `required_input_ordering` 不会更新，可能导致执行计划缺少必需的排序（结果错误）或保留多余的排序要求。
2. **输出 Schema 缺少校验**：如果替换后的聚合表达式改变了输出列数，或改变了任意列的数据类型、`nullable` 属性或字段 metadata，`with_new_aggr_exprs` 会静默产生一个与 `self.schema` 不一致的 `AggregateExec`，直到执行期才 panic 或输出错误数据。
3. **动态过滤器（`dynamic_filter`）未同步更新**：对于 `Partial` 模式下的 `MIN`/`MAX` 聚合，`AggregateExec` 会维护 `dynamic_filter: Option<Arc<AggrDynFilter>>` 用于动态下推过滤。如果把 `min(a)` 换成 `max(a)`、`min(b)` 或 `sum(a)`，陈旧的 `dynamic_filter` 仍会按旧聚合类型/旧列去过滤扫描数据，轻则失效、重则过滤掉正确数据；反之如果新表达式描述的动态过滤规格与旧的一模一样，则应当复用原有 `Arc<AggrDynFilter>` 以保持已下推到扫描节点的共享 `expression_id` 链接不断开。
4. **TopK / DistinctLimit 特化保留与指针比较语义**：原先仅针对 `TopKMinMax` 做了 `Arc::ptr_eq` 特判，且无法安全地使用 `PartialEq` 做短路（因为 `AggregateFunctionExpr::PartialEq` **忽略**了 `DISTINCT`、`IGNORE NULLS` 和 `ORDER BY`！）。

---

## 2. 核心改动总览

本草稿分支共修改 3 个文件（`+413 / -33`）：

1. **`datafusion/physical-plan/src/aggregates/optimizations.rs`（`+79 / -30`）**
   - 将 `AggregateExec::with_new_aggr_exprs` 的返回类型从 `Self` 改为 `Result<Self>`。
   - 增加基于 `Arc::ptr_eq` 的无变化快速路径（short-circuit）：所有 `aggr_expr` 指针完全相同时直接克隆并清空 `metrics`，从而保留 `TopK` / `DistinctLimit` 特化与原有 `dynamic_filter`。
   - 当表达式实际发生变化时：
     - 调用 `create_schema` 生成替换后的 schema，并通过新增辅助函数 `validate_schema_compatibility` 校验字段数量以及每个字段的 `data_type`、`is_nullable`、`metadata`（允许 alias/字段名变化并保留原输出 schema 的字段名）。
     - 通过 `AggregateExec::try_new_with_schema` 完整重建 `AggregateExec`，自动重算所有派生状态（`required_input_ordering`、`PlanProperties`、`dynamic_filter` 等）并自然丢弃不再适用的 `TopK`/`DistinctLimit` 特化。
     - 若新旧 `dynamic_filter` 均存在且 `old_df.matches_spec(new_df)` 为真，则复用 `Arc::clone(old_df)` 保留既有动态过滤下推链接。
2. **`datafusion/physical-plan/src/aggregates/mod.rs`（`+333 / -2`）**
   - 为 `DynamicFilterAggregateType` 派生 `PartialEq, Eq`。
   - 为 `AggrDynFilter` 实现 `fn matches_spec(&self, other: &Self) -> bool`，比对 `accumulator_dyn_filter_info` 的 `aggr_type` / `aggr_index` 以及 `filter.children()` 的输入列引用。
   - 新增 4 个覆盖全面的单元测试（`+313` 行）。
3. **`datafusion/physical-optimizer/src/update_aggr_exprs.rs`（`+1 / -1`）**
   - 更新唯一上游调用点 `OptimizeAggregateOrder::optimize`：`aggr_exec.with_new_aggr_exprs(aggr_exprs)?`。

---

## 3. 解决方案与实现细节

### 3.1 基于指针相等的快速短路路径

```rust
// Compare by allocation rather than `PartialEq`, because
// `AggregateFunctionExpr`'s `PartialEq` ignores DISTINCT, IGNORE NULLS,
// and ORDER BY.
if aggr_expr.len() == self.aggr_expr().len()
    && aggr_expr
        .iter()
        .zip(self.aggr_expr())
        .all(|(new, existing)| Arc::ptr_eq(new, existing))
{
    let mut new = self.clone();
    new.metrics = ExecutionPlanMetricsSet::new();
    return Ok(new);
}
```

关键细节：
- `AggregateFunctionExpr` 的 `PartialEq` 实现忽略了 `distinct`、`ignore_nulls` 和 `order_bys`（例如 `count(b)` 与 `count(DISTINCT b)` 在 `PartialEq` 下居然相等）。
- 因此绝不能用 `aggr_expr == self.aggr_expr()` 判断是否无变化，否则将 `count(b)` 替换为 `count(DISTINCT b)` 会被错误短路丢弃！
- 使用 `Arc::ptr_eq` 既能 100% 避免误判，又让优化器重访未修改的 `TopKMinMax` / `TopKDistinct` / `DistinctLimit` 算子时安全保留特化，同时在传入新分配的 `Arc` 时自动重建并丢弃特化。

### 3.2 Schema 兼容性校验（`validate_schema_compatibility`）

```rust
let replacement_schema =
    create_schema(&self.input.schema(), self.group_by(), &aggr_expr, self.mode)?;
validate_schema_compatibility(&replacement_schema, &self.schema)?;
```

`validate_schema_compatibility(replacement, existing)` 检查：
1. 字段总数一致：`replacement.fields().len() == existing.fields().len()`；
2. 逐列检查三个不变量：
   - `replacement_field.data_type() == existing_field.data_type()`
   - `replacement_field.is_nullable() == existing_field.is_nullable()`
   - `replacement_field.metadata() == existing_field.metadata()`
3. **刻意不要求字段名相同**：例如将 `min(b) AS agg_col` 替换为 `max(b) AS other_name` 是允许的，后续调用 `AggregateExec::try_new_with_schema(..., Arc::clone(&self.schema))` 会保留原输出字段名 `agg_col`，保证上游父算子的列引用不失效。任何违反上述不变量的替换都会返回带详细诊断信息的 `internal_err!`。

### 3.3 通过 `try_new_with_schema` 重算派生状态

```rust
let mut new = AggregateExec::try_new_with_schema(
    self.mode,
    Arc::clone(self.group_by()),
    aggr_expr.to_vec(),
    self.clone_filter_exprs(),
    Arc::clone(&self.input),
    Arc::clone(&self.input_schema),
    Arc::clone(&self.schema),
)?;
```

复用 `AggregateExec` 自身的规范构造函数 `try_new_with_schema`，一次解决所有派生状态一致性问题：
- 重新计算 `required_input_ordering`、`input_order_mode`、`PlanProperties`（分区、排序、等价类）；
- 保留现有的 `filter_exprs`（`self.clone_filter_exprs()`）；
- 自动退化为 `AggregateKind::General`，不再继承旧表达式对应的 `TopK` 或 `DistinctLimit` 特化；
- 重新初始化 `new.dynamic_filter`（支持动态过滤的新表达式会创建新的 `AggrDynFilter`，不支持的如 `sum(a)` 则为 `None`）。

### 3.4 动态过滤器规格比对与实例复用（`AggrDynFilter::matches_spec`）

在 `datafusion/physical-plan/src/aggregates/mod.rs` 中：

```rust
impl AggrDynFilter {
    fn matches_spec(&self, other: &Self) -> bool {
        let self_children = self.filter.children();
        let other_children = other.filter.children();
        self.accumulator_dyn_filter_info.len() == other.accumulator_dyn_filter_info.len()
            && self
                .accumulator_dyn_filter_info
                .iter()
                .zip(&other.accumulator_dyn_filter_info)
                .all(|(a, b)| a.aggr_type == b.aggr_type && a.aggr_index == b.aggr_index)
            && self_children.len() == other_children.len()
            && self_children
                .iter()
                .zip(other_children.iter())
                .all(|(a, b)| a.eq(b))
    }
}
```

在 `with_new_aggr_exprs` 中：
```rust
if let (Some(old_df), Some(new_df)) = (&self.dynamic_filter, &new.dynamic_filter)
    && old_df.matches_spec(new_df)
{
    new.dynamic_filter = Some(Arc::clone(old_df));
}
```
这样处理兼顾了正确性与优化效果：
- 如果替换前后都是 `min(a)`（即使重新分配了 `Arc<AggregateFunctionExpr>`），`matches_spec` 返回 `true`，保留原有 `Arc<AggrDynFilter>`，其内部的 `DynamicFilterPhysicalExpr` 及其 `expression_id` 不变，已下推到数据源的动态过滤链路保持连通；
- 如果从 `min(a)` 变为 `max(a)`（`aggr_type` 改变）或 `min(b)`（`filter.children()` 列引用改变），`matches_spec` 返回 `false`，使用新建的 `new.dynamic_filter`；
- 如果从 `min(a)` 变为 `sum(a)`，`new.dynamic_filter` 为 `None`，旧过滤器被安全丢弃；从 `sum(a)` 变回 `min(a)` 则自动重建新的过滤器。

---

## 4. 遇到的问题、权衡与演进过程

1. **API 变更权衡（返回 `Result<Self>`）**：
   - 将签名从 `-> Self` 改为 `-> Result<Self>` 是一次签名变更，但 `with_new_aggr_exprs` 在文档中已明确标注为 `# Public Only for Internal Use`（供 `datafusion-physical-optimizer` 内部调用，不作为外部稳定 API）。改为返回 `Result<Self>` 使 schema 校验和 `try_new_with_schema` 的错误能够显式传播，避免静默构造非法物理算子。
2. **为何不能用 `PartialEq` 做短路**：
   - 在编写和测试过程中明确捕捉到 `AggregateFunctionExpr::PartialEq` 忽略 `distinct` / `ignore_nulls` / `order_bys` 的陷阱（并在单测中显式 `assert_eq!(count_b, count_distinct_b)` 锁定这一事实），最终采用 `Arc::ptr_eq` 作为精确、零成本的短路条件。
3. **动态过滤器的保留 vs. 重建**：
   - 如果一刀切地总是使用 `try_new_with_schema` 新建的 `dynamic_filter`，当优化器仅重写了同一批 `min`/`max` 表达式（如改变排序需求或重新构建 `Arc`）时，会生成新的 `expression_id`，导致之前已经下推到 `DataSourceExec` 的动态过滤器失效（脱钩）。通过 `AggrDynFilter::matches_spec` 精确判断规格一致性，实现了“同规格保链接，异规格必重建”。
4. **当前状态**：
   - 已在本地分支 `fix-aggregate-exec-builder-aggr-exprs` 完成单提交 `f6a78a00`（2026-12-02），尚未提交为上游 GitHub PR。

---

## 5. Review 评论与社区讨论

本改动目前处于本地/Fork 草稿分支阶段（`fix-aggregate-exec-builder-aggr-exprs`），尚未在 `apache/datafusion` 上开启 PR，因此暂无社区 Review 评论。

---

## 6. 测试覆盖与性能验证

在 `datafusion/physical-plan/src/aggregates/mod.rs` 的 `mod tests` 中新增了 4 个针对性单元测试（总计 313 行）：

1. **`with_new_aggr_exprs_recomputes_required_input_ordering`**：
   - 构造带 `GROUP BY a` 的单阶段 `array_agg(b)`（无序），验证 `required_input_ordering()` 全为 `None`；
   - 替换为 `array_agg(b ORDER BY b)`，验证 `required_input_ordering()` 出现 `Some(...)`；
   - 再替换回无序 `array_agg(b)`，验证 `required_input_ordering()` 重新归为全 `None`。
2. **`with_new_aggr_exprs_validates_output_schema`**：
   - 用兼容但不同别名的 `max(b) AS other_name` 替换 `min(b) AS agg_col`，验证成功且输出 schema 保持原列名 `agg_col`；
   - 验证 **类型不匹配**（`min(c: Utf8)` 替换 `min(b: Int64)`）报错；
   - 验证 **空值性不匹配**（非空 `count(b)` 替换可空 `min(b)`）报错；
   - 验证 **字段 metadata 不匹配**（带 `{"k": "v"}` metadata 的 `min(d)`）报错；
   - 验证 **字段数量不匹配**（2 个表达式替换 1 个表达式）报错。
3. **`with_new_aggr_exprs_updates_dynamic_filter`**：
   - 在 `AggregateMode::Partial` 无分组 `min(a)` 上记录原始 `dynamic_filter.filter.expression_id()`；
   - 替换为新分配的 `min(a)`：验证保留相同 `expression_id`；
   - 替换为 `max(a)`：验证重建新 `expression_id` 且 `aggr_type == DynamicFilterAggregateType::Max`；
   - 替换为 `min(b)`：验证重建新 `expression_id` 且 `filter.children()[0]` 指向列 `b`；
   - 替换为不支持动态过滤的 `sum(a)`：验证 `dynamic_filter` 变为 `None`；
   - 再替换回 `min(a)`：验证重新创建 `Some(...)` 动态过滤器。
4. **`with_new_aggr_exprs_short_circuits_by_pointer_not_partial_eq`**：
   - 验证 `count(b) == count(DISTINCT b)`（`PartialEq` 忽略 `distinct`），但 `with_new_aggr_exprs(vec![count_distinct_b])` 不会误短路，替换后 `is_distinct()` 为 `true`；
   - 对已应用 `try_optimize_topk(10, "min_b", ...)` 的 `AggregateExec`：传入同一 `Arc::clone(&min_b)` 时保留 `limit_options().is_some()`，传入新分配的 `min_b_new` 时安全丢弃 TopK 特化（`limit_options().is_none()`）。

---

# English Report

## 1. Background & Problem Statement

In Apache DataFusion, `AggregateExec::with_new_aggr_exprs` (`datafusion/physical-plan/src/aggregates/optimizations.rs`, documented as `# Public Only for Internal Use` and called by `OptimizeAggregateOrder` in `datafusion/physical-optimizer/src/update_aggr_exprs.rs`) replaces the aggregate expressions of an existing `AggregateExec`.

Previously, `with_new_aggr_exprs` simply cloned `self`, overwrote `aggr_expr` inside `new.kind`, and reset `metrics`, leaving all invariant preservation to the caller:

```rust
pub fn with_new_aggr_exprs(
    &self,
    aggr_expr: impl Into<Arc<[Arc<AggregateFunctionExpr>]>>,
) -> Self { ... }
```

This shallow mutation had four correctness and robustness gaps:
1. **Stale derived ordering requirements & plan properties**: `AggregateExec` caches `required_input_ordering`, `input_order_mode`, and `PlanProperties` computed from `aggr_expr`. Adding or removing `ORDER BY` on an aggregate expression left `required_input_ordering` stale.
2. **Unvalidated output schema**: Replacement expressions that changed the field count, data type, nullability, or field metadata silently produced an `AggregateExec` inconsistent with its cached `self.schema`.
3. **Stale `dynamic_filter` state**: Partial `MIN`/`MAX` aggregates maintain `dynamic_filter: Option<Arc<AggrDynFilter>>`. Replacing `min(a)` with `max(a)`, `min(b)`, or `sum(a)` left the old dynamic filter attached, while naively always recreating it would break pushdown links (new `expression_id`) even when the filter spec did not change.
4. **Fragile short-circuiting & TopK specialization**: `AggregateFunctionExpr::PartialEq` ignores `DISTINCT`, `IGNORE NULLS`, and `ORDER BY`, so equality-based short-circuiting would silently drop semantic changes.

---

## 2. Overview of Key Changes

This prepared local/fork branch modifies 3 files (`+413 / -33`):

1. **`datafusion/physical-plan/src/aggregates/optimizations.rs` (`+79 / -30`)**
   - Changed `AggregateExec::with_new_aggr_exprs` return type from `Self` to `Result<Self>`.
   - Added a pointer-equality (`Arc::ptr_eq`) fast path that clones `self` and resets `metrics`, preserving `TopK`/`DistinctLimit` specialization and `dynamic_filter` when the exact same `Arc`s are passed.
   - On actual replacement:
     - Computes `replacement_schema` via `create_schema` and validates compatibility against `self.schema` using `validate_schema_compatibility` (enforcing field count, `data_type`, `is_nullable`, and `metadata`, while preserving existing field names).
     - Reconstructs the operator via `AggregateExec::try_new_with_schema`, recomputing `required_input_ordering`, `PlanProperties`, and `dynamic_filter`, and dropping any `TopK`/`DistinctLimit` specialization.
     - Reuses `Arc::clone(old_df)` when both old and new `dynamic_filter`s exist and `old_df.matches_spec(new_df)` holds.
2. **`datafusion/physical-plan/src/aggregates/mod.rs` (`+333 / -2`)**
   - Derived `PartialEq, Eq` on `DynamicFilterAggregateType`.
   - Added `AggrDynFilter::matches_spec(&self, other: &Self) -> bool` comparing `aggr_type`, `aggr_index`, and `filter.children()`.
   - Added 4 comprehensive unit tests (`+313` lines).
3. **`datafusion/physical-optimizer/src/update_aggr_exprs.rs` (`+1 / -1`)**
   - Propagated `?` at the call site in `OptimizeAggregateOrder::optimize`: `aggr_exec.with_new_aggr_exprs(aggr_exprs)?`.

---

## 3. Solution Design & Implementation Details

### 3.1 Pointer-Based Short-Circuit

```rust
if aggr_expr.len() == self.aggr_expr().len()
    && aggr_expr
        .iter()
        .zip(self.aggr_expr())
        .all(|(new, existing)| Arc::ptr_eq(new, existing))
{
    let mut new = self.clone();
    new.metrics = ExecutionPlanMetricsSet::new();
    return Ok(new);
}
```

Because `AggregateFunctionExpr::PartialEq` ignores `distinct`, `ignore_nulls`, and `order_bys`, using `Arc::ptr_eq` guarantees that no semantic change (such as `count(b)` → `count(DISTINCT b)`) is ever skipped, while revisiting an unchanged `TopK` or `DistinctLimit` node still preserves its specialization cleanly.

### 3.2 Output Schema Compatibility Validation (`validate_schema_compatibility`)

Computes `replacement_schema = create_schema(&self.input.schema(), self.group_by(), &aggr_expr, self.mode)?` and checks:
- Matching field count (`replacement.fields().len() == existing.fields().len()`).
- Per-field equality of `data_type()`, `is_nullable()`, and `metadata()`.
- Field names (aliases) are intentionally allowed to differ in the replacement expressions; passing `Arc::clone(&self.schema)` to `try_new_with_schema` preserves the original output column names for parent operators.

### 3.3 Full Derived-State Recomputation via `try_new_with_schema`

Calling `AggregateExec::try_new_with_schema` with `self.mode`, `self.group_by()`, `aggr_expr.to_vec()`, `self.clone_filter_exprs()`, `self.input`, `self.input_schema`, and `self.schema` ensures `required_input_ordering`, `input_order_mode`, `PlanProperties`, and `dynamic_filter` are all recomputed consistently through the single canonical constructor, and any previous `TopK`/`DistinctLimit` specialization is safely dropped to `AggregateKind::General`.

### 3.4 Dynamic Filter Spec Matching (`AggrDynFilter::matches_spec`)

`AggrDynFilter::matches_spec` checks that both filters have the same `accumulator_dyn_filter_info` (`aggr_type` and `aggr_index`) and equal `filter.children()` expressions. If `old_df.matches_spec(new_df)` is true, `new.dynamic_filter = Some(Arc::clone(old_df))` preserves the existing `DynamicFilterPhysicalExpr` instance (and its `expression_id` shared with pushed-down scan filters). Otherwise, the newly built `new.dynamic_filter` (or `None` for non-filterable aggregates like `sum`) takes effect.

---

## 4. Challenges, Trade-offs & Evolution

1. **Signature change (`Self` → `Result<Self>`)**: Acceptable because `with_new_aggr_exprs` is explicitly marked `# Public Only for Internal Use` (internal to workspace crates such as `datafusion-physical-optimizer`), and returning `Result<Self>` makes schema incompatibilities fail fast rather than silently corrupting plans.
2. **`Arc::ptr_eq` vs. `PartialEq`**: Explicitly avoided `PartialEq` because `AggregateFunctionExpr::PartialEq` ignores `DISTINCT`, `IGNORE NULLS`, and `ORDER BY`.
3. **Preserving pushdown links for unchanged dynamic filters**: Always taking the freshly constructed `dynamic_filter` would mint a new `expression_id` and sever existing scan pushdown references; `matches_spec` preserves links when semantically identical while guaranteeing rebuilds on any kind/column change.
4. **Status**: Single prepared commit `f6a78a00` on local/fork branch `fix-aggregate-exec-builder-aggr-exprs` (2026-12-02), not yet opened as an upstream PR.

---

## 5. Reviewer Comments & Discussion

This change resides on an unsubmitted local/fork branch (`fix-aggregate-exec-builder-aggr-exprs`), so there are no upstream PR review comments yet.

---

## 6. Test Coverage & Verification

4 unit tests added in `datafusion/physical-plan/src/aggregates/mod.rs` (`+313` lines):

1. **`with_new_aggr_exprs_recomputes_required_input_ordering`**: Verifies transitioning `array_agg(b)` (unordered) → `array_agg(b ORDER BY b)` (ordered) → `array_agg(b)` (unordered) adds and then removes `required_input_ordering()`.
2. **`with_new_aggr_exprs_validates_output_schema`**: Verifies compatible renamed replacement (`max(b) AS other_name` for `min(b) AS agg_col`) succeeds and keeps the original output schema, while mismatches in data type (`Utf8` vs. `Int64`), nullability (`count` vs. `min`), field metadata (`{"k": "v"}`), and field count all return `Err`.
3. **`with_new_aggr_exprs_updates_dynamic_filter`**: Starting from `Partial` `min(a)`, verifies: freshly allocated `min(a)` preserves `expression_id`; `max(a)` rebuilds with `DynamicFilterAggregateType::Max`; `min(b)` rebuilds targeting column `b`; `sum(a)` drops `dynamic_filter` to `None`; switching back to `min(a)` creates a new dynamic filter.
4. **`with_new_aggr_exprs_short_circuits_by_pointer_not_partial_eq`**: Asserts `count(b) == count(DISTINCT b)` under `PartialEq` yet `with_new_aggr_exprs` applies `count_distinct_b` (`is_distinct() == true`); also verifies on a `TopKMinMax` aggregate (`try_optimize_topk`) that passing `Arc::clone(&min_b)` retains `limit_options()`, whereas passing a newly allocated `min_b_new` drops it.
