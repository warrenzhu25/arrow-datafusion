# [Draft] perf(pruning): prune through casts from binary to string types

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion` |
| **Branch** | `perf-prune-binary-to-string-cast` (Local / Fork draft, not yet submitted upstream) |
| **Status** | Prepared Draft (1 local commit, unsubmitted) |
| **Linked Issues** | None explicitly referenced (related to `binary_as_string` / Parquet pruning path) |
| **Changed Files & Diff Stats** | 2 files changed, +162 / -8 lines |
| **Commits** | 1. `ba6b42b350` — `perf(pruning): prune through casts from binary to string types` (2026-10-20 15:42:38 UTC) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

在 DataFusion 中，当用户对 Parquet 的二进制列（`Binary`、`LargeBinary`、`BinaryView`）执行字符串谓词时——例如 `binary_col LIKE 'b%'` 或显式 `CAST(binary_col AS Utf8View) = 'M'`——优化器会生成形如 `CAST(binary_col AS Utf8View) LIKE 'b%'` 的过滤表达式。

然而，在本次改动之前，`datafusion-pruning` 中的 `verify_support_type_for_prune(from_type, to_type)` 使用了如下判断：

```rust
if from_type.is_string() == to_type.is_string() {
    Ok(())
} else {
    plan_err!("...")
}
```

由于 `Binary`/`LargeBinary`/`BinaryView` 的 `is_string()` 为 `false`，而 `Utf8`/`LargeUtf8`/`Utf8View` 的 `is_string()` 为 `true`，**从二进制类型到字符串类型的 `CAST` 会直接被剪枝器拒绝**，导致 Parquet row group / page 级别的统计信息（min/max）完全无法用于剪枝，只能全量扫描。

从数学性质上看，Arrow/Parquet 中的二进制类型与 UTF-8 字符串类型**均按无符号字节序（byte-wise lexicographical order）排序**，因此它们之间的类型转换严格保序（order-preserving），完全满足基于 min/max 统计信息进行区间剪枝的前提条件。

但同时存在一个关键安全隐患：Parquet 文件中二进制列的 min/max 统计信息**未必是合法的 UTF-8**（例如列本身包含任意二进制字节，或 Parquet writer 在截断统计边界时切在了多字节 UTF-8 字符中间）。如果直接对统计信息列使用 `CastExpr`，遇到非法 UTF-8 边界会导致整个查询在剪枝阶段报错失败。

## 2. 核心改动总览

本次改动仅涉及 **2 个文件**（+162 / -8 行），设计非常克制且聚焦：

| 文件路径 | 核心改动 |
| --- | --- |
| `datafusion/pruning/src/pruning_predicate.rs` | 1. 新增辅助函数 `is_binary_or_string(data_type)`；<br>2. 在 `verify_support_type_for_prune` 中放行 binary <-> string 的保序转换；<br>3. 在 `rewrite_expr_to_prunable` 中，当 `from_type` 为 binary 且目标为 string 时，将统计信息表达式包装为 `TryCastExpr`（而非 `CastExpr`），非法 UTF-8 边界转为 `NULL` 以保守保留容器；<br>4. 在 `PruningExpressionBuilder` 中记录 `column_expr_type: DataType`，并修复 `build_like_match` 使用 `column_expr_type` 而非底层 `field.data_type()` 构造 `LIKE` 边界字面量；<br>5. 新增单元测试 `binary_setup`、`prune_binary_cast_to_string`、`row_group_predicate_cast_binary_string` |
| `datafusion/sqllogictest/test_files/parquet.slt` | 新增 `EXPLAIN` 与查询结果测试，验证 `WHERE binary_col LIKE 'b%'` 在 `DataSourceExec` 上生成带 `TRY_CAST(binary_col_min@0 AS Utf8View) <= c AND b <= TRY_CAST(binary_col_max@1 AS Utf8View)` 的 `pruning_predicate` |

## 3. 解决方案与实现细节

### 3.1 允许 Binary 与 String 之间的保序剪枝

新增 `is_binary_or_string`：
```rust
fn is_binary_or_string(data_type: &DataType) -> bool {
    data_type.is_string()
        || matches!(
            data_type,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
}
```
在 `verify_support_type_for_prune(from_type, to_type)` 中将条件更新为：
```rust
if from_type.is_string() == to_type.is_string()
    || (is_binary_or_string(from_type) && is_binary_or_string(to_type))
{
    Ok(())
}
```
这样既保留了原有“拒绝字符串与数值/时间戳之间互转剪枝”的保护，又放行了 `Binary`/`LargeBinary`/`BinaryView` 与 `Utf8`/`LargeUtf8`/`Utf8View` 之间的转换。

### 3.2 对统计信息使用 `TryCastExpr` 防御非法 UTF-8 边界

在 `rewrite_expr_to_prunable` 处理 `CastExpr` 时：
- **改动前**：无条件构造 `phys_expr::CastExpr::new_with_target_field(left, Arc::clone(cast.target_field()), None)`。
- **改动后**：检查 `from_type = left.data_type(schema)?`：
  ```rust
  let left: PhysicalExprRef = if !from_type.is_string()
      && is_binary_or_string(&from_type)
      && cast.cast_type().is_string()
  {
      // Binary min/max statistics need not be valid UTF-8 (for example
      // when truncated), so cast them without failing: an invalid bound
      // becomes NULL, which keeps the container.
      Arc::new(phys_expr::TryCastExpr::new(left, cast.cast_type().clone()))
  } else {
      Arc::new(phys_expr::CastExpr::new_with_target_field(
          left,
          Arc::clone(cast.target_field()),
          None,
      ))
  };
  ```
- **正确性保证**：当某个 row group 的 `min` 或 `max` 统计值包含非法 UTF-8 字节（例如 `b"A\xff"`）时，`TRY_CAST` 求值结果为 `NULL`。DataFusion 的 `PruningPredicate` 求值语义将 `NULL` 视为“未知（unknown）”，因此会**保守保留该 row group**，既不会误剪枝，也不会在剪枝阶段抛出 UTF-8 解码错误。

### 3.3 修复 `LIKE` 前缀剪枝的目标类型推导（`PruningExpressionBuilder` & `build_like_match`）

这是一个很容易遗漏的耦合点：
- 在 `build_like_match` 中，前缀匹配（如 `LIKE 'b%'`）会合成上界和下界标量（`'b'` 与 `'c'`），需要与左侧统计表达式的类型一致。
- **改动前**：`build_like_match` 取的是 `let target_type = expr_builder.field.data_type();`，即表 schema 中原始列的类型（`Binary`）。当原始列被 `CAST(binary_col AS Utf8View)` 包裹时，左侧统计表达式类型为 `Utf8View`，而合成的边界若使用 `Binary` 类型，会导致比较表达式类型不匹配。
- **改动后**：
  1. 在 `PruningExpressionBuilder` 结构体中新增字段 `column_expr_type: DataType`，在 `try_new` 中通过 `column_expr.data_type(schema)?` 计算；
  2. `build_like_match` 改为使用 `let target_type = &expr_builder.column_expr_type.clone();`，确保合成的字符串边界类型（如 `Utf8View`）与 cast 后的统计表达式类型完全匹配。

最终 `WHERE binary_col LIKE 'b%'` 生成的 `pruning_predicate` 为：
```text
binary_col_null_count@2 != row_count@3 AND TRY_CAST(binary_col_min@0 AS Utf8View) <= c AND b <= TRY_CAST(binary_col_max@1 AS Utf8View)
```

## 4. 遇到的问题、权衡与演进过程

1. **为什么使用 `TryCastExpr` 而不是在二进制空间反向转换字面量？**
   - 直接在统计列上包装 `TryCastExpr` 复用了现有的 `CastExpr` 剪枝重写框架，改动极小，同时自动支持 `=`、`>`、`<`、`LIKE` 等所有比较和模式匹配谓词。
   - 使用 `TRY_CAST` 而非 `CAST` 是关键权衡：Parquet 规范允许 writer 对 `BYTE_ARRAY` 统计值做截断，可能产生非法 UTF-8；退化为 `NULL`（不剪枝）保证了 100% 安全性（soundness），仅对合法 UTF-8 的常见统计值发挥剪枝加速。
2. **仅覆盖可变长二进制类型**：`is_binary_or_string` 匹配 `Binary`、`LargeBinary`、`BinaryView`，未包含 `FixedSizeBinary`（`FixedSizeBinary` 通常用于 UUID/哈希等定长二进制数据，且标准 Arrow cast 到字符串的行为需单独考量）。
3. **与 `binary_as_string` 修复的潜在协同**：若后续将 `binary_as_string` 改为“先读为 binary 再 cast 为 string”（如 `#25509` 草稿分支所示），本 PR 的改动正好能保住这些场景下的 Parquet row group 统计剪枝能力，避免性能回退。

## 5. Review 评论与社区讨论

本分支（`perf-prune-binary-to-string-cast`）目前为本地/Fork 草稿分支，**尚未向上游提交 PR**，因此暂无社区 Review 评论。

## 6. 测试覆盖与性能验证

### 单元测试（`datafusion/pruning/src/pruning_predicate.rs`）
- **`binary_setup(data_type)`**：构造 4 个容器的统计信息：
  1. `[b"A", b"L"]`
  2. `[b"N", b"Z"]`
  3. `[None, None]`（未知统计）
  4. `[b"A\xff", b"B\xff"]`（非法 UTF-8 截断统计）
- **`prune_binary_cast_to_string`**：遍历 `DataType::Binary`、`DataType::LargeBinary`、`DataType::BinaryView` 三种源类型，分别验证：
  - `CAST(b1 AS Utf8View) = 'M'` -> `[false, false, true, true]`（前两个剪枝，NULL 和非法 UTF-8 保守保留）
  - `CAST(b1 AS Utf8View) > 'M'` -> `[false, true, true, true]`
  - `CAST(b1 AS Utf8View) LIKE 'P%'` -> `[false, true, true, true]`
  - `CAST(b1 AS Utf8) = 'M'` -> `[false, false, true, true]`
- **`row_group_predicate_cast_binary_string`**：断言 `CAST(c1 AS Utf8View) = '1'` 生成的剪枝表达式精确等于：
  `"c1_null_count@2 != row_count@3 AND TRY_CAST(c1_min@0 AS Utf8View) <= 1 AND 1 <= TRY_CAST(c1_max@1 AS Utf8View)"`。

### 端到端集成测试（`datafusion/sqllogictest/test_files/parquet.slt`）
- 对 `binary_as_string_default` 外部 Parquet 表执行 `EXPLAIN SELECT binary_col FROM binary_as_string_default WHERE binary_col LIKE 'b%'`，验证物理计划中的 `DataSourceExec` 包含预期的 `pruning_predicate`，并验证实际查询结果返回 `626262`。

---

# English Report

## 1. Background & Problem Statement

In DataFusion, filtering a Parquet binary column (`Binary`, `LargeBinary`, `BinaryView`) with a string predicate—such as `binary_col LIKE 'b%'` or `CAST(binary_col AS Utf8View) = 'M'`—produces a filter expression like `CAST(binary_col AS Utf8View) LIKE 'b%'`.

Previously, `verify_support_type_for_prune(from_type, to_type)` in `datafusion-pruning` checked:

```rust
if from_type.is_string() == to_type.is_string() {
    Ok(())
} else {
    plan_err!("...")
}
```

Because `is_string()` is `false` for binary types and `true` for string types, **any cast from a binary column to a string type was rejected by the pruning predicate builder**, completely disabling Parquet row-group / page min-max statistics pruning.

Both binary and UTF-8 string types in Arrow/Parquet use unsigned byte-wise lexicographical ordering, so casting between them is strictly order-preserving and valid for min/max pruning. However, Parquet binary column statistics are **not guaranteed to be valid UTF-8** (e.g., arbitrary bytes or truncated min/max bounds). Applying a fallible `CastExpr` directly to statistics would error during pruning if a container's bound is invalid UTF-8.

## 2. Overview of Key Changes

Only **2 files** are modified (+162 / -8 lines):

| File Path | Summary of Changes |
| --- | --- |
| `datafusion/pruning/src/pruning_predicate.rs` | 1. Added `is_binary_or_string(data_type)`;<br>2. Updated `verify_support_type_for_prune` to allow order-preserving binary <-> string casts;<br>3. Updated `rewrite_expr_to_prunable` to wrap binary-to-string statistics casts in `TryCastExpr` instead of `CastExpr` so invalid UTF-8 bounds evaluate to `NULL` and conservatively keep the container;<br>4. Added `column_expr_type: DataType` to `PruningExpressionBuilder` and updated `build_like_match` to synthesize bounds using `column_expr_type` rather than `field.data_type()`;<br>5. Added unit tests `binary_setup`, `prune_binary_cast_to_string`, and `row_group_predicate_cast_binary_string` |
| `datafusion/sqllogictest/test_files/parquet.slt` | Added `EXPLAIN` and execution tests verifying `WHERE binary_col LIKE 'b%'` generates `pruning_predicate` with `TRY_CAST` bounds on `DataSourceExec` |

## 3. Solution Design & Implementation Details

### 3.1 Order-Preserving Type Check

Added `is_binary_or_string`:
```rust
fn is_binary_or_string(data_type: &DataType) -> bool {
    data_type.is_string()
        || matches!(
            data_type,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
}
```
And relaxed `verify_support_type_for_prune`:
```rust
if from_type.is_string() == to_type.is_string()
    || (is_binary_or_string(from_type) && is_binary_or_string(to_type))
{
    Ok(())
}
```
This preserves the prohibition on non-order-preserving casts (e.g., string <-> numeric/timestamp) while enabling binary <-> string pruning.

### 3.2 Safe Statistics Casting via `TryCastExpr`

In `rewrite_expr_to_prunable`, when rewriting a `CastExpr`:
- **Before**: Always constructed `phys_expr::CastExpr::new_with_target_field(left, Arc::clone(cast.target_field()), None)`.
- **After**: Inspects `from_type = left.data_type(schema)?`. When `!from_type.is_string() && is_binary_or_string(&from_type) && cast.cast_type().is_string()`, it constructs `phys_expr::TryCastExpr::new(left, cast.cast_type().clone())`.
- **Soundness**: Any invalid UTF-8 statistic bound (such as `b"A\xff"`) evaluates to `NULL`, which `PruningPredicate` treats as unknown and therefore **retains** the container without failing the query.

### 3.3 Fixing `LIKE` Bound Synthesis Type (`PruningExpressionBuilder` & `build_like_match`)

- **Before**: `build_like_match` used `expr_builder.field.data_type()` (the underlying `Binary` column type) to type the synthesized prefix bounds (e.g., `'b'` and `'c'` for `LIKE 'b%'`), which mismatched the cast statistics expression type (`Utf8View`).
- **After**: `PruningExpressionBuilder` caches `column_expr_type = column_expr.data_type(schema)?` and `build_like_match` uses `&expr_builder.column_expr_type.clone()`, producing properly typed bounds:
  ```text
  binary_col_null_count@2 != row_count@3 AND TRY_CAST(binary_col_min@0 AS Utf8View) <= c AND b <= TRY_CAST(binary_col_max@1 AS Utf8View)
  ```

## 4. Challenges, Trade-offs & Evolution

1. **`TryCastExpr` on statistics vs. inverse-casting literals**: Wrapping statistics with `TryCastExpr` integrates cleanly into the existing `CastExpr` rewriting pipeline and automatically covers `=`, `>`, `<`, and `LIKE`. Using `TRY_CAST` guarantees soundness on arbitrary or truncated Parquet binary statistics without sacrificing pruning on valid UTF-8 data.
2. **Scope of binary types**: Targets variable-length binary types (`Binary`, `LargeBinary`, `BinaryView`), excluding `FixedSizeBinary`.
3. **Synergy with `#25509`**: If `binary_as_string` is changed to read Parquet columns as binary and cast to string afterward (as explored in the `#25509` draft), this pruning enhancement ensures Parquet row-group pruning continues to work through the inserted cast without regression.

## 5. Reviewer Comments & Discussion

This branch (`perf-prune-binary-to-string-cast`) is a prepared local/fork draft and has **not yet been submitted as an upstream PR**, so there are no community review comments yet.

## 6. Test Coverage & Verification

### Unit Tests (`datafusion/pruning/src/pruning_predicate.rs`)
- **`binary_setup`**: Creates 4-container test statistics: `[b"A", b"L"]`, `[b"N", b"Z"]`, `[None, None]`, and invalid UTF-8 `[b"A\xff", b"B\xff"]`.
- **`prune_binary_cast_to_string`**: Parameterized over `Binary`, `LargeBinary`, and `BinaryView`; verifies `CAST(b1 AS Utf8View) = 'M'` (`[false, false, true, true]`), `> 'M'` (`[false, true, true, true]`), `LIKE 'P%'` (`[false, true, true, true]`), and `CAST(b1 AS Utf8) = 'M'` (`[false, false, true, true]`).
- **`row_group_predicate_cast_binary_string`**: Asserts exact generated predicate string:
  `"c1_null_count@2 != row_count@3 AND TRY_CAST(c1_min@0 AS Utf8View) <= 1 AND 1 <= TRY_CAST(c1_max@1 AS Utf8View)"`.

### End-to-End SLT Test (`datafusion/sqllogictest/test_files/parquet.slt`)
- Runs `EXPLAIN SELECT binary_col FROM binary_as_string_default WHERE binary_col LIKE 'b%'` to verify `DataSourceExec` emits the `TRY_CAST`-based `pruning_predicate`, followed by executing the query and asserting the result `626262`.
