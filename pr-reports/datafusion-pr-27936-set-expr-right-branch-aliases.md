# PR #27936: `fix(expr): preserve unique right-branch aliases in set operations`

| Field | Value |
|---|---|
| **Repository** | `apache/datafusion` |
| **PR URL** | https://github.com/apache/datafusion/pull/27936 |
| **Branch** | `fix-set-expr-right-branch-aliases` → `main` |
| **Status** | OPEN (`@AdamGS` merged `main` into branch & reviewing; `Rust (fork)` & dev checks PASSED) |
| **Author** | `@warrenzhu25` (Warren Zhu) |
| **Linked Issues / PRs** | Closes [#27927](https://github.com/apache/datafusion/issues/27927); fixes regression from [#27473](https://github.com/apache/datafusion/pull/27473) (which closed [#10244](https://github.com/apache/datafusion/issues/10244)) |
| **Changed Files** | 2 files (`+153 / -9`): `datafusion/expr/src/logical_plan/builder.rs` (`+60 / -9`), `datafusion/sqllogictest/test_files/union.slt` (`+93 / -0`) |
| **Commits** | 1. `94e5ca4a` — `fix(expr): preserve unique right-branch aliases in set operations` (`@warrenzhu25`, 2026-12-01)<br>2. `cbfa5c69` — `Merge branch 'main' into fix-set-expr-right-branch-aliases` (`@AdamGS`, 2026-12-02) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

在 Apache DataFusion 的 `main` 分支（未发布版本，未进入 56.0.0 或 `branch-56`）上，PR **#27473**（由 `@AdamGS` 提交，修复 #10244）为了解决集合运算（`UNION` / `UNION ALL` / `INTERSECT` / `EXCEPT`）右分支出现重复输出列名的问题（例如 `SELECT 0 AS a, 0 AS b UNION ALL SELECT 1 AS x, 2 AS x`，或两个 `count(*)` 均被规划为 `count(1) AS "count(*)"`），在 `project_with_validation` 中**无条件地**将右分支中所有 `Expr::Alias` 重命名为左分支对应位置的字段名：

```rust
match expr {
    Expr::Column(_) => {}
    Expr::Alias(alias) => alias.name.clone_from(field.name()),
    _ => *expr = std::mem::take(expr).alias(field.name()),
}
```

`@adriangb` 在 **#27927** 中报告了这一改动引发的严重回归：在多列集合运算中（单列不受影响，因为 `datafusion/sql/src/set_expr.rs` 仅在列数 `> 1` 时向下传递左分支 schema），`select_to_plan` 会先调用 `self.project(...)`（内部调用 `project_with_validation`），然后再基于该投影结果构造 `alias_map` 和用于解析 `GROUP BY`、`HAVING`、`QUALIFY`、`DISTINCT ON` 的 schema。由于用户编写的别名在投影阶段就已经被覆盖为左分支的字段名，导致两类严重问题：

1. **查询直接报错**（`Schema error: No field named ...`）：
   ```sql
   CREATE TABLE t(b INT) AS VALUES (1), (2);
   SELECT 1 AS c1, 2 AS c2
   UNION ALL
   SELECT b AS m, count(*) FROM t GROUP BY m;
   -- Error: Schema error: No field named m. Valid fields are c1, c2, t.b.
   ```
   `UNION`、`INTERSECT`、`EXCEPT` 以及 `HAVING`、`QUALIFY`、`DISTINCT ON` 均出现相同报错。

2. **静默返回错误结果（Wrong Results）**：当左右分支存在**位置互换的同名别名**时：
   ```sql
   SELECT 1 AS p, 2 AS q
   UNION ALL
   SELECT count(*) AS q, sum(b) AS p FROM t HAVING p > 2;
   ```
   - 正确结果应返回 `(1, 2)` 和 `(2, 3)`（`sum(b) = 3 > 2`）。
   - 在 `main` 上，右分支的 `count(*) AS q` 被重命名为 `p`，`sum(b) AS p` 被重命名为 `q`，导致 `HAVING p > 2` 实际过滤了 `count(*) > 2`（即 `2 > 2` 为假），静默丢失了 `(2, 3)`！

---

## 2. 核心改动总览

本 PR 共修改 2 个文件（`+153 / -9`）：

1. **`datafusion/expr/src/logical_plan/builder.rs`（`+60 / -9`）**
   - 更新公开方法 `LogicalPlanBuilder::project_with_validation_and_schema` 的文档注释，明确说明仅对非 `Column` 表达式和**存在命名冲突的别名**进行重命名，而**唯一的别名会被保留**以供 `GROUP BY`、`HAVING`、`QUALIFY`、`DISTINCT ON`、`ORDER BY` 解析。
   - 重写 `project_with_validation` 中当 `schema` 为 `Some(schema)` 时的重命名逻辑：
     - 先统计所有投影表达式的输出名出现次数（`name_counts: HashMap<String, usize>`）。
     - 预先收集所有必须保留的名字集合（`reserved: HashSet<String>`），包括所有 `Expr::Column` 的列名和所有唯一的 `Expr::Alias` 名称。
     - 引入 `next_unique_name` 闭包，在需要重命名时优先使用左分支 `field.name()`，若与 `reserved` 冲突则回退为 `{base}_{idx}` 并追加 `_` 直到无冲突，同时将新名字加入 `reserved`。
     - 仅在 `Expr::Alias` 发生重复（`count > 1`）时重命名，保留唯一用户别名；对非 `Column`/非 `Alias` 表达式在左分支字段名未被占用或当前表达式名重复时进行重命名，否则保留其原名并登记进 `reserved`。
2. **`datafusion/sqllogictest/test_files/union.slt`（`+93 / -0`）**
   - 新增完整的 SQL Logic Tests，覆盖 `UNION ALL`/`UNION`/`INTERSECT`/`EXCEPT` + `GROUP BY`、互换别名的 `HAVING`、`QUALIFY`、`DISTINCT ON`（含带括号 `ORDER BY` 变体），以及保留别名与左分支其他位置字段名冲突的边界场景。

---

## 3. 解决方案与实现细节

### 3.1 修改前 vs. 修改后行为对比

| 表达式类型 | 修改前（#27473） | 修改后（#27936） |
|---|---|---|
| `Expr::Column(c)` | 不修改 | 不修改，且名称预先加入 `reserved` |
| 唯一的 `Expr::Alias(a)`（`name_counts[a.name] == 1`） | 强制改名为 `field.name()`（破坏下游引用） | **保留原别名**，且名称预先加入 `reserved` |
| 重复的 `Expr::Alias(a)`（`name_counts[a.name] > 1`） | 改名为 `field.name()`（可能与同分支其他保留别名冲突） | 使用 `next_unique_name(field.name(), i, &mut reserved)` 分配无冲突名 |
| 其他表达式（字面量、函数调用等） | 强制加别名 `field.name()`（可能与保留别名冲突） | 若 `!reserved.contains(field.name()) \|\| is_dup`，用 `next_unique_name` 重命名；否则保留原名并登记进 `reserved` |

### 3.2 `project_with_validation` 核心算法（`datafusion/expr/src/logical_plan/builder.rs`）

1. **输出名提取与计数**：
   ```rust
   let output_name = |expr: &Expr| match expr {
       Expr::Column(c) => c.name.clone(),
       Expr::Alias(a) => a.name.clone(),
       _ => expr.schema_name().to_string(),
   };
   let mut name_counts: HashMap<String, usize> =
       HashMap::with_capacity(projected_expr.len());
   for expr in &projected_expr {
       *name_counts.entry(output_name(expr)).or_default() += 1;
   }
   ```
   这里统一通过 `output_name` 提取 `Column`、`Alias` 与一般表达式的 schema 名称，既能识别 `1 AS x, 2 AS x` 这类显式重复别名，也能识别 `count(*), count(*)`（被展开为两个 `Alias("count(*)")`）或 `20, 20` 这类未别名重复表达式。

2. **构建保留名集合 `reserved`**：
   ```rust
   let mut reserved: HashSet<String> = projected_expr
       .iter()
       .filter_map(|expr| match expr {
           Expr::Column(c) => Some(c.name.clone()),
           Expr::Alias(a) if name_counts.get(&a.name).copied().unwrap_or(0) == 1 => {
               Some(a.name.clone())
           }
           _ => None,
       })
       .collect();
   ```
   **预先收集**非常关键：假设左分支为 `(a, b, c)`，右分支为 `SELECT 10 AS x, 20 AS x, b AS a FROM t GROUP BY a`。第 0 列的 `10 AS x` 冲突需要重命名，如果直接采用左分支第 0 列名 `a`，就会与第 2 列保留的唯一别名 `b AS a` 发生二次冲突（secondary collision）！因为 `reserved` 已提前包含 `"a"`，重命名第 0 列时会检测到冲突并生成 `"a_0"`，从而既保留了 `GROUP BY a`，又避免了 `Duplicate unqualified field name "a"` 错误。

3. **无冲突命名生成器 `next_unique_name`**：
   ```rust
   let next_unique_name =
       |base: &str, idx: usize, reserved: &mut HashSet<String>| {
           let candidate = if !reserved.contains(base) {
               base.to_string()
           } else {
               let mut name = format!("{base}_{idx}");
               while reserved.contains(&name) {
                   name.push('_');
               }
               name
           };
           reserved.insert(candidate.clone());
           candidate
       };
   ```
   - 当左分支字段名未被占用时，直接使用 `base`（与原有计划输出和 SQL integration 快照保持 100% 兼容）。
   - 当 `base` 已被其他列或唯一别名占用时，生成 `{base}_{idx}`，若仍冲突则持续追加 `_` 直到唯一，随后插入 `reserved`。

4. **逐列处理与未别名表达式边界**：
   对于非 `Column`、非 `Alias` 的普通表达式（如 `SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS b, 20, 20` 中的第 1、2 列 `20`）：
   - `current = output_name(expr)`，检查 `is_dup = name_counts[current] > 1`。
   - 如果 `!reserved.contains(field.name()) || is_dup`：说明要么可以直接安全采用左分支字段名，要么当前表达式存在重名必须消歧，因此调用 `next_unique_name(field.name(), i, &mut reserved)` 进行重命名（例如第 1 列 `20` 因 `b` 被第 0 列 `10 AS b` 占用而得名 `b_1`，第 2 列 `20` 得名 `c`）。
   - 否则（左分支字段名被占用，且当前表达式本身在右分支中是唯一的）：不强行改名，仅 `reserved.insert(current)` 登记占用即可。

---

## 4. 遇到的问题、权衡与演进过程

### 4.1 两种修复思路的权衡

在 Issue #27927 中，`@adriangb` 曾提出过一种未经验证的思路：
> "One idea, which I have not tested: resolve the clauses against the original aliases, and do the rename only on the final projection of the branch."

作者在本 PR 中选择了在 `project_with_validation` 内**精准保留唯一别名、仅对冲突名消歧**的方案，原因与优势如下：
1. **避免延迟到最终投影前就发生重复字段错误**：在 `select_to_plan` 中，中间的 `Projection` 节点本身要求 `DFSchema` 内不能有重复字段名。如果不在 `project_with_validation` 阶段消歧（例如 `SELECT 1 AS x, 2 AS x` 或两个 `count(*)`），构建中间 `LogicalPlan::Projection` 时就会立刻失败，根本走不到“最终投影”。
2. **保持现有逻辑计划快照稳定**：当不存在冲突时，非 `Column`/非 `Alias` 表达式依然沿用左分支字段名，因此 `datafusion-sql` 中全部 10 个 `union` integration snapshot 测试无需修改即 100% 通过。
3. **防止二次命名冲突**：单纯跳过唯一 `Expr::Alias` 还不够——当右分支把左分支第 1 列的列名用作第 0 列的唯一别名（如 `SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS b, 20, 20` 或 `SELECT 10 AS x, 20 AS x, b AS a FROM t GROUP BY a`），直接按位置借用左分支列名会导致新的重复字段名错误。`reserved` 集合 + `next_unique_name` 完整闭环了这一边界。

### 4.2 提交演进

1. `94e5ca4a`（`@warrenzhu25`）：提交核心修复逻辑与 `union.slt` 全部新增测试用例。
2. `cbfa5c69`（`@AdamGS`）：将最新 `main` 合并进 PR 分支以触发完整 CI 检查并开始 Review。

---

## 5. Review 评论与社区讨论

- **Issue #27927**（`@adriangb`）：通过三个精确的 commit（#27473 的父提交 `1841fb6e`、合并提交 `e2dc8b04`、当前 `main` `4b9d3544`）定位了回归来源，不仅复现了 `GROUP BY` 报错，还敏锐地发现了互换别名时 `HAVING` 静默返回错误结果的严重 Bug，并验证了 `UNION`、`INTERSECT`、`EXCEPT`、`QUALIFY`、`DISTINCT ON` 以及单列豁免的条件，同时 `@AdamGS` 协助排查。
- **PR #27936 Issue Comment**（`@AdamGS`，2026-12-02）：
  > "Thanks @warrenzhu25! I'll take a look."
  随后 `@AdamGS` 亲自将 `main` 合并到了 PR 分支（`cbfa5c69`）以运行 CI。目前 PR 尚无 inline code review comments。

---

## 6. 测试覆盖与性能验证

### 6.1 新增 SQL Logic Tests（`datafusion/sqllogictest/test_files/union.slt`）

基于测试表 `CREATE TABLE set_alias_t(b INT) AS VALUES (1), (2)`，新增 9 组查询覆盖所有回归与边界场景：
1. `UNION ALL` + 右分支别名 `GROUP BY m`（原 #27927 复现用例）。
2. `UNION` + 右分支别名 `GROUP BY m`。
3. `INTERSECT` + 右分支别名 `GROUP BY m`。
4. `EXCEPT` + 右分支别名 `GROUP BY m`。
5. **互换别名 `HAVING`**：`SELECT 1 AS p, 2 AS q UNION ALL SELECT count(*) AS q, sum(b) AS p FROM set_alias_t HAVING p > 2`，验证返回 `(1, 2)` 和 `(2, 3)` 而非静默过滤掉 `(2, 3)`。
6. **`QUALIFY` 引用右分支窗口别名**：`SELECT b AS m, row_number() OVER (ORDER BY b) AS rn FROM set_alias_t QUALIFY rn > 1`。
7. **`DISTINCT ON` 引用右分支别名**（含直接形式与带括号 `ORDER BY m` 形式）。
8. **二次冲突边界 1（唯一别名 + 重复字面量）**：`SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS b, 20, 20`。
9. **二次冲突边界 2（重复别名 + 唯一别名 `GROUP BY a` 与左分支第 0 列同名）**：`SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS x, 20 AS x, b AS a FROM set_alias_t GROUP BY a`。

### 6.2 本地与 CI 验证结果

- `cargo test --test sqllogictests -- union`：通过。
- `cargo test -p datafusion-sql --test sql_integration union`：10/10 通过，既有计划快照无变化。
- `cargo test -p datafusion-expr --lib logical_plan::builder`：30/30 通过。
- `cargo fmt --all` & `cargo clippy -p datafusion-expr -p datafusion-sql --all-targets -- -D warnings`：通过。
- CI：`Rust (fork)`、`Check cargo fmt`、`Check semver`、`CodeQL`、`Detect Unused Dependencies`、`Spell Check with Typos` 等全部 PASSED。

---

# English Report

## 1. Background & Problem Statement

On Apache DataFusion's `main` branch (unreleased; not in 56.0.0 or `branch-56`), PR **#27473** (by `@AdamGS`, closing #10244) fixed duplicate field name errors in the right branch of set operations (e.g., `SELECT 0 AS a, 0 AS b UNION ALL SELECT 1 AS x, 2 AS x` or repeated `count(*)` planned as `count(1) AS "count(*)"`) by unconditionally renaming every `Expr::Alias` in `project_with_validation` to the corresponding field name from the left branch's schema:

```rust
match expr {
    Expr::Column(_) => {}
    Expr::Alias(alias) => alias.name.clone_from(field.name()),
    _ => *expr = std::mem::take(expr).alias(field.name()),
}
```

In **#27927**, `@adriangb` reported a severe regression introduced by #27473. Because `select_to_plan` invokes `self.project(...)` (which calls `project_with_validation`) **before** constructing `alias_map` and the schema used to resolve `GROUP BY`, `HAVING`, `QUALIFY`, and `DISTINCT ON`, overwriting unique user aliases in multi-column set operations (single-column set operations are unaffected because `datafusion/sql/src/set_expr.rs` only passes the left schema when there is more than one column) caused two classes of failures:

1. **Query errors (`No field named ...`)**:
   ```sql
   CREATE TABLE t(b INT) AS VALUES (1), (2);
   SELECT 1 AS c1, 2 AS c2
   UNION ALL
   SELECT b AS m, count(*) FROM t GROUP BY m;
   -- Error: Schema error: No field named m. Valid fields are c1, c2, t.b.
   ```
   This affected `UNION ALL`, `UNION`, `INTERSECT`, and `EXCEPT` across `GROUP BY`, `HAVING`, `QUALIFY`, and `DISTINCT ON`.

2. **Silent wrong results**: When alias names are swapped between branches:
   ```sql
   SELECT 1 AS p, 2 AS q
   UNION ALL
   SELECT count(*) AS q, sum(b) AS p FROM t HAVING p > 2;
   ```
   - Expected result: `(1, 2)` and `(2, 3)` (`sum(b) = 3 > 2`).
   - Actual on `main`: `count(*) AS q` was renamed to `p` and `sum(b) AS p` to `q`, causing `HAVING p > 2` to filter on `count(*) > 2` (`2 > 2` = false) and silently drop `(2, 3)`.

---

## 2. Overview of Key Changes

This PR modifies 2 files (`+153 / -9`):

1. **`datafusion/expr/src/logical_plan/builder.rs` (`+60 / -9`)**
   - Updated the rustdoc on `LogicalPlanBuilder::project_with_validation_and_schema` to document that unique aliases are preserved for downstream clauses (`GROUP BY`, `HAVING`, `QUALIFY`, `DISTINCT ON`, `ORDER BY`), while only non-`Column` expressions and colliding aliases are renamed.
   - Reworked the `if let Some(schema) = &schema` renaming block in `project_with_validation`:
     - Pre-counts output names across `projected_expr` in `name_counts: HashMap<String, usize>`.
     - Pre-populates `reserved: HashSet<String>` with all `Expr::Column` names and all unique `Expr::Alias` names (`count == 1`).
     - Adds a `next_unique_name` helper that prefers the left schema's `field.name()` when unreserved, falling back to `{base}_{idx}` (with trailing `_` until unique) and recording the chosen name in `reserved`.
     - Renames `Expr::Alias` only when its name collides (`count > 1`); renames non-`Column`/non-`Alias` expressions when `field.name()` is unreserved or their own output name collides, otherwise keeping their original name and reserving it.
2. **`datafusion/sqllogictest/test_files/union.slt` (`+93 / -0`)**
   - Added 9 SQL logic test queries covering `UNION ALL`/`UNION`/`INTERSECT`/`EXCEPT` with `GROUP BY`, swapped-alias `HAVING`, `QUALIFY`, `DISTINCT ON` (plain and parenthesized with `ORDER BY`), and secondary-collision edge cases.

---

## 3. Solution Design & Implementation Details

### 3.1 Before vs. After Behavior

| Expression kind | Before (#27473) | After (#27936) |
|---|---|---|
| `Expr::Column(c)` | Unchanged | Unchanged; pre-added to `reserved` |
| Unique `Expr::Alias(a)` (`count == 1`) | Renamed to `field.name()` (breaks downstream clauses) | **Preserved**; pre-added to `reserved` |
| Colliding `Expr::Alias(a)` (`count > 1`) | Renamed to `field.name()` (can collide with preserved alias) | Renamed via `next_unique_name(field.name(), i, &mut reserved)` |
| Other expressions | Always aliased to `field.name()` (can collide with preserved alias) | Renamed via `next_unique_name` if `!reserved.contains(field.name()) \|\| is_dup`; else kept and inserted into `reserved` |

### 3.2 Algorithm in `project_with_validation` (`datafusion/expr/src/logical_plan/builder.rs`)

1. **Count output names**:
   A closure `output_name(expr)` extracts `c.name` for `Expr::Column`, `a.name` for `Expr::Alias`, and `expr.schema_name().to_string()` for other expressions. All projected expressions are tallied into `name_counts: HashMap<String, usize>`, catching both explicit duplicate aliases (`1 AS x, 2 AS x`) and duplicate implicit names (`count(*), count(*)` or `20, 20`).
2. **Pre-reserve preserved names**:
   Before mutating any expression, `reserved: HashSet<String>` collects every `Expr::Column` name and every `Expr::Alias` name with `name_counts[name] == 1`. Pre-populating `reserved` prevents secondary collisions where renaming an earlier colliding expression to the left branch's `field.name()` would clash with a later unique alias that happens to share that name (e.g., `SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS x, 20 AS x, b AS a FROM t GROUP BY a`).
3. **Collision-free name allocation (`next_unique_name`)**:
   Prefers `base` (`field.name()`) if not in `reserved`; otherwise tries `format!("{base}_{idx}")` and appends `'_'` while still present in `reserved`, then inserts the result into `reserved`.
4. **Per-column pass**:
   - `Expr::Column(_)`: no-op.
   - `Expr::Alias(alias)`: renamed only if `name_counts[alias.name] > 1`.
   - Other `_`: if `!reserved.contains(field.name()) || is_dup`, wrapped with `.alias(next_unique_name(...))`; otherwise its original `current` name is kept and inserted into `reserved`.

---

## 4. Challenges, Trade-offs & Evolution

### 4.1 Design Trade-offs

In #27927, `@adriangb` suggested an untested alternative: resolving `GROUP BY`/`HAVING` against original aliases and deferring renaming to the final projection of the branch. PR #27936 instead disambiguates in `project_with_validation` while preserving unique aliases because:
1. **Intermediate `LogicalPlan::Projection` requires unique schema names**: Duplicate names such as `1 AS x, 2 AS x` or repeated `count(*)` must be disambiguated before building the intermediate projection, otherwise `DFSchema` validation fails before reaching any final projection.
2. **Backward-compatible plan snapshots**: Non-`Column`/non-`Alias` expressions still take the left branch's field name whenever it does not collide, keeping all 10 existing `datafusion-sql` union integration plan snapshots completely unchanged.
3. **Secondary collision prevention**: Simply skipping unique aliases is insufficient when a unique right-branch alias matches a left-branch field name at a different position alongside duplicate aliases or unaliased expressions. The `reserved` set + `next_unique_name` fallback handles this cleanly without introducing duplicate field errors.

### 4.2 Commit History

1. `94e5ca4a` (`@warrenzhu25`): Core fix in `builder.rs` and new tests in `union.slt`.
2. `cbfa5c69` (`@AdamGS`): Merged `main` into `fix-set-expr-right-branch-aliases` to trigger CI and review.

---

## 5. Reviewer Comments & Discussion

- **Issue #27927 (`@adriangb`)**: Bisected the regression across three commits (`1841fb6e`, `e2dc8b04`, `4b9d3544`), uncovered both the `No field named` error and the silent wrong-result bug with swapped aliases in `HAVING`, verified impact across `UNION`/`INTERSECT`/`EXCEPT`/`QUALIFY`/`DISTINCT ON`, and pinged `@AdamGS`.
- **PR #27936 Comment (`@AdamGS`, 2026-12-02)**:
  > "Thanks @warrenzhu25! I'll take a look."
  Followed immediately by merging `main` into the PR branch (`cbfa5c69`). No inline review comments have been posted yet.

---

## 6. Test Coverage & Verification

### 6.1 Added SQL Logic Tests (`datafusion/sqllogictest/test_files/union.slt`)

Using `CREATE TABLE set_alias_t(b INT) AS VALUES (1), (2)`:
1. `UNION ALL` with right-branch alias in `GROUP BY m` (original #27927 repro).
2. `UNION` with right-branch alias in `GROUP BY m`.
3. `INTERSECT` with right-branch alias in `GROUP BY m`.
4. `EXCEPT` with right-branch alias in `GROUP BY m`.
5. Swapped aliases between branches with `HAVING p > 2` (`SELECT 1 AS p, 2 AS q UNION ALL SELECT count(*) AS q, sum(b) AS p FROM set_alias_t HAVING p > 2`), asserting `(1, 2)` and `(2, 3)`.
6. `QUALIFY rn > 1` referencing a right-branch window function alias.
7. `DISTINCT ON (m)` referencing a right-branch alias, both unparenthesized and parenthesized with `ORDER BY m`.
8. Secondary collision case 1: `SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS b, 20, 20`.
9. Secondary collision case 2: `SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS x, 20 AS x, b AS a FROM set_alias_t GROUP BY a`.

### 6.2 Verification Results

- `cargo test --test sqllogictests -- union`: passed.
- `cargo test -p datafusion-sql --test sql_integration union`: 10/10 passed, existing snapshots unchanged.
- `cargo test -p datafusion-expr --lib logical_plan::builder`: 30/30 passed.
- `cargo fmt --all` and `cargo clippy -p datafusion-expr -p datafusion-sql --all-targets -- -D warnings`: passed.
- CI checks (`Rust (fork)`, `Check cargo fmt`, `Check semver`, `CodeQL`, `Detect Unused Dependencies`, `Spell Check with Typos`, etc.): all PASSED.
