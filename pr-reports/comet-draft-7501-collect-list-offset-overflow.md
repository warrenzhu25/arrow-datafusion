# Apache DataFusion Comet (Prepared Branch): Offset Overflow Errors & O(emitted) `EmitTo::First` in Grouped Accumulators (Issue #7501)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` (local/fork branch; **not yet submitted as an upstream PR**) |
| **Branch** | `collect-list-offset-overflow` |
| **Status** | Prepared locally / ready for upstream PR submission |
| **Author** | Warren Zhu (`warrenzhu25`) |
| **Commit Date** | 2026-12-02 |
| **Linked Issues** | Addresses #7501 (`Offset overflow - Comet's grouped accumulators build one array for all emitted groups`); Part of #7267; Prerequisite for #7278 (chunked emit) |
| **Changed Files & Diff Stats** | 6 files changed across 2 commits (net ~+818 / -246 across `native/spark-expr/src/agg_funcs/`) |
| **Commits (2)** | 1. `c795e452` — `fix: return offset overflow error instead of panicking in grouped accumulators` (6 files, +286 / -48)<br>2. `b62de033` — `perf: make EmitTo::First O(emitted) in collect_list and collect_set` (1 file, +532 / -198) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

本分支对应 Epic **#7267** 中的子问题 **#7501**（`Offset overflow - Comet's grouped accumulators build one array for all emitted groups`），是 **#7278**（聚合分块输出）在累加器侧的前置基础工作。

### 1.1 问题一：多组累加器在 2 GiB 溢出时直接 panic

Comet 自研的多个 `GroupsAccumulator` 在 `evaluate` 和 `state`（含 spill 时）都会将所有待输出分组拼成一个单一的 Arrow 数组。在 `EmitTo::All` 下，一旦单个任务内所有分组的变长数据总和超过 Arrow `i32` 偏移上限（2 GiB），即使每个分组自身的数据很小也会溢出：
- `collect_list` 使用 `arrow::compute::concat` / `interleave`，本就能返回 `OffsetOverflowError`（但总元素个数 `num_rows > i32::MAX` 未显式检查）；
- **`collect_set`**（`collect.rs`）、**`max_by`/`min_by`**（`max_min_by.rs`）以及 **`min_max_struct`**（`min_max_struct.rs`）调用 `arrow-row` 的 `RowConverter::convert_rows`，在 `arrow-row 59.3.2`（`src/variable.rs:294`）内部会直接 **panic: `offset overflow`**；
- **`listagg`**（`list_agg.rs`）通过 `StringArray::from` / `BinaryArray::collect` 构造数组，**`approx_percentile`**（`approx_percentile.rs`）通过 `BinaryBuilder::append_value` 构造状态数组，两者在超过 2 GiB 时均直接 **panic: `byte array offset overflow`**。

在 Comet 中，从 Rust 逃逸到 JNI 的 panic 属于未定义行为，且无法让上层算子捕获并优雅处理。

### 1.2 问题二：`collect_list` 与 `collect_set` 的 `EmitTo::First(n)` 呈 $O(N^2)$ 二次复杂度

要彻底解决 #7278，聚合算子需要反复调用 `EmitTo::First(n)` 按字节预算分块输出。但此前两个累加器的实现使得每次 `EmitTo::First(n)` 的开销都与**全部剩余数据量成正比**：
- **`CollectListGroupsAccumulator`**：按批次存储 `ranges: Vec<Vec<RowRange>>`；每次 `evaluate(EmitTo::First(n))` 都要遍历全部批次的 `ranges` 做计数排序，随后 `compact(n)` 对每个部分保留的批次立刻执行 `arrow::compute::take` 重建并重编号所有剩余分组。如果以小块分批输出 $G$ 个分组，总时间退化为 $O(G^2 / n)$。
- **`CollectSetGroupsAccumulator`**：所有分组的去重条目混存于单一扁平 `entries: Vec<SetEntry>`；每次 `evaluate(EmitTo::First(n))` 扫描全部 `entries` 计数排序，随后 `compact(n)` 将所有剩余条目重新插入新哈希表并重编号 `entry.group -= emit_groups`。同样导致分块输出呈二次时间复杂度。

---

## 2. 核心改动总览

本分支清晰地拆分为 **2 个独立 Commit**，共涉及 `native/spark-expr/src/agg_funcs/` 下 **6 个文件**：

| 文件路径 | Commit | 核心改动 |
| :--- | :---: | :--- |
| `native/spark-expr/src/agg_funcs/mod.rs` | Commit 1 | 新增共享常量 `MAX_BYTE_ARRAY_LEN = i32::MAX as usize` 及辅助函数 `convert_rows_checked` / `convert_rows_checked_with_limit` / `check_byte_array_len` 及单元测试 |
| `native/spark-expr/src/agg_funcs/approx_percentile.rs` | Commit 1 | `ApproxPercentileGroupsAccumulator::state` 委托至 `state_with_limit`，累加压缩后字节长度并在 `BinaryBuilder::append_value` 前通过 `check_byte_array_len` 检查 |
| `native/spark-expr/src/agg_funcs/list_agg.rs` | Commit 1 | `take_emitted` 返回 `(emitted, emitted_bytes)`；`evaluate` 与 `state` 分别委托至 `evaluate_with_limit` / `state_with_limit`，构造数组前先校验总字节数 |
| `native/spark-expr/src/agg_funcs/max_min_by.rs` | Commit 1 | `MaxMinByGroupsAccumulator::evaluate` 和 `state` 统一改用 `super::convert_rows_checked` |
| `native/spark-expr/src/agg_funcs/min_max_struct.rs` | Commit 1 | `StructRows::decode` 改用 `super::convert_rows_checked` |
| `native/spark-expr/src/agg_funcs/collect.rs` | Commit 1 & 2 | Commit 1：`CollectSetGroupsAccumulator::evaluate` 接入 `convert_rows_checked`，修正 `SetEntry` 注释；<br>Commit 2：彻底重构 `CollectListGroupsAccumulator` 与 `CollectSetGroupsAccumulator`，引入每组侵入式链表、`VecDeque<GroupList>`、`group_offset` 及均摊 2× 压缩，使 `EmitTo::First(n)` 达到 $O(\text{emitted})$ 均摊时间 |

---

## 3. 解决方案与实现细节

### 3.1 Commit 1：全量分组累加器防 panic 溢出检查

#### A. 分块安全解码 `convert_rows_checked`（`agg_funcs/mod.rs`）

针对 `arrow-row` 的 `RowConverter::convert_rows` 内部 panic 问题，利用一个严格不变量：**任一解码后的变长值长度绝不会超过其 row-encoded 字节长度**。

`convert_rows_checked_with_limit(converter, rows, max_chunk_bytes)` 的工作机制：
1. 顺序遍历 `rows`，按 `row.as_ref().len()` 累计 `chunk_bytes`。
2. 当 `!chunk.is_empty() && chunk_bytes.saturating_add(row_len) > max_chunk_bytes`（默认 `i32::MAX`）时，先对当前 `chunk` 调用 `converter.convert_rows(chunk.drain(..))?`——因为每块编码字节 ≤ `i32::MAX`，绝不会在 `arrow-row` 内部 panic——取出单列放入 `chunks`。
3. **快速路径（零额外拷贝）**：若全部行落入单一块（`chunks.is_empty()`），直接一次 `converter.convert_rows(chunk)` 返回，对常规不超过 2 GiB 的批次**零额外性能开销**。
4. **超限路径**：若拆成多个块，最后调用 `arrow::compute::concat(&refs)?`；如果解码后真实数据超过 2 GiB，`concat` 会干净地返回 `ArrowError::OffsetOverflowError`；如果仅编码开销使其略超 2 GiB 而解码后实际未超，则 `concat` 甚至能正常成功！

接入点：
- `CollectSetGroupsAccumulator::evaluate`（`collect.rs`）
- `MaxMinByGroupsAccumulator::evaluate` 与 `state`（`max_min_by.rs`）
- `StructRows::decode`（`min_max_struct.rs`）

#### B. 精确总字节前置校验 `check_byte_array_len`

```rust
pub(super) fn check_byte_array_len(total_bytes: usize, max_bytes: usize) -> Result<()> {
    if total_bytes > max_bytes {
        return Err(ArrowError::OffsetOverflowError(total_bytes).into());
    }
    Ok(())
}
```

- **`ApproxPercentileGroupsAccumulator::state_with_limit`**（`approx_percentile.rs`）：遍历每个 summary，压缩并转为 `bytes` 后使用 `total_bytes.checked_add(bytes.len())` 并调用 `check_byte_array_len(total_bytes, max_bytes)?`，全部通过后才 `builder.append_value(bytes)`。
- **`ListAggGroupsAccumulator::evaluate_with_limit` / `state_with_limit`**（`list_agg.rs`）：复用 `take_emitted` 原本就已计算的 `emitted_bytes`（此前仅用于维护 `total_data_bytes`），在调用 `StringArray::from` 或 `BinaryArray::collect` 之前执行 `check_byte_array_len(emitted_bytes, max_bytes)?`。

---

### 3.2 Commit 2：`collect_list` 与 `collect_set` 的 $O(\text{emitted})$ `EmitTo::First` 重构

#### 公共数据结构（`collect.rs`）

```rust
const NO_NODE: u32 = u32::MAX;
const COMPACT_MIN_NODES: usize = 64;
const COMPACT_MIN_ARENA_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy)]
struct GroupList {
    head: u32,
    tail: u32,
}
```

#### A. `CollectListGroupsAccumulator` 架构重构

- **数据结构**：
  - `batches: Vec<Option<RetainedBatch>>`：其中 `RetainedBatch { array: ArrayRef, live_rows: usize }` 追踪每个源批次尚未被 emit 的存活行数；一旦 `live_rows == 0` 立即置为 `None` 释放底层 Arrow 数组并扣减 `retained_bytes` 和 `pinned_rows`。
  - `nodes: Vec<RangeNode>`：`RangeNode { batch_idx: u32, start: u32, len: u32, next: u32 }`，所有组的区间节点存储在扁平数组中，通过 `next` 串成按插入顺序排列的**每组侵入式单向链表**。
  - `groups: VecDeque<GroupList>`：按当前逻辑组号 `0..groups.len()` 索引，`EmitTo::First(n)` 直接 `groups.drain(..n)`，**$O(n)$ 无需重编号任何剩余组**！
  - 全局水位计数器：`retained_bytes`、`pinned_rows`（所有存活批次的总行数，含已 emit 但仍被钉住的行）、`live_rows`（未 emit 的总行数）、`live_nodes`（未 emit 的总区间节点数）。
- **写入（`update_batch` / `merge_batch`）**：
  - `push_range(group_idx, batch_idx, start, len)` 直接检查该组尾节点是否同属 `batch_idx` 且 `last.end() == start`，满足则就地合并 `last.len += len`，否则追加新节点并挂到链表尾部。
- **输出（`evaluate`）**：
  - **消除全量计数排序与 `prefix_sum`**：由于每个组的节点已按插入顺序挂在 `groups[g]` 链表下，只需遍历前 `emit_groups` 个组的链表即可直接按组序得到 `row_counts`、`num_ranges`、`num_rows`；
  - 显式检查 `if num_rows > i32::MAX as usize { return Err(ArrowError::OffsetOverflowError(num_rows).into()); }`；
  - 保留原有的双路径优化：长连续区间（`num_rows >= num_ranges * CONCAT_MIN_RANGE_LEN`，阈值 4）走 `slice` + `concat`；零散行走 `interleave`（已释放的 `None` 槽位用 `new_empty_array` 占位，保证 `batch_idx` 索引有效）；
  - `EmitTo::First(n)` 释放阶段：仅遍历被 `drain(..emit_groups)` 的 $n$ 个组的链表，递减对应 `RetainedBatch.live_rows`，归零即立刻释放整批；随后扣减 `live_rows`/`live_nodes`。
- **均摊压缩（`needs_compact` + `compact`）**：
  - 触发条件：
    ```rust
    self.pinned_rows >= self.live_rows.saturating_mul(2).max(COMPACT_MIN_NODES)
        || self.nodes.len() >= self.live_nodes.saturating_mul(2).max(COMPACT_MIN_NODES)
    ```
    即死行或死节点达到总量的 **50%（且不低于 64）** 时才触发一次压缩。
  - 压缩时将每个批次分类为 `BatchAction::Drop`、`Keep`（全活批次直接 `Arc::clone` 零拷贝保留）或 `Compact`（仅对半活批次收集存活行号并执行 `arrow::compute::take`），重建紧密的 `new_batches` 与 `new_nodes`。由此保证任意次小块 `EmitTo::First` 的**总时间复杂度为 $O(N)$ 均摊**，同时钉住的冗余内存严格受限于 ≤2×。

#### B. `CollectSetGroupsAccumulator` 架构重构

- **保持 `SetEntry` 三字长（24 字节）不变**：
  - 为不破坏 `tests::set_entry_stays_three_words` 约束，每组链表的 `next` 指针存储在与 `entries` 平行的独立向量 `next: Vec<u32>` 中。
- **`group_offset: u32` 实现 $O(1)$ 逻辑重编号**：
  - 核心巧思：哈希表 `index: RowIndex` 与 `SetEntry::group` 中存储的是**稳定内部组号** `internal_group = self.group_offset + group`。
  - 当 `EmitTo::First(n)` 执行时，只需：
    1. `self.groups.drain(..emit_groups)`；
    2. 扣减 `live_entries` 与 `live_arena_bytes`；
    3. `self.group_offset = self.group_offset.saturating_add(emit_groups as u32)`。
  - **无需扫描 `entries`，无需重建 `RowIndex` 哈希表，也不会与已 emit 旧组在哈希表中产生误碰撞**（例如旧组 0 的 `"a_0"` 存的是 `internal_group = 0`，emit 50 组后新的逻辑组 0 对应的 `internal_group = 50`，两者完全隔离！）。
  - 在 `ensure_groups` 中防御 `u32` 溢出：`if self.group_offset as usize + total_num_groups > u32::MAX as usize { self.compact()?; }`。
- **输出（`evaluate`）**：
  - 同样彻底消除了全量扫描与计数排序，仅遍历前 `emit_groups` 个组的链表收集 `ordered`、计数 `counts` 与 `emitted_bytes`；
  - 显式检查 `ordered.len() > i32::MAX as usize` 返回 `OffsetOverflowError`；
  - 通过 `super::convert_rows_checked` 安全解码并 `coerce` 回目标类型（如 Dictionary）。
- **均摊压缩（`needs_compact` + `compact`）**：
  - 当死条目 ≥ 50%（且 ≥ 64）、死 arena 字节 ≥ 50%（且 ≥ 1024 B）或 `group_offset > u32::MAX / 2` 时，重建干净的 `arena`/`entries`/`next`/`index` 并将 `group_offset` 归零。
- **内存记账（`size()`）**：同步把新增的 `next`、`groups`、`nodes`、`batches` 容量准确计入 `size()`。

---

## 4. 遇到的问题、权衡与演进过程

1. **两阶段 Commit 划分**：严格遵循作者在 #7501 认领评论中规划的两步走策略——Commit 1 专注消除所有分组累加器的 panic（覆盖 5 个文件，零行为回退），Commit 2 专注优化 `collect_list`/`collect_set` 的 `EmitTo::First` 复杂度，便于独立 Review 和 bisect。
2. **`SetEntry` 布局与内存效率权衡**：将链表指针放入平行 `next: Vec<u32>` 而非塞进 `SetEntry`，既保证了 `SetEntry` 紧凑的 3 字（24 字节）缓存行对齐（避免结构体尾部 4 字节填充浪费），又只在遍历单组链表时才访问 `next`。
3. **压缩阈值权衡**：选择 2× 倍率（50% 死亡率）配合最小下限（`COMPACT_MIN_NODES = 64`、`COMPACT_MIN_ARENA_BYTES = 1024`），在“内存及时回收（至多 2× 峰值）”与“严格 $O(N)$ 均摊时间（每个元素最多被压缩 $O(\log)$ / 常数次）”之间取得经典平衡；同时对 `CollectList` 中 100% 存活的批次采用 `BatchAction::Keep` 避免无谓的 `take` 拷贝。
4. **未提交状态说明**：本分支已在本地完成全部代码实现与单元测试编写，尚未向上游 `apache/datafusion-comet` 开启 PR（结合 #7267 中 `@andygrove` 2026-12-03 提出的统一 `native/common` 共享 helper 讨论，后续提交前可评估是否将 `convert_rows_checked` / `check_byte_array_len` 上提至共享模块）。

---

## 5. Review 评论与社区讨论

由于本分支尚未提交为上游 PR，暂无 PR Review 评论。相关社区背景记录在 **#7501** 与 **#7267** 中：
- **#7501 认领计划（2026-12-01）**：作者在认领时完整阐述了分两步解决的方案（1. 分块 `convert_rows` + 前置字节检查消除 panic；2. 优化 `collect_list`/`collect_set` 的 `EmitTo::First(n)` 消除二次复杂度），本分支的两个 Commit 与该计划严丝合缝。
- **#7267 架构讨论（2026-12-03）**：`@andygrove` 将 #7501 归类为“Mergers”与“panic-to-error”双类问题，并指出消除 panic 应优先落地。

---

## 6. 测试覆盖与性能验证

本分支在 4 个模块中新增了针对性的单元测试，全面覆盖边界溢出、分块解码、线性时间输出、内存回收及跨 emit 去重正确性：

1. **`agg_funcs/mod.rs`**：
   - `convert_rows_checked_splits_chunks_and_matches_direct_decode`：覆盖含 null 与空字符串的 `Utf8`（测试空输入及 `limit = 1, 8, 32, 1024`，含小于单行编码长度的极端分块）以及含嵌套 `Utf8` 与 null 的 `StructArray`（`limit = 1`），验证输出与原数组完全一致。
   - `check_byte_array_len_returns_offset_overflow_error`：验证精确边界 `10 <= 10` 通过，`11 > 10` 返回 `DataFusionError::ArrowError(ArrowError::OffsetOverflowError(11))`。
2. **`agg_funcs/approx_percentile.rs`**：
   - `grouped_state_returns_offset_overflow_on_limit`：先测出 2 组 summary 序列化后的精确总字节 `total_bytes`，验证 `state_with_limit(EmitTo::All, total_bytes)` 成功，而 `total_bytes - 1` 返回 `ArrowError::OffsetOverflowError` 而非 panic。
3. **`agg_funcs/list_agg.rs`**：
   - `groups_accumulator_returns_offset_overflow_on_limit`：3 组共 12 字节数据，验证 `evaluate_with_limit` 与 `state_with_limit` 在上限 11 时均返回 `OffsetOverflowError(12)`，在精确边界 12 时均成功。
4. **`agg_funcs/collect.rs`**：
   - `collect_list_repeated_emit_first_is_linear_and_reclaims_memory`：10,000 个分组 × 2 批数据，以 `chunk = 50` 反复调用 `EmitTo::First(50)`（200 次分块输出）：
     - 校验每个输出分组的值与顺序；
     - 校验输出一半后均摊压缩触发，`acc.size() < peak_size`；
     - 中途交错插入针对重编号后组 0 及新组的 `update_batch`，继续分块排空至 `EmitTo::All`，最终校验所有值及 `acc.size() == empty_size`。
   - `collect_set_repeated_emit_first_is_linear_and_deduplicates_after_emit`：10,000 个字符串分组，以 `chunk = 50` 反复 `EmitTo::First(50)`：
     - 重点验证 `group_offset` 隔离性：在 emit 前 50 组（尚未触发压缩）后，向剩余新组 0（原组 50）插入 `"a_50"`（应被去重）与 `"a_0"`（原组 0 的值，不应与新组 0 误碰撞而应被保留）；
     - 验证分块排空过程中触发了均摊压缩内存缩减（`saw_shrink == true`），最终 `acc.size() == empty_size`。

---

# English Report

## 1. Background & Problem Statement

This local/fork branch addresses **#7501** (`Offset overflow - Comet's grouped accumulators build one array for all emitted groups`) under epic **#7267**, serving as the accumulator-side prerequisite for chunked emit (**#7278**).

### 1.1 Problem 1: Panics on 2 GiB Offset Overflow in Grouped Accumulators

Comet's custom `GroupsAccumulator` implementations materialize one Arrow array across all emitted groups in `evaluate` and `state` (including during spill). Under `EmitTo::All`, once variable-length values across all groups exceed Arrow's `i32::MAX` (~2 GiB) offset limit:
- `collect_list` already uses `concat`/`interleave` (which return `OffsetOverflowError`), though `num_rows > i32::MAX` was not explicitly checked;
- **`collect_set`**, **`max_by`/`min_by`**, and **`min_max_struct`** call `arrow-row`'s `RowConverter::convert_rows`, which **panics** with `offset overflow` (`arrow-row 59.3.2`, `src/variable.rs:294`);
- **`listagg`** (`StringArray::from` / `BinaryArray::collect`) and **`approx_percentile`** (`BinaryBuilder::append_value`) **panic** with `byte array offset overflow`.

A Rust panic escaping across JNI is undefined behavior and prevents upper operators from recovering cleanly.

### 1.2 Problem 2: Quadratic $O(N^2)$ Cost of Repeated `EmitTo::First(n)`

Chunked emit (#7278) calls `EmitTo::First(n)` repeatedly. Previously:
- `CollectListGroupsAccumulator` scanned all retained batches' `ranges` via counting sort on every `evaluate`, then ran `compact(n)` which immediately re-`take`d every partially retained batch and renumbered all remaining groups.
- `CollectSetGroupsAccumulator` scanned all `entries` via counting sort on every `evaluate`, then `compact(n)` re-inserted every remaining entry into a fresh hash table and renumbered `entry.group`.

Both made chunked emission quadratic in the number of groups.

---

## 2. Overview of Key Changes

Split cleanly into **2 commits** touching **6 files** under `native/spark-expr/src/agg_funcs/`:

| File Path | Commit | Key Changes |
| :--- | :---: | :--- |
| `native/spark-expr/src/agg_funcs/mod.rs` | Commit 1 | Added `MAX_BYTE_ARRAY_LEN`, `convert_rows_checked`, `convert_rows_checked_with_limit`, `check_byte_array_len`, and unit tests |
| `native/spark-expr/src/agg_funcs/approx_percentile.rs` | Commit 1 | Routed `state` through `state_with_limit` using `checked_add` + `check_byte_array_len` before `BinaryBuilder::append_value` |
| `native/spark-expr/src/agg_funcs/list_agg.rs` | Commit 1 | Returned `emitted_bytes` from `take_emitted`; added `evaluate_with_limit` / `state_with_limit` checking total bytes before array construction |
| `native/spark-expr/src/agg_funcs/max_min_by.rs` | Commit 1 | Switched `evaluate` and `state` to `super::convert_rows_checked` |
| `native/spark-expr/src/agg_funcs/min_max_struct.rs` | Commit 1 | Switched `StructRows::decode` to `super::convert_rows_checked` |
| `native/spark-expr/src/agg_funcs/collect.rs` | Commit 1 & 2 | Commit 1: Wired `CollectSetGroupsAccumulator::evaluate` to `convert_rows_checked` and updated `SetEntry` doc comment.<br>Commit 2: Rebuilt `CollectListGroupsAccumulator` and `CollectSetGroupsAccumulator` with per-group intrusive linked lists, `VecDeque<GroupList>`, `group_offset`, and 2× amortized compaction for $O(\text{emitted})$ `EmitTo::First` |

---

## 3. Solution Design & Implementation Details

### 3.1 Commit 1: Returning `OffsetOverflowError` Instead of Panicking

- **`convert_rows_checked` / `convert_rows_checked_with_limit` (`agg_funcs/mod.rs`)**:
  - Relies on the invariant that a decoded variable-length value is never longer than its `arrow-row` encoded bytes.
  - Accumulates rows into chunks of at most `max_chunk_bytes` (`i32::MAX`), keeping every `converter.convert_rows` call safely in bounds.
  - **Zero-overhead fast path**: when all rows fit in one chunk (`chunks.is_empty()`), decodes directly with no `concat`.
  - **Multi-chunk path**: concatenates decoded chunks with `arrow::compute::concat(&refs)?`, which returns `ArrowError::OffsetOverflowError` on true overflow while still succeeding if encoding overhead alone crossed `i32::MAX`.
  - Adopted by `collect_set`, `max_min_by`, and `min_max_struct`.
- **`check_byte_array_len` (`agg_funcs/mod.rs`)**:
  - Used by `ApproxPercentileGroupsAccumulator::state_with_limit` (incremental `checked_add` per compressed summary) and `ListAggGroupsAccumulator::{evaluate_with_limit, state_with_limit}` (reusing `emitted_bytes` already computed in `take_emitted`).

### 3.2 Commit 2: $O(\text{emitted})$ `EmitTo::First` in `collect_list` & `collect_set`

#### A. `CollectListGroupsAccumulator`
- **Data layout**:
  - `batches: Vec<Option<RetainedBatch>>` with per-batch `live_rows`; slots become `None` immediately when `live_rows == 0`, releasing the `ArrayRef` and decrementing `retained_bytes` / `pinned_rows`.
  - Flat `nodes: Vec<RangeNode>` (`batch_idx`, `start`, `len`, `next`) forming per-group intrusive linked lists in insertion order.
  - `groups: VecDeque<GroupList>` (`head`, `tail`) indexed by current group id `0..groups.len()`.
- **Insertion**: `push_range` coalesces contiguous runs from the same `batch_idx` at the group's tail node in $O(1)$.
- **Emission (`evaluate`)**:
  - Eliminates full-table counting sort and `prefix_sum`: walks only the first `emit_groups` linked lists, already in group order.
  - Explicitly checks `num_rows > i32::MAX as usize` → `ArrowError::OffsetOverflowError`.
  - Preserves dual gather paths (`slice` + `concat` for runs ≥ `CONCAT_MIN_RANGE_LEN = 4`, `interleave` for scattered rows using an empty array placeholder for `None` batch slots).
  - On `EmitTo::First(n)`: `groups.drain(..emit_groups)` decrements `live_rows` only for touched batches and immediately drops zero-live batches.
- **Amortized compaction**: Triggers only when `pinned_rows >= max(2 * live_rows, 64)` or `nodes.len() >= max(2 * live_nodes, 64)`. Classifies each batch as `Drop`, `Keep` (zero-copy `Arc::clone` for 100%-live batches), or `Compact` (`take` only live rows), guaranteeing $O(N)$ amortized time across arbitrary chunked emits and ≤2× retained memory overhead.

#### B. `CollectSetGroupsAccumulator`
- **Preserves 3-word `SetEntry` size**: Stores linked-list `next` indices in a parallel `next: Vec<u32>` so `size_of::<SetEntry>()` remains 24 bytes (verified by `set_entry_stays_three_words`).
- **$O(1)$ logical group renumbering via `group_offset: u32`**:
  - Stores `internal_group = self.group_offset + group` in `SetEntry::group` and `RowIndex` hash keys.
  - On `EmitTo::First(n)`: drains `groups.drain(..emit_groups)`, updates `live_entries` / `live_arena_bytes`, and advances `group_offset += emit_groups` without touching `entries` or rebuilding `RowIndex`, while preventing false hash collisions between emitted and remaining groups.
  - Guards `u32` overflow in `ensure_groups` (`group_offset + total_num_groups > u32::MAX`) and `needs_compact` (`group_offset > u32::MAX / 2`).
- **Amortized compaction**: Rebuilds `arena`, `entries`, `next`, `index` and resets `group_offset = 0` once dead entries ≥ 50% (min 64), dead arena bytes ≥ 50% (min 1024), or `group_offset > u32::MAX / 2`.
- **Memory accounting**: `size()` updated to include `next`, `groups`, `nodes`, and `batches` capacities.

---

## 4. Challenges, Trade-offs & Evolution

- **Clean two-commit separation**: Commit 1 strictly eliminates panics across all 5 grouped accumulator files with zero regression on normal paths; Commit 2 cleanly isolates the algorithmic overhaul of `collect_list` and `collect_set`.
- **Parallel `next: Vec<u32>` vs embedding in `SetEntry`**: Kept `SetEntry` at 24 bytes (3 words) without struct padding bloat.
- **Compaction threshold**: 2× dead-ratio threshold (with minimum floors of 64 nodes / 1024 arena bytes) bounds retained dead memory to ≤2× while guaranteeing $O(N)$ amortized total work.
- **Unsubmitted status**: Prepared locally on `collect-list-offset-overflow` and ready for upstream PR submission (can optionally align helpers with `native/common` per `@andygrove`'s 2026-12-03 proposal on #7267).

---

## 5. Reviewer Comments & Discussion

No upstream PR reviews yet. In **#7501** (2026-12-01), the author claimed the issue with this exact two-part design; in **#7267** (2026-12-03), `@andygrove` categorized #7501 under both "Mergers" and the high-priority "panic-to-error" floor.

---

## 6. Test Coverage & Verification

1. **`agg_funcs/mod.rs`**:
   - `convert_rows_checked_splits_chunks_and_matches_direct_decode`: Tests empty input, nullable `Utf8` across chunk limits `1, 8, 32, 1024`, and `StructArray` with nested nullable `Utf8` at `limit = 1`.
   - `check_byte_array_len_returns_offset_overflow_error`: Verifies exact boundary `10` passes and `11` returns `ArrowError::OffsetOverflowError(11)`.
2. **`agg_funcs/approx_percentile.rs`**:
   - `grouped_state_returns_offset_overflow_on_limit`: Verifies exact `total_bytes` succeeds and `total_bytes - 1` returns `ArrowError::OffsetOverflowError`.
3. **`agg_funcs/list_agg.rs`**:
   - `groups_accumulator_returns_offset_overflow_on_limit`: Verifies both `evaluate_with_limit` and `state_with_limit` fail cleanly with `OffsetOverflowError(12)` at limit `11` and succeed at `12`.
4. **`agg_funcs/collect.rs`**:
   - `collect_list_repeated_emit_first_is_linear_and_reclaims_memory`: 10,000 groups across 2 batches drained in `EmitTo::First(50)` chunks, verifying values, mid-stream memory reclamation (`acc.size() < peak_size`), interleaved updates to renumbered group 0 and a new group, and final `acc.size() == empty_size`.
   - `collect_set_repeated_emit_first_is_linear_and_deduplicates_after_emit`: 10,000 string groups drained in `EmitTo::First(50)` chunks, explicitly testing `group_offset` isolation (inserting `"a_50"` as duplicate and `"a_0"` as non-colliding new value into post-emit group 0 before compaction), verifying memory shrink (`saw_shrink`), and final `acc.size() == empty_size`.
