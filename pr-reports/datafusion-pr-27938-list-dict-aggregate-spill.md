# PR #27938: `fix(physical-plan): compact List<Dictionary> spill chunks when values are not shared across groups`

| Field | Value |
|---|---|
| **Repository** | `apache/datafusion` |
| **PR URL** | https://github.com/apache/datafusion/pull/27938 |
| **Branch** | `fix-list-dict-aggregate-spill` → `main` |
| **Status** | OPEN (active technical discussion with `@adriangb`; `Rust (fork)` & dev checks PASSED) |
| **Author** | `@warrenzhu25` (Warren Zhu) |
| **Linked Issues / PRs** | Closes [#27240](https://github.com/apache/datafusion/issues/27240); follows [#25853](https://github.com/apache/datafusion/pull/25853), [#25851](https://github.com/apache/datafusion/issues/25851), [#26711](https://github.com/apache/datafusion/issues/26711) |
| **Changed Files** | 2 files (`+265 / -12`): `datafusion/physical-plan/src/spill/spilled_row_sizes.rs` (`+223 / -12`), `datafusion/sqllogictest/test_files/aggregate_memory_spill.slt` (`+42 / -0`) |
| **Commits** | `ec345fc3` — `fix(physical-plan): compact List<Dictionary> spill chunks when values are not shared across groups` (2026-12-02) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

在 Apache DataFusion 中，当分组聚合（如 `ARRAY_AGG`）在内存受限条件下触发 Spill 时，聚合状态会被转为 `RecordBatch` 并通过 `SpilledRowSizes`（位于 `datafusion/physical-plan/src/spill/spilled_row_sizes.rs`）估算每行字节大小，同时决定哪些包含 `Dictionary` 的列需要在切分 spill chunk 时进行字典压缩（compaction，只保留当前 chunk 引用的字典条目）。

此前 PR **#25853**（修复 #25851）为 `Dictionary` 列引入了启发式规则：只有当平均每个字典值被**少于 2 个 key** 引用时（`keys < 2 * num_values`），才把该字典标记为需要压缩，并按引用的字典值字节数估算行大小；否则认为字典高度共享，仅按 key 宽度（如 4 字节）估算行大小，且在切分 spill chunk 时保持字典原样共享不压缩。

然而，`@andygrove` 在 **#27240** 中指出：对于 `List<Dictionary>` 类型的聚合状态（典型场景：`ARRAY_AGG` 作用在字典编码字符串列上），**字典值往往在同一个分组（同一行 List）内重复多次，但在不同分组之间完全不共享**。例如：

```sql
SET datafusion.execution.target_partitions = 1;
SELECT count(*), sum(n) FROM (
  SELECT (v / 10) % 32 AS k,
         cardinality(array_agg(arrow_cast(concat(CAST(v / 10 AS VARCHAR), repeat('x', 100)), 'Dictionary(Int32, Utf8)'))) AS n
  FROM generate_series(1, 5000000) AS t(v)
  GROUP BY (v / 10) % 32);
```

在 `datafusion-cli -m 24M` 下，不同组内重复次数表现出反直觉的失败行为：

| 每值组内重复次数 | `-m 24M` 结果 |
|---|---|
| 2 | 通过 |
| **10** | **失败**（`Failed to allocate additional 24.7 MB for SingleHashAggregateStream[0]`） |
| 50 | 通过 |

根因在于 `SpilledRowSizes` 原先对 `List<Dictionary>` 仅递归调用 `ColumnSize::new(list.values())`，直接按整个子字典的**总 key 数**判断共享度：
- 当每个字典值在同一组内重复 10 次时，`total_keys = 10 * num_values >= 2 * num_values`，因此被误判为“跨组共享字典”，`compacted_columns()` 返回空列表，且每行仅计入 4 字节 key 的大小。
- 后果是双重的：
  1. Spill 切分器误以为 32 行全部放得进 `max_batch_bytes = 1 MB`，将整批 24 MB 未压缩字典写成一个大 chunk；
  2. 回放（replay）阶段同时读取多个 spill 文件的大 chunk 时，内存瞬间突破 24 MB 触发 `ResourcesExhausted` OOM。
- 反之，也不能对所有 `List<Dictionary>` 无条件压缩——如果不同分组确实共享同一批字典值（如 #25853 测试过的 100 个 200 字节值），无条件压缩会导致每个 chunk 重复写出整份字典，spill 体积从 14.7 MB 暴涨到 371 MB。

因此，必须区分**“组内重复、组间不共享”**与**“跨组真正共享”**两种情况：度量指标应为**平均每个字典值被多少个 List 行（即分组）引用**，而非总 key 数量。

---

## 2. 核心改动总览

本 PR 共修改 2 个文件（`+265 / -12`）：

1. **`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`（`+223 / -12`）**
   - 在 `ColumnSize` 枚举中新增变体 `CompactedListDictionary(Vec<usize>)`，记录被标记压缩的 `List<Dictionary>` / `LargeList<Dictionary>` / `FixedSizeList<Dictionary>` 列中每一行的精确字节大小（offset + keys + 该行引用的每个去重字典值计一次）。
   - 更新 `ColumnSize::new` 的 `List`、`LargeList`、`FixedSizeList` 分支，检测子数组是否为 `DataType::Dictionary(_, _)`，并通过新辅助函数 `list_column_size` 与 `list_dictionary_column_size` 计算按行去重的引用数与逐行字节数。
   - 更新 `ColumnSize::compacted`（对 `CompactedListDictionary` 返回 `true`）、`fixed_row`（返回 `None`）、`max_row`（返回 `per_row` 最大值）、`rows(start, end)`（返回 `per_row[start..end]` 之和）。
   - 新增 3 个单元测试（`nested_dictionary_repeated_within_group_is_compacted`、`nested_dictionary_shared_across_groups_stays_shared`、`sliced_and_nullable_nested_dictionaries`），并更新既有测试断言（`max_row` 从按最大元素估算收紧为精确最大行大小）。

2. **`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt`（`+42 / -0`）**
   - 新增 `target_partitions = 1` 和 `target_partitions = 2`、内存限制 `24M`、`repeat('x', 1000)`、每值重复 10 次的 `ARRAY_AGG` 回归测试及 `EXPLAIN ANALYZE` 检查，验证查询在 24 MB 内存限制下成功完成且 `spilled_bytes` 保持在 MB 量级。

---

## 3. 解决方案与实现细节

### 3.1 `ColumnSize` 扩展与分支分发

在 `datafusion/physical-plan/src/spill/spilled_row_sizes.rs` 中：

- 新增变体：
  ```rust
  /// Per-row byte sizes for a compacted list of dictionary values, counting
  /// each row's offset, keys, and each distinct dictionary value referenced
  /// by that row once.
  CompactedListDictionary(Vec<usize>),
  ```
- 对 `DataType::List(_)` 和 `DataType::LargeList(_)`，统一委托给 `list_column_size(offsets, len, nulls, values)`：
  - 若 `values.data_type()` 为 `DataType::Dictionary(_, _)`，调用 `list_dictionary_column_size`；
  - 若返回 `Ok(col_size)`，说明需要压缩；若返回 `Err(key_width)`，说明跨组共享（或为空/超限），回退为 `ColumnSize::List(offsets, Box::new(ColumnSize::Fixed(key_width)))`（仅按 key 宽度记账，不触发压缩）。
- 对 `DataType::FixedSizeList(_, size)`：
  - 特别处理切片偏移（sliced array）：`let base = list.offset() * size;`，范围闭包为 `|row| (base + row * size, base + (row + 1) * size)`，`offset_width = 0`。
  - 共享回退路径为 `Self::FixedSizeList(size, Box::new(Self::Fixed(key_width)))`。

### 3.2 单遍去重计数与提前退出算法（`list_dictionary_column_size`）

```rust
fn list_dictionary_column_size(
    offset_width: usize,
    num_rows: usize,
    nulls: Option<&NullBuffer>,
    range: impl Fn(usize) -> (usize, usize),
    dictionary: &dyn AnyDictionaryArray,
) -> Result<ColumnSize, usize>
```

核心算法步骤：
1. **边界快速返回**：若 `num_values == 0 || num_rows == 0 || num_rows >= u32::MAX as usize`，直接返回 `Err(key_width)`（保持共享/空处理）。
2. **Epoch/Tag 数组实现 $O(1)$ 批内行级去重**：
   - 分配 `let mut last_seen = vec![u32::MAX; num_values];`（按字典值下标存储最近一次引用它的行号 `tag = row as u32`），避免为每行新建 `HashSet` 或重置标记数组。
   - 阈值：`let max_refs = 2usize.saturating_mul(num_values);`。
   - 通过 `downcast_integer_array!` 静态分发所有 Arrow 字典整数键类型（`Int8`..`UInt64`）。
3. **逐行扫描与提前退出（Early Exit）**：
   - 每行基础大小 `bytes = offset_width + (end - start) * key_width`。
   - 若该 list 行为 null（`nulls.is_some_and(|n| n.is_null(row))`），直接 `per_row.push(bytes); continue;`（不扫描其底层 slice）。
   - 遍历 `idx in start..end`：跳过 null key（`keys.is_valid(idx)`），取 `v = keys.value(idx).as_usize()`：
     ```rust
     if last_seen[v] != tag {
         last_seen[v] = tag;
         row_value_refs += 1;
         if row_value_refs >= max_refs {
             return Err(key_width);
         }
         bytes += values_size.rows(v, v + 1);
     }
     ```
   - 一旦总跨行引用计数 `row_value_refs >= 2 * num_values`，立即提前退出返回 `Err(key_width)`，表明平均每个字典值至少被 2 个不同分组引用，应保持字典共享。
   - 否则，每个被该行引用的不同字典值只计入一次 `values_size.rows(v, v + 1)`，最终返回 `Ok(ColumnSize::CompactedListDictionary(per_row))`。

### 3.3 复杂度分析

- **时间复杂度**：最坏 $O(N_{\text{keys}} + N_{\text{values}})$ 单遍线性扫描，且当字典跨组高度共享时在 $2 \cdot N_{\text{values}}$ 次不同 `(row, val)` 引用后即提前退出。
- **空间复杂度**：临时 `last_seen` 占 $4 \cdot N_{\text{values}}$ 字节，函数返回时即释放；常驻 `per_row` 仅占 $8 \cdot N_{\text{rows}}$ 字节（通常一个聚合状态批只有几十到几千个分组行）。
- **额外收益**：`CompactedListDictionary::max_row()` 直接取 `per_row` 的精确最大值，比原先 `List::max_row()`（用最长列表长度 × 最大单元素字节数估算）更紧致，避免了不必要的保守切分。

---

## 4. 遇到的问题、权衡与演进过程

在 Review 阶段，`@adriangb` 的深度排查揭示了该问题背后**两个独立但叠加的根因**，极大加深了对该场景的理解：

1. **现象 1（多分区 `Final` 阶段的内存膨胀）**：
   - `@adriangb` 在 `main` 上用日志跑了 SLT 查询，观察到每个 spill 文件其实只有 1 个 chunk，并没有反复重发字典，但单个 batch 本身很大：每个 `ARRAY_AGG` 状态批的字典包含全部 ~50K 个输入值，而该分区实际只引用了 ~12.5K（约 1/4）。
   - 原因在于 `ArrayAggGroupsAccumulator::evaluate` 中的 `interleave` 拼接了来自不同输入批的字典却没有裁剪未引用条目。
2. **现象 2（单分区 `Single` 阶段的 Spill Chunking 失效与 Replay OOM）**：
   - 作者对 `main` 分别在 `target_partitions = 1, 2, 4` 下打点量化，验证了两个效应并存：
     - **`target_partitions = 4`（`Final` 阶段）**：`dict_values = 50,062`，仅 `12,500` 被引用（**25.0%**），内存中达 `101.5 MB`，8 次 spill 共写出 `389 MB`。通过在 `ArrayAggGroupsAccumulator::evaluate` 中调用 `garbage_collect_any_dictionary` 裁剪未引用字典项即可解决该内存膨胀。
     - **`target_partitions = 1`（`Single` 阶段）**：引用率高达 **100%**（`22,965 / 22,965`，`24.1 MB`），accumulator 中**没有任何未引用字典项可裁剪**！在 `main` 上每个 spill 文件之所以只有 1 个 chunk（32/32 行），恰恰是因为 `SpilledRowSizes` 看到 `keys >= 2 * values`，返回 `compacted_cols = []` 且只计算了 4 字节 key，导致 `sorts::stream` 误以为 32 个分组总大小小于 `max_batch_bytes = 1 MB`，从而每个 spill 文件写出一个 24 MB 的巨型 chunk；在 replay 阶段同时打开 3 个 spill 文件即触发 `ResourcesExhausted`（`45.9 MB > 24 MB`）。
3. **结论与演进方向**：
   - 两个修复缺一不可：
     1. 保留本 PR 的 `SpilledRowSizes` 修复，使 `List<Dictionary>` 在 100% 字典值被引用但组间不共享时仍能按 ~1 MB 正确切分并压缩 chunk，避免单分区 replay OOM；
     2. 在 `ArrayAggGroupsAccumulator::evaluate` 中增加字典裁剪（`garbage_collect_any_dictionary`），消除多分区 `Final` 阶段的 2x–4x 内存膨胀。
   - 作者已向 `@adriangb` 询问是直接在本 PR 中一并合入 `ArrayAggGroupsAccumulator` 的字典裁剪，还是拆分为后续 PR，目前等待回复。

---

## 5. Review 评论与社区讨论

本 PR 的核心讨论发生在 Issue Comments 中（无 inline diff comments）：

1. **`@adriangb`（2026-12-02）**：
   - 感谢作者修复，并分享了在 `main` 上加日志跑 SLT 的发现：每个 spill 文件只有一个 chunk，字典并非被重复发送，而是 `ARRAY_AGG` 状态批的字典本身携带了全部 ~50k 个值但仅引用 ~12.5k（约 1/4，每个分区一份），推测是 `ArrayAggGroupsAccumulator::evaluate` 里的 `interleave` 拼接了源字典但未裁剪；同时 replay 触发了 `ResourcesExhausted`，说明内存状态本身也膨胀了。
   - 建议作者复核，并提出在 `interleave` 之后裁剪 accumulator 字典或按实际引用值数量决定 `should_compact`，以同时修复内存侧膨胀。

2. **`@warrenzhu25`（2026-12-03）**：
   - 在 `main` 上对 `target_partitions = 1, 2, 4` 做了精确埋点，给出了实测数据：
     - `target_partitions = 4`（`Final`）：确认 `@adriangb` 的判断（`12,500 / 50,062 = 25.0%` 引用，`101.5 MB` 内存，`389 MB` / 8 spills），确认可用 `garbage_collect_any_dictionary` 修复；
     - `target_partitions = 1`（`Single`）：引用率 `100%`（`22,965 / 22,965`，`24.1 MB`），解释了“每文件只有 1 个 chunk”恰恰是 `SpilledRowSizes` 低估行大小（只算 4 字节 key，误判 32 行 `< 1 MB`）导致写出 24 MB 单 chunk，进而在 replay 同时读 3 个 spill 文件时 `45.9 MB > 24 MB` OOM。
   - 总结两者互补，询问 `@adriangb` 是否希望将 `ArrayAggGroupsAccumulator` 的字典裁剪也合入本 PR 或作为独立 follow-up PR。

---

## 6. 测试覆盖与性能验证

### 6.1 单元测试（`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`）

`cargo test -p datafusion-physical-plan spilled_row_sizes` 全部 **14/14** 通过，包含 3 个新增测试：
- **`nested_dictionary_repeated_within_group_is_compacted`**：构造 2 个 list 行，每个字典值在各自的行内重复 4 次（key `[0,0,0,0,1,1,1,1]`），行间不共享（每值 1 行引用 `< 2`）。验证 `compacted_columns() == [0]`，且每行精确计入 `4 (list offset) + 4*4 (keys) + (4 + len)`（每个去重字典值只算一次）。
- **`nested_dictionary_shared_across_groups_stays_shared`**：构造 2 个 list 行均引用全部 2 个字典值（key `[0,1,0,1]`，每值 2 行引用 `>= 2`）。验证 `compacted_columns()` 为空，每行仅计入 `4 + 2*4`（list offset + keys）。
- **`sliced_and_nullable_nested_dictionaries`**：
  - 测试切片后的 `List<Dictionary>`（`list.slice(1, 2)`），包含一个 null list 行和一个含重复键的非空行（且原数组含 null 字典键），验证行大小与压缩标记正确。
  - 测试切片后的 `FixedSizeList<Dictionary>`（`fsl.slice(1, 1)`，宽度 2），验证 `base = list.offset() * size` 正确偏移到子字典第 2 组元素。
- 既有 `nested_dictionary_sizes` 断言同步更新，验证 `max_row` 精确等于最大行字节数（`4 + 28 + 13`）而非原先的保守上界（`4 + 2 * 38`）。

### 6.2 端到端 SQL Logic Tests（`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt`）

`cargo test --test sqllogictests -- aggregate_memory_spill` 通过：
- `memory_limit = '24M'`，`target_partitions = 1`：50 万行、每值组内重复 10 次、1000 字节字典字符串的 `array_agg` 查询正常返回 `32 500000`；`EXPLAIN ANALYZE` 断言发生 spill 且 `spilled_bytes` 为 `MB` 级。
- `memory_limit = '24M'`，`target_partitions = 2`：相同查询正常返回 `32 500000`，不再触发 `ResourcesExhausted`。
- 代码规范：`cargo fmt --all`、`cargo clippy -p datafusion-physical-plan --all-targets -- -D warnings` 及 CI `Rust (fork)` 均通过。

---

# English Report

## 1. Background & Problem Statement

In Apache DataFusion, when a grouped aggregate (such as `ARRAY_AGG`) spills under memory pressure, `SpilledRowSizes` (`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`) estimates per-row byte sizes to split spill batches into bounded chunks (~1 MB) and decides which dictionary-encoded columns should be compacted per chunk.

Previously, PR **#25853** (fixing #25851) introduced a heuristic for dictionary columns: compact the dictionary (and count referenced value bytes per row) only when fewer than two keys reference each dictionary value on average (`total_keys < 2 * num_values`); otherwise, assume the dictionary is shared across chunks, count only the key width (e.g., 4 bytes), and do not compact it.

In **#27240**, `@andygrove` reported that `List<Dictionary>` aggregate states (e.g., `ARRAY_AGG` over dictionary-encoded strings) still fail with `ResourcesExhausted` under tight memory limits when dictionary values repeat multiple times **within** a single group (list row) but are **disjoint across groups**:

```sql
SET datafusion.execution.target_partitions = 1;
SELECT count(*), sum(n) FROM (
  SELECT (v / 10) % 32 AS k,
         cardinality(array_agg(arrow_cast(concat(CAST(v / 10 AS VARCHAR), repeat('x', 100)), 'Dictionary(Int32, Utf8)'))) AS n
  FROM generate_series(1, 5000000) AS t(v)
  GROUP BY (v / 10) % 32);
```

Under `datafusion-cli -m 24M`:

| Repeats per value (within group) | `-m 24M` outcome |
|---|---|
| 2 | passes |
| **10** | **fails** (`Failed to allocate additional 24.7 MB for SingleHashAggregateStream[0]`) |
| 50 | passes |

Because `SpilledRowSizes` simply recursed into `ColumnSize::new(list.values())`, it counted **total keys** per dictionary value rather than **distinct referencing list rows** per dictionary value:
- With 10 repeats per group, `total_keys >= 2 * num_values`, so the column was treated as shared (`compacted_columns() == []`) and sized by 4-byte keys only.
- Consequently, the spill writer underestimated the batch size, wrote the entire 24 MB state as a single uncompacted chunk per spill file, and replay OOM'd when reading multiple spill files simultaneously.
- Conversely, unconditionally compacting every `List<Dictionary>` would regress genuinely cross-group-shared dictionaries (as noted in #25853: 100 distinct 200-byte values spilled 371 MB compacted vs. 14.7 MB shared).

The right criterion is the average number of **distinct list rows (groups)** referencing each dictionary value.

---

## 2. Overview of Key Changes

This PR modifies 2 files (`+265 / -12`):

1. **`datafusion/physical-plan/src/spill/spilled_row_sizes.rs` (`+223 / -12`)**
   - Added `ColumnSize::CompactedListDictionary(Vec<usize>)` to store exact per-row byte sizes (list offset + keys + each distinct dictionary value referenced by that row counted once).
   - Updated `ColumnSize::new` for `DataType::List`, `DataType::LargeList`, and `DataType::FixedSizeList` to detect child `DataType::Dictionary(_, _)` arrays and delegate to `list_column_size` / `list_dictionary_column_size`.
   - Updated `ColumnSize::compacted` (returns `true` for `CompactedListDictionary`), `fixed_row` (`None`), `max_row` (max of `per_row`), and `rows(start, end)` (sum of `per_row[start..end]`).
   - Added 3 unit tests (`nested_dictionary_repeated_within_group_is_compacted`, `nested_dictionary_shared_across_groups_stays_shared`, `sliced_and_nullable_nested_dictionaries`) and tightened an existing `max_row` assertion.

2. **`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt` (`+42 / -0`)**
   - Added end-to-end regression tests under `memory_limit = '24M'` for `target_partitions = 1` and `target_partitions = 2` (500K rows, 10 repeats/value, 1000-byte strings), plus an `EXPLAIN ANALYZE` check asserting spill occurs in `MB`.

---

## 3. Solution Design & Implementation Details

### 3.1 `ColumnSize` Dispatch

- `DataType::List(_)` and `DataType::LargeList(_)` call `list_column_size(offsets, len, nulls, values)`. If `values` is a `Dictionary`, it invokes `list_dictionary_column_size`; on `Err(key_width)` (shared or empty), it falls back to `ColumnSize::List(offsets, Box::new(ColumnSize::Fixed(key_width)))`.
- `DataType::FixedSizeList(_, size)` handles sliced arrays accurately by computing `base = list.offset() * size` and passing `|row| (base + row * size, base + (row + 1) * size)` with `offset_width = 0`. On `Err(key_width)`, it falls back to `Self::FixedSizeList(size, Box::new(Self::Fixed(key_width)))`.

### 3.2 Single-Pass Row-Deduplicated Counting (`list_dictionary_column_size`)

1. **Guards**: Returns `Err(key_width)` immediately if `num_values == 0 || num_rows == 0 || num_rows >= u32::MAX as usize`.
2. **Epoch-tagged deduplication without per-row allocations**:
   - Allocates `last_seen = vec![u32::MAX; num_values]` once, tagging each dictionary value with `tag = row as u32` when first seen in `row`.
   - Sets threshold `max_refs = 2usize.saturating_mul(num_values)`.
   - Uses `downcast_integer_array!` to dispatch over all Arrow dictionary key integer types.
3. **Per-row scan with early exit**:
   - Starts each row with `bytes = offset_width + (end - start) * key_width`.
   - Skips child keys if the list row itself is null (`nulls.is_some_and(|n| n.is_null(row))`).
   - For each valid key `v = keys.value(idx).as_usize()`: if `last_seen[v] != tag`, sets `last_seen[v] = tag`, increments `row_value_refs`, returns `Err(key_width)` immediately if `row_value_refs >= max_refs`, and adds `values_size.rows(v, v + 1)` to `bytes`.
4. **Complexity**: $O(N_{\text{keys}} + N_{\text{values}})$ worst-case time with early exit at $2 \cdot N_{\text{values}}$ cross-row references; $4 \cdot N_{\text{values}}$ temporary scratch bytes and $8 \cdot N_{\text{rows}}$ retained `per_row` bytes.

---

## 4. Challenges, Trade-offs & Evolution

During review, `@adriangb`'s instrumentation uncovered **two distinct, compounding issues**:

1. **Multi-partition `Final` stage in-memory bloat (`target_partitions = 4`)**:
   - `ArrayAggGroupsAccumulator::evaluate` calls `interleave`, which concatenates source dictionaries without pruning unreferenced entries.
   - Instrumented numbers on `main`: `dict_values = 50,062`, only `12,500` referenced (**25.0%**), `101.5 MB` in memory, `389 MB` spilled across 8 spills. Pruning unreferenced dictionary entries in `ArrayAggGroupsAccumulator::evaluate` (via `garbage_collect_any_dictionary`) fixes this 2x–4x in-memory bloat.
2. **Single-partition `Single` stage chunking failure (`target_partitions = 1`)**:
   - Instrumented numbers on `main`: **100%** of dictionary values are referenced (`22,965 / 22,965`, `24.1 MB`), leaving nothing for accumulator pruning to remove.
   - The reason each spill file had only 1 chunk (`32/32` rows) on `main` was precisely because `SpilledRowSizes` saw `keys >= 2 * values`, returned `compacted_cols = []`, and counted only 4-byte keys — tricking `sorts::stream` into believing all 32 groups fit under `max_batch_bytes = 1 MB` and writing one 24 MB chunk per spill file. On replay, reading 3 spill files concurrently hit `ResourcesExhausted` (`45.9 MB > 24 MB`).
   - With this PR's `SpilledRowSizes` fix, each spill file is split into ~1 MB compacted chunks and replay completes comfortably within 24 MB.

Both fixes are complementary: `SpilledRowSizes` is required for 100%-referenced single-partition spilling, while `ArrayAggGroupsAccumulator::evaluate` dictionary pruning is needed to eliminate multi-partition in-memory bloat.

---

## 5. Reviewer Comments & Discussion

1. **`@adriangb` (2026-12-02)**:
   - Logged the spill writer on `main` while running the SLT query and observed only 1 chunk per spill file (so the dictionary was not being re-sent across chunks), but each `ARRAY_AGG` state batch carried ~50k dictionary values while referencing only ~12.5k (~1/4, one per partition).
   - Hypothesized that `interleave` in `ArrayAggGroupsAccumulator::evaluate` concatenates source dictionaries without pruning, and noted that replay hit `ResourcesExhausted`, indicating in-memory bloat as well.
   - Suggested checking whether pruning the dictionary after `interleave` or basing `should_compact` on actually referenced values would fix both memory and spill.

2. **`@warrenzhu25` (2026-12-03)**:
   - Instrumented `main` at `target_partitions = 1, 2, 4` and reported concrete measurements confirming **both** effects:
     - `target_partitions = 4` (`Final`): `12,500 / 50,062` referenced (`25.0%`), `101.5 MB` in memory, `389 MB` across 8 spills — fixable via `garbage_collect_any_dictionary` in `ArrayAggGroupsAccumulator::evaluate`.
     - `target_partitions = 1` (`Single`): `22,965 / 22,965` referenced (`100%`, `24.1 MB`), where `SpilledRowSizes` undercounting caused 1 × 24 MB chunk per spill file and replay OOM (`45.9 MB > 24 MB`).
   - Asked `@adriangb` whether to include `ArrayAggGroupsAccumulator` dictionary pruning in this PR or as a separate follow-up PR.

---

## 6. Test Coverage & Verification

### 6.1 Unit Tests (`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`)

`cargo test -p datafusion-physical-plan spilled_row_sizes` (14/14 passing):
- **`nested_dictionary_repeated_within_group_is_compacted`**: 2 list rows, each repeating its own dictionary value 4 times (1 referencing row/value < 2). Verifies `compacted_columns() == [0]` and exact per-row sizes (`offset + 4*key + distinct_value_bytes`).
- **`nested_dictionary_shared_across_groups_stays_shared`**: 2 list rows both referencing all values (2 referencing rows/value). Verifies `compacted_columns().is_empty()` and key-only sizing (`offset + 2*key`).
- **`sliced_and_nullable_nested_dictionaries`**: Covers sliced `List<Dictionary>` with a null list row and null dictionary key, plus sliced `FixedSizeList<Dictionary>` verifying `base = list.offset() * size`.
- Updated existing `max_row` assertion to reflect the tighter exact bound (`4 + 28 + 13` vs. `4 + 2 * 38`).

### 6.2 End-to-End SQL Logic Tests (`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt`)

`cargo test --test sqllogictests -- aggregate_memory_spill`:
- Verified `ARRAY_AGG` over 500K rows of 1000-byte dictionary strings repeating 10 times per group under `memory_limit = '24M'` for both `target_partitions = 1` (with `EXPLAIN ANALYZE` asserting `spilled_bytes=... MB`) and `target_partitions = 2`.
- Passed `cargo fmt --all`, `cargo clippy -p datafusion-physical-plan --all-targets -- -D warnings`, and CI `Rust (fork)`.
