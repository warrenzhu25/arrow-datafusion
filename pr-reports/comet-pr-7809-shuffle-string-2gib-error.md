# Apache DataFusion Comet PR #7809: Return an Error Instead of Panicking When Shuffle Strings Pass 2 GiB

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **PR URL** | https://github.com/apache/datafusion-comet/pull/7809 |
| **Branch** | `shuffle-checked-string-append` → `main` (stacked on #7787) |
| **Status** | OPEN (Draft / stacked on #7787 until #7787 merges) |
| **Author** | Warren Zhu (`warrenzhu25`) |
| **Created / Updated** | 2026-12-01 / 2026-12-01 |
| **Linked Issues** | Closes #7803; Follow-up to #7787 & #7497; Part of #7267 |
| **Changed Files & Diff Stats** | 6 files total stacked on #7787 (+786 / -55); **PR #7809 unique delta (commit `0e36d13b`)**: 2 files (`native/shuffle/src/spark_unsafe/list.rs`, `native/shuffle/src/spark_unsafe/row.rs`), ~+170 / -18 |
| **Commits (4 stacked; 1 new)** | 1–3. Commits from PR #7787 (`fa4add49`, `2c24fc5a`, `c44cb99c`)<br>4. **`0e36d13b`** — `fix: return an error instead of panicking when shuffle strings pass 2 GiB` |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

本 PR 是 **PR #7787** 的直接后续，用于关闭 **#7803**（`JVM columnar shuffle panics on a single row whose string decodes past 2 GiB`），同时也是 Epic **#7267**（Native 算子 Arrow 2 GiB 偏移溢出治理）中“消除 JNI 边界 panic”防线的关键一环。

### 1.1 #7787 之后的最后一块盲区

PR #7787 通过以下机制防止了绝大多数 JVM Columnar Shuffle 偏移溢出：
- 对含字符串的 Schema 实施 3× 行字节权重，使多行批次总解码大小保持在 ~1 GiB 以内；
- 当编码后 IPC Block 超过 `i32::MAX` 时，将多行批次折半重试。

然而，批次切分必须保证**首行必收**（`rows == 0`），否则无法向前推进。当**单个 `UnsafeRow`** 中包含大约 716 MiB 以上几乎全是无效 UTF-8 字节（如 `0xff`）的字符串时：
1. `UnsafeRow` 本身合法（小于 `i32::MAX` 字节）；
2. 但 `get_string` 在解码时会将每个无效字节替换为 3 字节的 `U+FFFD`，导致**这一行的解码字符串超过 2 GiB（`i32::MAX` 字节）**；
3. Arrow 的 `StringBuilder::append_value` / `StringDictionaryBuilder::append_value` 在偏移溢出时会直接 **panic（`byte array offset overflow`）**；
4. 此时尚未生成 IPC Block，无法拆分，且单行本身也不可拆分；
5. 更严重的是，Rust panic 若逃逸 JNI 边界进入 JVM 属于**未定义行为（UB）**。

由于单值超 2 GiB 的字符串在 Arrow `Utf8` 中根本无法表示（改用 `LargeUtf8` 会破坏所有下游 Shuffle Reader 的 Schema 契约），合理的行为是**在追加前捕获溢出，对多行批次折半重试，对单行返回清晰的 `CometError::Internal` 错误而非 panic**。

---

## 2. 核心改动总览

本 PR 堆叠在 #7787 之上，**新增 commit `0e36d13b`** 仅改动 2 个核心 Rust 文件：

| 文件路径 | 改动摘要 |
| :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | 新增 `append_string`、`offset_overflow_bytes`、`SortedRowEncoder::capacity` 字段及 `reset_builders`；扩展 `append_field_to_builder!`、`process_field!`、`append_column_to_builder!` 宏以支持可选 `?` 错误传播；为顶层普通字符串、字典字符串及嵌套 struct（行主序与列主序）全面接入溢出检查；在 `SortedRowEncoder::encode_batch` 中统一处理 `OffsetOverflowError`（单行报错、多行重置 builder 后二分重试）；新增与扩展全尺寸回归测试 |
| `native/shuffle/src/spark_unsafe/list.rs` | 扩展 `add_values!` 宏支持可选 `?`；在 `DataType::Utf8` 分支中将 `builder.append_value(values.get_string(idx))` 替换为 `append_string(builder, &values.get_string(idx))`（同时覆盖 List 与 Map 嵌套字符串元素） |

---

## 3. 解决方案与实现细节

### 3.1 `append_string`：零 panic 的受检字符串追加

在 `native/shuffle/src/spark_unsafe/row.rs` 中新增 `pub(super) fn append_string`：

```rust
pub(super) fn append_string(builder: &mut StringBuilder, value: &str) -> Result<(), CometError> {
    let bytes = builder.values_slice().len() + value.len();
    if bytes > i32::MAX as usize {
        return Err(ArrowError::OffsetOverflowError(bytes).into());
    }
    builder.append_value(value);
    Ok(())
}
```

- 在调用 Arrow 的 `builder.append_value(value)` 之前，先读取当前值缓冲区已用字节数 `builder.values_slice().len()` 并加上 `value.len()`；
- 一旦超过 `i32::MAX as usize`，立即返回 `CometError::Arrow { source: ArrowError::OffsetOverflowError(bytes) }`，彻底避免 Arrow 内部 panic。

### 3.2 字典字符串构造器的保守边界追踪

在 `append_columns` 的 `DataType::Utf8` 分支中，当 `prefer_dictionary_ratio > 1.0` 时使用 `StringDictionaryBuilder<Int32Type>`。由于 Arrow 的 `StringDictionaryBuilder` **未对外暴露其底层去重值缓冲区的当前长度**，实现采用了一个轻量级保守上界：

```rust
let mut appended = 0_usize;
append_column_to_builder!(
    StringDictionaryBuilder<Int32Type>,
    |builder: &mut StringDictionaryBuilder<Int32Type>,
     row: &SparkUnsafeRow,
     idx| {
        let value = row.get_string(idx);
        appended += value.len();
        if appended > i32::MAX as usize {
            return Err(CometError::from(ArrowError::OffsetOverflowError(appended)));
        }
        builder.append_value(value);
        Ok(())
    },
    ?
);
```

- 累计所有追加字符串的字节数 `appended`（包含重复值），严格构成底层字典值缓冲区的上界；
- 若单行超 2 GiB 必触发溢出错误；若多行累加触发，则交由 `encode_batch` 折半重试（即便原本字典有重复值，拆成较小批次后依然安全且语义完全一致）。

### 3.3 零侵入的宏扩展设计（覆盖全部 5 条字符串写入路径）

为避免把所有非字符串类型（Int、Float、Decimal、Binary 等）的闭包都强行改写为返回 `Result`，本 PR 巧妙地为所有 append 宏添加了**可选尾部 `?`（或可选自定义 append 函数）**：

1. **`append_column_to_builder!`**（`row.rs`，顶层普通与字典字符串列）：
   `($builder_type:ty, $accessor:expr $(, $try:tt)?)` → 调用处 `$accessor(element_builder, &row, column_idx)$($try)?;`
2. **`append_field_to_builder!`**（`row.rs` 中 `append_field`，行主序 struct 字段，用于嵌套在 List/Map 中的 struct）：
   `($builder_type:ty, $accessor:expr $(, $try:tt)?)` → `$accessor(field_builder)$($try)?;`
3. **`process_field!`**（`row.rs` 中 `append_nested_struct_fields_field_major`，列主序顶层 struct 字段）：
   引入内部规则 `@append`，默认分支继续调用 `$builder.append_value($value)`，仅 `DataType::Utf8` 传入 `; append_string` 走 `$append($builder, &$value)?`。
4. **`add_values!`**（`list.rs` 中 `append_to_builder`，覆盖 List 元素与 Map 的 key/value 元素，因为 Map 底层委托给 `list::append_to_builder`）：
   `($builder_type:ty, $add_value:expr, $add_null:expr $(, $try:tt)?)` → `$add_value(builder, array, idx)$($try)?;`

由此，**所有其他类型的代码生成与机器码完全不变**，仅 `DataType::Utf8` 路径增加了一次整型加法与比较。

### 3.4 `SortedRowEncoder` 溢出识别、Builder 重置与错误分级

1. **错误提取辅助函数 `offset_overflow_bytes`**：
   同时捕获来自 `append_string` / 字典检查的 `OffsetOverflowError`，以及 `encode_block` 中字典列回退 `cast` 回普通 `Utf8` 时 Arrow 返回的 `OffsetOverflowError`：
   ```rust
   fn offset_overflow_bytes(result: &Result<usize, CometError>) -> Option<usize> {
       match result {
           Err(CometError::Arrow {
               source: ArrowError::OffsetOverflowError(bytes),
           }) => Some(*bytes),
           _ => None,
       }
   }
   ```

2. **Builder 状态重置（`reset_builders`）**：
   - **关键陷阱**：当某列在第 $k$ 行追加时中途返回 `Err(OffsetOverflowError)`，前面几列已经追加了全部行、当前列追加了 $k$ 行、后续列为 0 行；在嵌套 `StructBuilder`/`ListBuilder` 中各子 builder 长度甚至不一致。如果直接复用 `self.data_builders` 去编码左半批，会导致数据错位或 Arrow 数组长度不匹配 panic。
   - 因此在 `SortedRowEncoder` 中保存 `capacity: usize`，并新增 `reset_builders(&mut self)` 重新通过 `make_builders` 构建干净的 builder 集合。

3. **`encode_batch` 统一错误处理流程**：
   - **单行溢出（`overflow == Some(bytes)` 且 `row_end - row_start == 1`）**：
     截断 `self.buffer` 至 `start`，立即返回清晰可读的 `CometError::Internal`：
     > `"A row of the JVM columnar shuffle holds string values that take {bytes} bytes in Arrow, more than one Arrow array holds (2147483647). Invalid UTF-8 in a string triples when it is decoded"`
   - **多行溢出（`overflow.is_some()` 且 `row_end - row_start > 1`）**：
     先调用 `self.reset_builders()?` 清理半成品 builder，随后与超限 Block 复用同一套逻辑：截断并 `shrink_to` 缓冲区，将 `[row_start, row_end)` 折半为 `[row_start, mid)` 和 `[mid, row_end)` 递归调用 `encode_batch`。

---

## 4. 遇到的问题、权衡与演进过程

### 4.1 关键设计权衡

1. **保留 #7787 的 ×3 字符串行权重**：
   - 虽然现在有了精确的 `append_string` 溢出检查 + 二分重试，作者刻意**保留了 #7787 的 3× 行权重**。
   - 原因：如果在此 PR 中顺带移除 ×3 权重，会改变所有字符串工作负载的 Shuffle 批次大小，影响面超出 #7803 的 bug fix 范围；同时保留 ×3 权重使受检追加的慢路径（重置 builder + 二分重编码）在正常数据上几乎永不触发。移除 ×3 权重留待后续独立 PR 评估。
2. **为何不改用 `LargeUtf8`**：
   - 改用 `LargeUtf8` 会改变 Shuffle IPC Schema，影响所有下游 Shuffle Reader 与算子契约，代价过大；对于单值解码后即超 2 GiB 的极端单行，返回明确错误是最务实的方案。
3. **堆叠开发策略**：
   - 本 PR 堆叠在 #7787 分支之上（包含其 3 个提交），PR 描述明确声明待 #7787 合入 `main` 后再 rebase 并解除 Draft 状态。
   - CI 状态显示 `CI (fork)` 失败，与 #7787 同期属于 Fork CI 环境/Maven 429 问题。

---

## 5. Review 评论与社区讨论

本 PR 目前处于堆叠等待状态（等待 #7787 合入），尚无直接行内 Review 评论。但在 Epic **#7267** 的架构讨论中，核心维护者 `@andygrove`（2026-12-03）明确肯定了本 PR 的方向：
- 将本 PR 的 checked appends 列为规划中 `native/common` 共享组件的标准模式之一（`"checked appends for our own builders, like the ones in #7809"`）；
- 强调“全库底线：任何偏移溢出都必须是 `CometNativeException` 而绝不能是 panic 或 abort，因为逃逸 JNI 的 panic 属于未定义行为”。

---

## 6. 测试覆盖与性能验证

### 6.1 新增与扩展的回归测试（`native/shuffle/src/spark_unsafe/row.rs`）

新增辅助函数 `try_write_row_partition`，方便返回 `Result<Vec<u8>, CometError>` 以断言具体错误信息：

1. **`a_single_row_whose_string_decodes_past_2_gib_fails_cleanly`**（`#[ignore]`，需数 GiB 内存，本地 `--ignored` 验证通过）：
   - 构造包含 **800 MiB 全 `0xff` 字节**的单行（解码后为 2.4 GiB `U+FFFD`，超过 `i32::MAX`）。
   - 逐一验证 **5 种不同存储位置**均返回包含 `"more than one Arrow array holds"` 的清晰错误，绝不 panic：
     1. 顶层普通字符串列（`DataType::Utf8`，`ratio = 1.0`）
     2. 顶层字典字符串列（`DataType::Utf8`，`ratio = 2.0`）
     3. 顶层结构体字段（`Struct<s: Utf8>`，走列主序 `append_nested_struct_fields_field_major`）
     4. 列表元素（`List<Utf8>`，走 `list::append_to_builder`）
     5. 列表内嵌结构体字段（`List<Struct<s: Utf8>>`，走行主序 `append_field`）
2. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`**（`#[ignore]`，扩展自 #7787）：
   - 原先断言关闭权重会 panic；现在升级为验证 **3 种配置全部成功写出且数据完整**：
     - `(BatchLimits::new(8192), ratio = 1.0)` → ≥3 个 Block（通过 ×3 行权重预防）
     - `(unweighted, ratio = 1.0)` → ≥2 个 Block（关闭行权重，验证普通字符串通过 `append_string` + `reset_builders` + 二分重试成功）
     - `(unweighted, ratio = 2.0)` → ≥2 个 Block（关闭行权重，验证字典字符串通过保守上界检查 + `reset_builders` + 二分重试成功）
3. **`blocks_past_i32_max_from_null_structs_are_split`**（`#[ignore]`）：继续通过。
4. **常规单元测试与 Scala 套件**：所有 `spark_unsafe` 测试及 `CometShuffleSuite`、`DisableAQECometShuffleSuite`、`CometShuffleChecksumDisabledSuite` 全部通过。

### 6.2 基准性能验证（`benches/row_columnar.rs`）

针对热路径中每次字符串追加新增的长度检查，作者在 `sorted_spill` 基准测试（包含字符串列）上对比了 #7787 头部提交：
- 结论：**无超出噪声范围的性能回归**。
- 测试机上基准代码自身 A/A 对比波动为 **±4% ~ 10%**；对首次运行中出现波动的单个用例进行了两次交替重测（interleaved reruns），结果分别为 **−3.9%** 与 **+4.3%**，均不具统计显著性。

---

# English Report

## 1. Background & Problem Statement

This PR is a direct follow-up to **PR #7787** and closes **#7803** (`JVM columnar shuffle panics on a single row whose string decodes past 2 GiB`) under tracking epic **#7267**.

### 1.1 The Remaining Edge Case After #7787

PR #7787 prevented multi-row offset overflows in the JVM columnar shuffle by weighting string schemas 3× against the 1 GiB row byte budget and splitting encoded IPC blocks past `i32::MAX`. However, a batch must always take its first row (`rows == 0`). Consequently, a **single `UnsafeRow`** containing ≥~716 MiB of mostly invalid UTF-8 bytes (e.g., `0xff`):
1. Is a valid `UnsafeRow` (< `i32::MAX` bytes);
2. Expands past 2 GiB when `get_string` replaces each invalid byte with the 3-byte `U+FFFD` sequence;
3. Triggers Arrow's `byte array offset overflow` **panic** inside `append_value` before any block exists to split; and
4. Causes **undefined behavior** if the panic unwinds across the JNI boundary.

Because a >2 GiB string cannot be represented in Arrow `Utf8` at all (and switching to `LargeUtf8` would break every shuffle reader's schema), the proper fix is to check bounds before appending, halve multi-row batches on overflow, and return a clear `CometError` for an unsplittable single row.

---

## 2. Overview of Key Changes

Stacked on #7787 (3 commits from #7787 + **1 new commit `0e36d13b`** touching 2 files):

| File Path | Summary of PR #7809 Unique Changes |
| :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | Added `append_string`, `offset_overflow_bytes`, `SortedRowEncoder::capacity`, and `reset_builders`; extended `append_field_to_builder!`, `process_field!`, and `append_column_to_builder!` with optional `?` propagation; wired checked appends for plain, dictionary, and nested struct strings (both row-major and field-major); updated `SortedRowEncoder::encode_batch` to return a clear error on single-row overflow and reset+halve on multi-row overflow; added and expanded full-size regression tests |
| `native/shuffle/src/spark_unsafe/list.rs` | Extended `add_values!` with optional `?` and routed `DataType::Utf8` through `append_string` (covering both List and Map elements) |

---

## 3. Solution Design & Implementation Details

### 3.1 Checked String Append (`append_string`)

```rust
pub(super) fn append_string(builder: &mut StringBuilder, value: &str) -> Result<(), CometError> {
    let bytes = builder.values_slice().len() + value.len();
    if bytes > i32::MAX as usize {
        return Err(ArrowError::OffsetOverflowError(bytes).into());
    }
    builder.append_value(value);
    Ok(())
}
```

Checks `builder.values_slice().len() + value.len() > i32::MAX as usize` before invoking Arrow's panicking `append_value`, returning `ArrowError::OffsetOverflowError(bytes)` wrapped in `CometError`.

### 3.2 Conservative Upper-Bound Tracking for Dictionary Builders

In `append_columns` (`DataType::Utf8` with `prefer_dictionary_ratio > 1.0`), `StringDictionaryBuilder<Int32Type>` does not expose its internal deduplicated values buffer length. The code tracks `let mut appended = 0_usize;` across appended values (duplicates included):
- Guarantees an upper bound on dictionary value bytes;
- Returns `ArrowError::OffsetOverflowError(appended)` before `builder.append_value(value)` can panic;
- On multi-row batches, lets `encode_batch` safely halve the batch.

### 3.3 Optional `?` Macro Extensions (Covering All 5 String Paths)

To avoid altering non-string closures or codegen:
- `append_column_to_builder!` (`row.rs`): accepts optional `, ?` for top-level plain and dictionary `Utf8` columns.
- `append_field_to_builder!` (`row.rs` → `append_field`): accepts optional `, ?` for row-major struct fields (e.g., structs nested inside lists/maps).
- `process_field!` (`row.rs` → `append_nested_struct_fields_field_major`): adds an `@append` helper rule; only `DataType::Utf8` passes `; append_string`, calling `append_string(field_builder, &value)?`.
- `add_values!` (`list.rs` → `append_to_builder`): accepts optional `, ?` for `DataType::Utf8` list elements and map keys/values.

### 3.4 Builder Reset and Overflow Handling in `SortedRowEncoder`

- **`offset_overflow_bytes`**: matches `Err(CometError::Arrow { source: ArrowError::OffsetOverflowError(bytes) })`, unifying overflows from `append_string`, dictionary tracking, and dictionary-to-plain `cast`.
- **`reset_builders`**: when an append fails mid-batch, earlier columns already hold rows and nested builders can have mismatched child lengths. Storing `capacity` on `SortedRowEncoder` allows `reset_builders()` to rebuild clean builders via `make_builders` before retrying halved slices.
- **`encode_batch` flow**:
  - **Single row (`row_end - row_start == 1`) with `Some(bytes)`**: truncates `self.buffer` to `start` and returns `CometError::Internal` stating the decoded byte count, `i32::MAX`, and that invalid UTF-8 triples when decoded.
  - **Multi-row (`row_end - row_start > 1`) with `overflow.is_some()`**: calls `self.reset_builders()?`, then shares the existing truncate + `shrink_to` + recursive halving path with oversized IPC blocks.

---

## 4. Challenges, Trade-offs & Evolution

- **Retaining #7787's 3× row weight**: Kept intentionally so valid string workloads do not change batch sizes in a bug-fix PR, and so the slow reset+split retry path rarely triggers. Removing the 3× weight is deferred to a separate change.
- **No `LargeUtf8` promotion**: Changing the shuffle schema would affect every reader; returning a clean error for an unrepresentable single >2 GiB string is the realistic boundary.
- **Stacked PR workflow**: Stacked atop #7787's 3 commits, to be rebased onto `main` and marked ready once #7787 merges.

---

## 5. Reviewer Comments & Discussion

No inline review comments have been posted yet while the PR awaits #7787's merge. However, in the epic **#7267** design discussion (2026-12-03), `@andygrove` explicitly highlighted #7809's checked appends as a core building block to standardize in `native/common` and reinforced that preventing panics from escaping JNI is a top-priority floor across all operators.

---

## 6. Test Coverage & Verification

### 6.1 Tests in `native/shuffle/src/spark_unsafe/row.rs`

1. **`a_single_row_whose_string_decodes_past_2_gib_fails_cleanly`** (`#[ignore]`, verified locally with `--ignored`):
   - Builds a single row with **800 MiB of `0xff`** (~2.4 GiB decoded as `U+FFFD`).
   - Asserts clean failure containing `"more than one Arrow array holds"` (no panic) across **5 schema placements**: plain top-level `Utf8`, dictionary top-level `Utf8` (`ratio = 2.0`), field-major `Struct<s: Utf8>`, `List<Utf8>`, and row-major `List<Struct<s: Utf8>>`.
2. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`** (`#[ignore]`, expanded from #7787):
   - Verifies 8,192 distinct 96 KiB `0xff` strings succeed under **3 configurations**: default `BatchLimits::new(8192)` (≥3 blocks via 3× weight), unweighted plain `Utf8` (`ratio = 1.0`, ≥2 blocks via checked append + reset + split), and unweighted dictionary `Utf8` (`ratio = 2.0`, ≥2 blocks via dictionary bound + reset + split).
3. **`blocks_past_i32_max_from_null_structs_are_split`** (`#[ignore]`) and all regular `spark_unsafe` tests plus `CometShuffleSuite`, `DisableAQECometShuffleSuite`, and `CometShuffleChecksumDisabledSuite` pass.

### 6.2 Benchmark Verification (`benches/row_columnar.rs`)

- Ran `sorted_spill` (includes a string column) against #7787's head: **no regression beyond noise**.
- An A/A baseline run on the test machine varied by **±4% to 10%**; two interleaved reruns of the single initially flagged case measured **−3.9%** and **+4.3%**, neither statistically significant.
