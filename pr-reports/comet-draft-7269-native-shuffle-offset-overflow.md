# Comet Draft PR Report: Native Shuffle Writer Offset Overflow Retry & Oversized Block Splitting (#7269)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `native-shuffle-offset-overflow` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | [apache/datafusion-comet#7269](https://github.com/apache/datafusion-comet/issues/7269) (part of `#7267`; continues JVM shuffle work in `#7787` / `#7809`) |
| **Commits** | 1 commit: `a7acb4fba27322632f7e12d51877eae5878646cf` — `fix(shuffle): retry with fewer rows on offset overflow and split oversized blocks` |
| **Changed Files & Diff Stats** | 3 files changed, 513 insertions(+), 75 deletions(-) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

上游 Issue [apache/datafusion-comet#7269](https://github.com/apache/datafusion-comet/issues/7269)（隶属 `#7267`）指出，Comet 的 Native Shuffle Writer 在构建和写出输出批次时仅按**行数（`batch_size`）**限流，未考虑单列或整批的字节大小，导致在处理包含大字符串/大二进制（如单值数百 KiB）或数据倾斜的表时，会在三个位置直接失败：

1. **分区收集阶段（`partitioned_batch_iterator.rs`）**：
   - `RowIterator` 使用 `interleave_record_batch` / `interleave_shuffle_batches` 或 `concat_slices` 收集一个输出分区的行；
   - `RunIterator`（用于按连续区间输出行的分区策略，如 positional round robin `PartitionIndices::Runs`）使用 `concat_slices` 合并连续切片。
   - 即使每个输入 batch 自身未溢出，跨多个输入 batch 收集同一分区的大行后，某个 `Utf8`/`Binary`/`List`/`Map` 列的 i32 offset 可能超过 2 GiB（`i32::MAX`），直接抛出 `ArrowError::OffsetOverflowError` 导致 Task 失败。DataFusion 内部的 `retry_interleave` 是私有函数，Comet 无法直接调用。
2. **小批合并阶段（`buf_batch_writer.rs`）**：
   - `BufBatchWriter` 使用 Arrow 的 `BatchCoalescer` 将小于 `batch_size` 的批次合并后再序列化；合并同样只按行数上限控制，累积的变长列字节可能超过 `i32::MAX` 触发 offset 溢出。
3. **单块编码体积上限（`shuffle_block_writer.rs` & `buf_batch_writer.rs`）**：
   - 一个 Shuffle Block 对应一个 `RecordBatch`；压缩/编码后若单个 block 载荷长度超过 `i32::MAX` 字节（即使单列没有发生 offset 溢出，多列合计也可能超限），`ShuffleBlockWriter` 会直接报错 `"Shuffle block size ... exceeds maximum size"`。单分区直通路径（single-partition）也会将输入大 batch 作为一个 block 写出而踩中此限制。

Reader 端本身已经支持单个分区包含任意数量的 Shuffle Block，因此只需在 Writer 侧做自适应拆批与重试，即可在不改变协议和 Reader 的前提下根治这三类失败。

## 2. 核心改动总览

| 文件路径 | 变更类型 | 变更行数 | 核心职责 |
| :--- | :--- | :--- | :--- |
| `native/shuffle/src/partitioners/partitioned_batch_iterator.rs` | 修改 | +144 / -30 | 新增通用 `retry_on_offset_overflow` 折半重试辅助函数；接入 `RowIterator` 与 `RunIterator`（抽取无副作用的 `collect_run_slices`）；新增 2 个单元测试 |
| `native/shuffle/src/writers/buf_batch_writer.rs` | 修改 | +306 / -25 | 为 `BatchCoalescer` 增加 i32-offset 字节预算（`DEFAULT_MAX_COALESCE_BYTES`、`batch_i32_offset_bytes`、`array_i32_offset_bytes`）与大 batch 直通；在 `write_batch_to_buffer` 中遇 `TooLarge` 时回滚 `scratch` 并二分拆批写出；新增 2 个单元测试 |
| `native/shuffle/src/writers/shuffle_block_writer.rs` | 修改 | +63 / -20 | 新增 `WriteBlockOutcome` 枚举、`block_too_large_error` 与 `try_write_batch(..., max_block_size)`，支持向调用方返回 `TooLarge(ipc_length)` 而非直接报错 |

## 3. 解决方案与实现细节

### 3.1 分区收集阶段的 Offset Overflow 折半重试（`partitioned_batch_iterator.rs`）

1. **通用重试辅助函数 `retry_on_offset_overflow`**：
   ```rust
   fn retry_on_offset_overflow<F>(
       mut len: usize,
       mut build: F,
   ) -> Result<(RecordBatch, usize), ArrowError>
   where
       F: FnMut(usize) -> Result<RecordBatch, ArrowError>,
   {
       loop {
           match build(len) {
               Ok(batch) => return Ok((batch, len)),
               Err(ArrowError::OffsetOverflowError(_)) if len > 1 => {
                   len /= 2;
               }
               Err(e) => return Err(e),
           }
       }
   }
   ```
   - 仅在 `ArrowError::OffsetOverflowError` 且 `len > 1` 时折半重试；
   - 若单行（`len == 1`）仍溢出，或遇到其他 `ArrowError`，立即原样返回错误，绝不死循环也不误重试非溢出错误。

2. **`RowIterator::next` 接入**：
   - 将原本的 `has_long_runs` + `concat_slices` 分支以及 `interleave_shuffle_batches` / `interleave_record_batch` 分支整体包入 `retry_on_offset_overflow(full_chunk.len(), |len| { let chunk = &full_chunk[..len]; ... })`。
   - 成功返回 `Ok((batch, consumed))` 后，将原先的 `self.pos = indices_end` 改为 **`self.pos += consumed`**，未消费的后半段索引自然留在下一次 `next()` 调用中按原顺序继续发出。

3. **`RunIterator::next` 接入与状态回滚保护**：
   - 新增 `RunIterator::collect_run_slices(&mut self, max_rows: usize) -> (usize, usize, u32)`：从当前 `(self.pos, self.consumed)` 向上最多收集 `max_rows` 行切片写入 `self.chunk_scratch`，返回 `(rows, end_pos, end_consumed)`，**不修改 `self.pos` 和 `self.consumed`**。
   - 在 `RunIterator::next` 中先按 `self.batch_size` 收集，再调用 `retry_on_offset_overflow(available_rows, |len| { ... })`：若发生重试（`len < available_rows`），重新调用 `self.collect_run_slices(len)` 更新局部 `(end_pos, end_consumed)` 后再 `concat_slices`。
   - 仅当最终 `Ok((batch, _))` 时才提交 `self.pos = end_pos; self.consumed = end_consumed;`。

### 3.2 Coalescer 字节预算保护（`buf_batch_writer.rs`）

1. **递归估算 i32-offset 列的保守字节/元素上界**：
   - `batch_i32_offset_bytes(batch)` 取所有列中 `array_i32_offset_bytes` 的最大值。
   - `array_i32_offset_bytes(array)` 覆盖所有含 32-bit offset 的 Arrow 类型：
     - `DataType::Utf8` / `DataType::Binary`：`(offsets[len] - offsets[0]) as usize`；
     - `DataType::List(_)`：先将子数组切片为 `list.values().slice(start, elems)`，取 `elems.max(array_i32_offset_bytes(values))`（同时约束 List 自身的 i32 元素个数偏移与嵌套子列的字节偏移）；
     - `DataType::LargeList(_)` / `DataType::FixedSizeList(_, _)`：递归检查 `values()`；
     - `DataType::Map(_, _)`：切片 `map.entries().slice(start, entries)`，取 `entries.max(array_i32_offset_bytes(&sliced))`；
     - `DataType::Struct(_)`：取所有子列的最大值；
     - `DataType::Dictionary(_, _)`：递归检查 `dict.values()`；
     - 其余定长/大偏移类型返回 `0`。

2. **写入前预刷出与大 Batch 直通逻辑（`BufBatchWriter::write`）**：
   - 新增常量 `DEFAULT_MAX_COALESCE_BYTES: usize = i32::MAX as usize` 以及字段 `coalesced_bytes`、`max_coalesce_bytes`（默认 `i32::MAX`，便于单元测试注入小阈值）。
   - 若 `coalescer.get_buffered_rows() > 0 && self.coalesced_bytes.saturating_add(incoming_bytes) > self.max_coalesce_bytes`：先调用 `coalescer.finish_buffered_batch()?` 刷出已缓存的行并清空 `coalesced_bytes = 0`。**注意**：用 `get_buffered_rows() > 0` 而非 `coalesced_bytes > 0` 判断，确保当已缓存批次全是空字符串（0 字节）而新 batch 本身超过预算时，仍会先刷出旧行以严格保持行顺序。
   - 若 `coalescer.get_buffered_rows() == 0 && incoming_bytes >= self.max_coalesce_bytes`（`bypass_for_bytes`）：跳过 `BatchCoalescer` 直接将该 batch 送入 `write_batch_to_buffer`，避免无谓拷贝与溢出。
   - 在 `flush()` 中同步将 `self.coalesced_bytes = 0`。

### 3.3 超大 Shuffle Block 自动二分拆块（`shuffle_block_writer.rs` + `buf_batch_writer.rs`）

1. **`ShuffleBlockWriter` 返回结构化结果（`shuffle_block_writer.rs`）**：
   - 新增 `pub(crate) enum WriteBlockOutcome { Written(usize), TooLarge(u64) }` 和 `pub(crate) fn block_too_large_error(ipc_length: u64, max_size: u64) -> DataFusionError`。
   - 将内部方法 `write_batch_with_codec_limits` 重构为 `write_batch_with_limits(..., max_block_size: u64) -> Result<WriteBlockOutcome>`。当编码后 `ipc_length > max_block_size` 时，停止 `ipc_time` 计时器并返回 `Ok(WriteBlockOutcome::TooLarge(ipc_length))`。
   - 暴露 `pub(crate) fn try_write_batch(..., max_block_size: u64) -> Result<WriteBlockOutcome>`；原有 `write_batch` 和 `write_batch_for_rss` 继续保持 `max_size = i32::MAX as u64`，遇 `TooLarge` 返回 `Err(block_too_large_error(...))`。

2. **`BufBatchWriter::write_batch_to_buffer` 递归拆批（`buf_batch_writer.rs`）**：
   - 在 `BufBatchWriter` 上增加 `max_block_size: u64`（默认 `i32::MAX as u64`）。
   - 写入前记录 `prev_len = scratch.len()`，调用 `try_write_batch(..., self.max_block_size)`。
   - 若返回 `WriteBlockOutcome::TooLarge(ipc_length)`：
     1. 回滚 `scratch`：`scratch.truncate(prev_len); scratch.shrink_to(prev_len.max(self.buffer_max_size));`（及时释放因编码超大 batch 而临时扩充的 `Vec` 容量，避免内存驻留）；
     2. 若 `batch.num_rows() <= 1`，无法继续拆分，返回 `Err(block_too_large_error(ipc_length, self.max_block_size))`；
     3. 否则在 `mid = batch.num_rows() / 2` 处零拷贝切片为左右两半，依次递归调用 `write_batch_to_buffer` 并返回 `Ok(left + right)`。
   - 由于多分区与单分区路径均通过 `BufBatchWriter` 落盘，单分区直通大 batch 的超限问题也一并解决。

## 4. 遇到的问题、权衡与演进过程

- **行顺序保证（空字符串边界情况）**：
  如果 `BatchCoalescer` 中先缓存了一批全为空字符串的 batch（`get_buffered_rows() == 2` 但 `coalesced_bytes == 0`），紧接着来了一个自身超过 `max_coalesce_bytes` 的大 batch：如果绕过 `coalescer` 直接写大 batch，就会导致行顺序颠倒。代码显式先判断 `coalescer.get_buffered_rows() > 0` 并强制 flush，再决定是否 `bypass_for_bytes`，并在测试中专门构造了该用例。
- **`scratch` 缓冲区的内存回收**：
  编码超大 block 失败并 `truncate(prev_len)` 后，若不调用 `shrink_to(prev_len.max(self.buffer_max_size))`，`scratch` 的堆容量会永久停留在 >2 GiB 级别，容易引发后续 OOM。`shrink_to` 在不破坏正常 `buffer_max_size` 复用能力的前提下释放了尖峰内存。
- **端到端 Spark 测试尚未包含在本提交中**：
  Issue `#7269` 的测试计划中除了 3 类 Rust 单元测试外，还提到了 Spark 侧大 binary 列 `repartition` 的端到端对比测试；当前草稿提交已完整实现全部 3 处 Rust 修复与 4 个高覆盖度 Rust 单元测试，Spark E2E 测试可在提交 PR 前补充。

## 5. Review 评论与社区讨论

- **上游 Issue `#7269` 讨论**：
  - Issue 清晰拆解了 3 个触发点（`partitioned_batch_iterator.rs`、`buf_batch_writer.rs`、`shuffle_block_writer.rs`），指出 Celeborn 和 JVM Shuffle 不在本 Issue 范围内，Reader 端无需改动，并建议抽取可注入故障的辅助函数进行单元测试。
  - 作者 `warrenzhu25` 在 `#7269` 下留言认领（延续此前 JVM Shuffle 的 `#7787` / `#7809`），列出的 4 步实施计划与本分支改动高度一致。
- **PR 状态**：当前分支 `native-shuffle-offset-overflow` 尚未提交上游 PR，暂无社区 Review 评论。

## 6. 测试覆盖与性能验证

本提交新增了 4 个针对性 Rust 单元测试，覆盖所有核心边界与错误路径：

1. **`partitioned_batch_iterator.rs::tests::retry_on_offset_overflow_halves_and_preserves_order`**：
   - 构造 17 个 `i32` 值，每次按 8 行分块，注入当 `len > 3` 时返回 `ArrowError::OffsetOverflowError(len)` 的闭包，断言所有 17 行以严格原顺序在超过 3 个小批次中完整输出。
2. **`partitioned_batch_iterator.rs::tests::retry_on_offset_overflow_propagates_single_row_and_other_errors`**：
   - 验证所有长度均返回 `OffsetOverflowError` 时，最终折半到 `len == 1` 后返回 `OffsetOverflowError(1)`；
   - 验证非溢出错误（`InvalidArgumentError`）仅调用 1 次即直接透传，不触发重试。
3. **`buf_batch_writer.rs::tests::coalescer_flushes_before_exceeding_byte_budget`**：
   - 设置 `max_coalesce_bytes = 30`，依次写入 `["", ""]`（0 字节）、2×20 字节（自身超预算）、2×10 字节、2×10 字节 共 4 个 batch；解码输出的所有 Shuffle Block，断言产出 4 个独立 block 且全部 8 行字符串顺序完全一致。
4. **`buf_batch_writer.rs::tests::oversized_block_splits_into_multiple_blocks_and_single_row_errors`**：
   - 构造 8 行每行 128 字节的 `BinaryArray`，先测量 2 行 block 大小作为 `max_block_size`，写入 8 行 batch 后断言拆分为 `>= 4` 个 block、每个 block 长度 `<= max_block_size` 且解码后数据与原始 8 行逐字节一致；
   - 将 `max_block_size` 设为 16 并写入单行 128 字节 batch，断言返回包含 `"exceeds maximum size"` 的错误且 `tiny_scratch` 已正确清空。

---

# English Report

## 1. Background & Problem Statement

Upstream issue [apache/datafusion-comet#7269](https://github.com/apache/datafusion-comet/issues/7269) (part of `#7267`) describes three places where Comet's native shuffle writer bounds output batches only by row count (`batch_size`) rather than byte size, causing task failures on wide/large string or binary columns (especially under skew):

1. **Partition gather/concat (`partitioned_batch_iterator.rs`)**: Both `RowIterator` (`interleave_record_batch` / `interleave_shuffle_batches` / `concat_slices`) and `RunIterator` (`concat_slices` for `PartitionIndices::Runs`) can assemble a batch whose 32-bit offset buffer overflows `i32::MAX` (2 GiB), raising `ArrowError::OffsetOverflowError` without retrying. (DataFusion's `retry_interleave` is private.)
2. **Coalescing (`buf_batch_writer.rs`)**: `BufBatchWriter` coalesces small batches via Arrow's `BatchCoalescer` up to `batch_size` rows without tracking variable-length byte accumulation, risking `OffsetOverflowError` inside the coalescer.
3. **Oversized shuffle blocks (`shuffle_block_writer.rs` & `buf_batch_writer.rs`)**: `ShuffleBlockWriter` rejects any encoded block exceeding `i32::MAX` bytes—even if no single column overflowed i32 offsets (and including single-partition passthrough batches).

Because the shuffle reader already supports an arbitrary number of blocks per partition, all three limits can be solved purely on the writer side without protocol or reader changes.

## 2. Overview of Key Changes

| File Path | Change Type | Diff Stats | Summary |
| :--- | :--- | :--- | :--- |
| `native/shuffle/src/partitioners/partitioned_batch_iterator.rs` | Modified | +144 / -30 | Added `retry_on_offset_overflow` halving helper; wired into `RowIterator` and `RunIterator` (with side-effect-free `collect_run_slices`); added 2 unit tests |
| `native/shuffle/src/writers/buf_batch_writer.rs` | Modified | +306 / -25 | Added i32-offset byte-budget tracking/flushing (`DEFAULT_MAX_COALESCE_BYTES`, `batch_i32_offset_bytes`, `array_i32_offset_bytes`) and large-batch bypass; added recursive halving on `WriteBlockOutcome::TooLarge` with scratch rollback/shrink; added 2 unit tests |
| `native/shuffle/src/writers/shuffle_block_writer.rs` | Modified | +63 / -20 | Added `WriteBlockOutcome`, `block_too_large_error`, and `try_write_batch(..., max_block_size)` to return `TooLarge(ipc_length)` cleanly |

## 3. Solution Design & Implementation Details

### 3.1 Halving Retry on Offset Overflow (`partitioned_batch_iterator.rs`)
- **`retry_on_offset_overflow<F>(mut len: usize, mut build: F) -> Result<(RecordBatch, usize), ArrowError>`**: Calls `build(len)`; on `Err(ArrowError::OffsetOverflowError(_)) if len > 1`, halves `len /= 2` and retries. Propagates single-row overflow (`len == 1`) and all non-overflow errors immediately.
- **`RowIterator::next`**: Wraps both the `has_long_runs` (`concat_slices`) path and the `interleave_shuffle_batches`/`interleave_record_batch` gather path inside `retry_on_offset_overflow`. Advances `self.pos += consumed` instead of `self.pos = indices_end`, leaving unconsumed rows for subsequent `next()` calls in order.
- **`RunIterator::next`**: Extracted `collect_run_slices(&mut self, max_rows: usize) -> (usize, usize, u32)`, which populates `self.chunk_scratch` without mutating `self.pos`/`self.consumed`. On retry (`len < available_rows`), re-collects slices for `len` rows; commits `self.pos = end_pos; self.consumed = end_consumed;` only once `concat_slices` succeeds.

### 3.2 Coalescer Byte-Budget Enforcement (`buf_batch_writer.rs`)
- **`batch_i32_offset_bytes` & `array_i32_offset_bytes`**: Recursively computes a conservative upper bound on the maximum i32-offset buffer growth across all columns:
  - `Utf8` / `Binary`: `offsets[len] - offsets[0]`
  - `List(_)`: slices `values` to `[start..start+elems]` and takes `elems.max(array_i32_offset_bytes(values))`
  - `LargeList(_)` / `FixedSizeList(_, _)`: recurses on `values()`
  - `Map(_, _)`: slices `entries` to `[start..start+entries]` and takes `entries.max(array_i32_offset_bytes(&sliced))`
  - `Struct(_)`: max across child columns
  - `Dictionary(_, _)`: recurses on `dict.values()`
- **`BufBatchWriter::write`**:
  - Tracks `coalesced_bytes` against `max_coalesce_bytes` (default `DEFAULT_MAX_COALESCE_BYTES = i32::MAX as usize`).
  - Before pushing a new batch, if `coalescer.get_buffered_rows() > 0 && self.coalesced_bytes.saturating_add(incoming_bytes) > self.max_coalesce_bytes`, flushes buffered rows (`finish_buffered_batch()`) and resets `coalesced_bytes = 0`.
  - If `coalescer.get_buffered_rows() == 0 && incoming_bytes >= self.max_coalesce_bytes`, sets `bypass_for_bytes = true` and writes `batch` directly via `write_batch_to_buffer` after draining `completed`.
  - Resets `coalesced_bytes = 0` in `flush()`.

### 3.3 Oversized Shuffle Block Splitting (`shuffle_block_writer.rs`, `buf_batch_writer.rs`)
- **`shuffle_block_writer.rs`**:
  - Added `WriteBlockOutcome::{Written(usize), TooLarge(u64)}` and `block_too_large_error`.
  - Generalized `write_batch_with_codec_limits` into `write_batch_with_limits(..., max_block_size: u64) -> Result<WriteBlockOutcome>`, returning `Ok(WriteBlockOutcome::TooLarge(ipc_length))` when `ipc_length > max_block_size`.
  - Added `try_write_batch(..., max_block_size: u64)` while preserving existing `write_batch` and `write_batch_for_rss` signatures and error semantics.
- **`buf_batch_writer.rs`**:
  - Added `max_block_size: u64` (default `i32::MAX as u64`) to `BufBatchWriter`.
  - In `write_batch_to_buffer`, records `prev_len = scratch.len()` and calls `try_write_batch`. On `WriteBlockOutcome::TooLarge(ipc_length)`:
    1. Rolls back and shrinks scratch: `scratch.truncate(prev_len); scratch.shrink_to(prev_len.max(self.buffer_max_size));`.
    2. Returns `Err(block_too_large_error(ipc_length, self.max_block_size))` if `batch.num_rows() <= 1`.
    3. Otherwise splits at `mid = batch.num_rows() / 2` and recursively writes `batch.slice(0, mid)` followed by `batch.slice(mid, batch.num_rows() - mid)`.
  - Automatically covers both multi-partition and single-partition paths.

## 4. Challenges, Trade-offs & Evolution

- **Preserving row order on 0-byte buffered batches**: Checking `coalescer.get_buffered_rows() > 0` (rather than `coalesced_bytes > 0`) guarantees that buffered empty-string batches flush before a subsequent oversized batch bypasses the coalescer, preventing out-of-order rows.
- **Reclaiming scratch memory after oversized encode**: Calling `scratch.shrink_to(prev_len.max(self.buffer_max_size))` after `truncate(prev_len)` ensures a >2 GiB temporary allocation from a rejected block does not stay pinned for the rest of the task while still keeping normal `buffer_max_size` capacity warm.
- **Remaining follow-up before upstream PR**: Issue `#7269` also suggested an end-to-end Spark repartition test with large binary values; the current draft commit implements all three Rust fixes and four unit tests, with the Spark E2E test still to be added if desired before submission.

## 5. Reviewer Comments & Discussion

- **Upstream issue `#7269`**: Detailed all three failure points, confirmed Celeborn and JVM shuffle are out of scope, noted no reader changes are required, and recommended injectable unit tests for `OffsetOverflowError` and byte-budget flushing.
- **`warrenzhu25` comment on `#7269`**: Claimed the issue (continuing from `#7787` / `#7809`) with a 4-point plan matching this branch's implementation.
- **PR status**: Not yet submitted upstream; no PR review comments yet.

## 6. Test Coverage & Verification

Four targeted Rust unit tests were added:

1. **`partitioned_batch_iterator.rs::tests::retry_on_offset_overflow_halves_and_preserves_order`**: Injects `OffsetOverflowError` for any `len > 3` over 17 rows processed in 8-row chunks; asserts all 17 values are emitted in exact order across `> 3` batches.
2. **`partitioned_batch_iterator.rs::tests::retry_on_offset_overflow_propagates_single_row_and_other_errors`**: Verifies persistent `OffsetOverflowError` terminates at `OffsetOverflowError(1)` and non-overflow errors (`InvalidArgumentError`) are never retried (`calls == 1`).
3. **`buf_batch_writer.rs::tests::coalescer_flushes_before_exceeding_byte_budget`**: Sets `max_coalesce_bytes = 30`, writes an empty-string batch followed by an oversized batch and two 20-byte batches; decodes all written blocks and verifies 4 separate blocks with all 8 rows in exact order.
4. **`buf_batch_writer.rs::tests::oversized_block_splits_into_multiple_blocks_and_single_row_errors`**: Measures a 2-row binary block as `max_block_size`, writes an 8-row batch and verifies `>= 4` valid blocks each `<= max_block_size` decoding back to the exact original 8 rows; then verifies a single row exceeding `max_block_size = 16` errors with `"exceeds maximum size"` and leaves `scratch` empty.
