# Apache DataFusion Comet PR #7787: Cut JVM Columnar Shuffle Batches by Bytes as Well as Rows

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **PR URL** | https://github.com/apache/datafusion-comet/pull/7787 |
| **Branch** | `shuffle-row-batch-byte-budget` → `main` |
| **Status** | OPEN (APPROVED by `@sunchao` on 2026-11-30; CI fork checks in progress) |
| **Author** | Warren Zhu (`warrenzhu25`) |
| **Created / Updated** | 2026-11-29 / 2026-12-05 |
| **Labels** | `bug`, `area:shuffle` |
| **Linked Issues** | Closes #7497; Part of #7267; Follow-up #7803 (addressed in PR #7809) |
| **Changed Files & Diff Stats** | 5 files changed, +616 additions / -37 deletions |
| **Commits (3)** | 1. `51babf5f` — `fix: cut JVM columnar shuffle batches by bytes as well as rows`<br>2. `a3b8e320` — `docs: describe the JVM shuffle byte budget; drop a redundant test`<br>3. `ef67ec54` — `fix: budget string rows for invalid UTF-8 and split blocks past i32::MAX` |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

本 PR 是大型 Epic **#7267**（`[EPIC] Native operators overflow Arrow's 2 GiB offset limit on large string/binary columns`）中子问题 **#7497**（`Offset overflow - JVM columnar shuffle cuts row-to-Arrow batches by row count only`）的修复实现。

### 1.1 核心痛点

Apache Arrow 的 `Utf8` 和 `Binary` 数组使用 32 位有符号整数（`i32`）作为偏移量索引，单个批次（`RecordBatch`）中任意一列的值缓冲区上限为 `2^31 - 1` 字节（约 2 GiB）。

在 Comet 的 **JVM Columnar Shuffle** 路径中，Spark 侧将排序后的 `UnsafeRow` 交给 Native 层（`native/shuffle/src/spark_unsafe/row.rs`），由 Native 层将其转换为 Arrow 批次并写出为压缩的 IPC Shuffle Block。此前，JVM Shuffle 的两个核心入口均**仅按行数切分批次**（上限为 `spark.comet.shuffle.jvm.batchSize`，并受 `spark.comet.batchSize` 封顶，默认 8192 行）：

1. **`process_sorted_row_partition`**（Bypass 路径 / 单分区写路径）：每次固定取 `std::cmp::min(batch_size, row_num - current_row)` 行。
2. **`process_sorted_partitions`**（Sort-based 路径 / 多分区 spill 写路径）：直接使用 `run.chunks(batch_size)` 切分每个分区的记录指针。

当某一列包含较大的字符串或二进制值时（例如默认 8192 行下平均每值超过 ~256 KiB）：
- 直接追加到 Arrow builder（`append_value`）会触发 **panic：`byte array offset overflow`**（从 JNI 逃逸的 panic 属于未定义行为）；
- 或者在启用字典编码但字典收益不足、回退转换回普通 `Utf8`/`Binary` 时失败，抛出 **`OffsetOverflowError`**。

而在原生 Spark 中，Shuffle 以行为单位处理，不存在 Arrow 批次偏移量限制，同一查询可以正常成功。此前用户唯一的规避手段是全局调小 `spark.comet.shuffle.jvm.batchSize`，这会对所有不涉及大值的 Shuffle 带来性能惩罚。

### 1.2 Review 中暴露的两个深层边界场景

初版实现引入 1 GiB 原始行字节预算后，评审人 `@sunchao` 通过实际复现发现了两类 Arrow 表达体积远超 `UnsafeRow` 原始字节数的极端情况：
1. **无效 UTF-8 字节 3 倍膨胀**：`get_string` 在解码无效 UTF-8 字节时会将每个无效字节替换为 3 字节的 `U+FFFD`（Spark 的 binary-to-string cast 可产生此类数据）。8,192 行各 96 KiB 的全 `0xff` 字符串原始行总计仅 ~768 MiB（未触及 1 GiB 预算），但解码后超过 2 GiB，仍触发 `byte array offset overflow`。
2. **嵌套空结构体（Null Struct）导致 IPC Block 膨胀超过 `i32::MAX`**：Spark 在 `UnsafeArrayData` 中仅用 1 个槽位存储 `ARRAY<STRUCT<a: BIGINT, b: BIGINT, c: BIGINT, d: BIGINT>>` 中的 null 元素，而 Arrow 必须在 4 个子数组中各分配一个槽位。8,192 行 × 10,000 个 null struct 原始行仅 665,845,760 字节，在无压缩（`CompressionCodec::None`）下生成的 IPC Block 高达 2,672,673,620 字节，超过 `ShuffleBlockWriter` 和 JVM 侧 `NativeBatchDecoderIterator` 所允许的 `i32::MAX` 上限。

---

## 2. 核心改动总览

共修改 **5 个文件**（+616 / -37）：

| 文件路径 | 改动行数 | 核心职责 |
| :--- | :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | +600 / -31 | 引入 `BatchLimits`、`MAX_BATCH_ROW_BYTES`、`MAX_BLOCK_BYTES`、`row_weight`；改造 `process_sorted_row_partition` / `process_sorted_partitions` 及其私有 `*_within` 变体；改造 `SortedRowEncoder::encode_batch` 支持超限 Block 折半重试；新增 7 个单元与全量回归测试 |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +3 / -1 | 更新 `COMET_SHUFFLE_JVM_BATCH_SIZE`（`spark.comet.shuffle.jvm.batchSize`）的 `.doc(...)` 说明，明确其为最大行数且大行会提前结束批次 |
| `docs/source/contributor-guide/jvm_shuffle.md` | +7 / -2 | 更新 Write Path 第 5 步及配置表，完整说明 1 GiB 行字节预算、字符串 3 倍权重以及 `i32::MAX` Block 折半重编码逻辑 |
| `docs/source/contributor-guide/native_shuffle.md` | +1 / -1 | 配置表中将 `spark.comet.shuffle.jvm.batchSize` 描述从 `"Target rows per batch"` 改为 `"Maximum rows per batch"` |
| `docs/source/user-guide/latest/tuning/memory.md` | +5 / -2 | 在 Batch Size 章节说明 JVM Shuffle 批次会因大行提前结束（约 1 GiB，含字符串列时为其三分之一），大值场景无需手动调小配置 |

---

## 3. 解决方案与实现细节

所有核心逻辑均位于 `native/shuffle/src/spark_unsafe/row.rs`，且**保持所有公开函数签名与 JNI 调用点完全不变**。

### 3.1 `BatchLimits` 与字节预算常量

新增以下核心常量与结构体：
- `const MAX_BATCH_ROW_BYTES: usize = 1 << 30;`（1 GiB）：单个批次允许累计的加权行字节上限。选择 1 GiB 而非 `i32::MAX`（2 GiB），是为了在无压缩或不可压缩场景下为 IPC 编码头与元数据留出一半余量，使大多数批次直接满足 JVM 读取器的 `Integer.MAX_VALUE` Block 限制。
- `const MAX_BLOCK_BYTES: usize = i32::MAX as usize;`：单个编码后 Shuffle Block 的最大字节数，与 `ShuffleBlockWriter` 及 JVM `NativeBatchDecoderIterator` 的限制对齐。
- `struct BatchLimits { rows: usize, row_bytes: usize, block_bytes: usize }`：
  - `BatchLimits::new(rows)` 使用默认的 `MAX_BATCH_ROW_BYTES` 与 `MAX_BLOCK_BYTES`。
  - `BatchLimits::has_room(&self, rows: usize, bytes: usize, row_bytes: usize) -> bool`：
    ```rust
    rows == 0 || (rows < self.rows && bytes + row_bytes <= self.row_bytes)
    ```
    关键不变量：
    1. **首行必收**（`rows == 0`）：即使单行超过预算，批次也必定接受第一行，避免死循环。
    2. **字节预算闭区间**（`<=`）与**行数上限开区间**（`<`）：行未满且加上当前行加权大小不超过预算才继续追加。
    3. 每行额外开销极低：仅一次乘法（`weight`）、一次加法和一次比较，完全复用已有的行大小，无需扫描行内数据。

### 3.2 字符串 Schema 3 倍加权（`row_weight`）

为防御无效 UTF-8 经 `get_string` 解码为 `U+FFFD` 后的 3 倍体积膨胀，新增递归检查函数 `row_weight(schema: &[DataType]) -> usize`：
- 内部递归函数 `has_string(data_type: &DataType) -> bool` 检查：
  - `DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View` → `true`
  - `DataType::List(field) | DataType::LargeList(field) | DataType::Map(field, _)` → 递归检查 `field.data_type()`
  - `DataType::Struct(fields)` → 任意子字段满足 `has_string`
  - `DataType::Dictionary(_, value)` → 递归检查值类型 `value`
  - 其他类型 → `false`
- 若 Schema 任意位置（包括嵌套结构与字典值类型）存在字符串，返回 `3`；否则返回 `1`。
- 结合 `MAX_BATCH_ROW_BYTES = 1 GiB`，即便一整批字符串的每个字节都是无效 UTF-8，单列解码后最多也仅约 1 GiB，远低于 Arrow 2 GiB `i32` 偏移上限。

### 3.3 双入口接入与可测试性设计（`*_within` 模式）

为使测试能够注入极小的 `BatchLimits`（无需分配数 GiB 内存即可验证所有分支），两个公开入口均委托给同名私有 `*_within` 函数：

1. **`process_sorted_row_partition` → `process_sorted_row_partition_within`**：
   - 将 `limits.block_bytes` 传入 `SortedRowEncoder::try_new`，并计算 `let weight = row_weight(schema);`。
   - 原固定步长 `n = min(batch_size, row_num - current_row)` 替换为动态内层循环：
     ```rust
     let mut end = current_row;
     let mut bytes = 0;
     while end < row_num {
         let row_bytes = (unsafe { *row_sizes_ptr.add(end) }.max(0) as usize) * weight;
         if !limits.has_room(end - current_row, bytes, row_bytes) {
             break;
         }
         bytes += row_bytes;
         end += 1;
     }
     ```
   - 将 `[current_row, end)` 交给 `encoder.encode_batch(...)`，随后 `current_row = end`。

2. **`process_sorted_partitions` → `process_sorted_partitions_within`**：
   - 替换原有的 `for pointers in run.chunks(batch_size)`，改为流式遍历 `for &pointer in run`：
     - 解析 `(address, size) = resolve_record(pointer, page_addresses, uao_size)?`；
     - 计算 `row_bytes = (size.max(0) as usize) * weight`；
     - 若 `!limits.has_room(row_addresses.len(), bytes, row_bytes)`，则先对当前已收集的 `row_addresses`/`row_sizes` 调用 `encoder.encode_batch(...)`，再清空缓冲区并将 `bytes = 0`；
     - 将当前行推入 `row_addresses`/`row_sizes` 并累加 `bytes`；
   - 循环结束后对尾部剩余行调用一次 `encoder.encode_batch(...)` 并清空向量。

### 3.4 超大 IPC Block 折半重试（`SortedRowEncoder::encode_batch`）

为解决类似“数组内嵌 null struct”导致的编码后 Block 体积超过 `i32::MAX` 问题，`SortedRowEncoder` 进行了如下重构：
- 新增字段 `max_block_bytes: usize`，在 `SortedRowEncoder::try_new` 中初始化。
- 将原有的行转 Arrow + IPC 写入逻辑抽离为私有方法 **`encode_block`**，仅负责向 `self.buffer` 追加一个编码后的 Block，**不更新 `checksum`、不刷盘**。
- **`encode_batch`** 作为包装层，负责检查、回滚、递归二分、更新校验和与刷盘：
  1. 记录写入前缓冲位置 `let start = self.buffer.len();`。
  2. 调用 `let result = self.encode_block(...)`。
  3. **超限检测与二分重试**：
     ```rust
     if self.buffer.len() - start > self.max_block_bytes && row_end - row_start > 1 {
         self.buffer.truncate(start);
         self.buffer.shrink_to(start.max(OUTPUT_BUFFER_BYTES));
         let mid = row_start + (row_end - row_start) / 2;
         let first = self.encode_batch(..., row_start, mid, checksum.as_deref_mut())?;
         let second = self.encode_batch(..., mid, row_end, checksum)?;
         return Ok(first + second);
     }
     ```
     - **关键细节 1**：无论 `encode_block` 返回 `Ok` 还是 `Err`（例如 `ShuffleBlockWriter` 在写入超长块后因长度超 `i32::MAX` 返回 `exceeds maximum size` 错误），只要 `self.buffer.len() - start > self.max_block_bytes` 且行数大于 1，都会触发丢弃与二分。
     - **关键细节 2**：`self.buffer.truncate(start)` 确保超限块完全不会污染 `checksum` 或输出文件；紧接着调用 `self.buffer.shrink_to(start.max(OUTPUT_BUFFER_BYTES))` 归还可能高达数 GiB 的临时堆容量，防止在后续 spill 期间长期驻留内存。
     - **关键细节 3**：若是其他错误或单行仍报错，则 `self.buffer.truncate(start)` 后返回 `Err(e)`。
  4. 编码成功且未超限时，才对 `&self.buffer[start..]` 调用 `checksum.update(...)`，并在 `self.buffer.len() >= OUTPUT_BUFFER_BYTES` 时调用 `self.write_buffered()?`。

---

## 4. 遇到的问题、权衡与演进过程

### 4.1 三个 Commit 的清晰演进

1. **Commit 1 (`51babf5f`) — 基础字节预算实现**：
   - 仅引入 `MAX_BATCH_ROW_BYTES = 1 << 30` 和 `batch_has_room`，在两个入口按未加权行字节切分批次。
   - 当时假设“每个 Arrow 缓冲区不超过其来源行片段大小，因此编码 Block 接近行字节数”。
2. **Commit 2 (`a3b8e320`) — 响应 `@comphead` 文档与测试精简意见**：
   - 更新 `jvm_shuffle.md`、`native_shuffle.md`、`memory.md` 及 `CometConf.scala` 的 `.doc(...)`。
   - 删除与集成测试重复的纯单元测试 `batch_has_room_takes_the_first_row_then_respects_both_limits`。
3. **Commit 3 (`ef67ec54`) — 响应 `@sunchao` 两大复现案例**：
   - 将原 `batch_has_room` 升级为 `BatchLimits` 结构体，纳入 `block_bytes`。
   - 引入 `row_weight` 对含字符串的 Schema 实施 3× 加权，修正了注释中过于宽泛的体积假设。
   - 重构 `SortedRowEncoder::encode_batch` / `encode_block`，实现超大 Block 丢弃、容量回收与二分重编码。
   - 新增两个 `#[ignore]` 全尺寸回归测试，直接复现评审人给出的两个数 GiB 案例。

### 4.2 关键权衡与遗留边界（#7803）

- **单行无效 UTF-8 字符串解码超 2 GiB**：由于批次必须接受首行（`rows == 0`），若**单个行**包含约 716 MiB 以上几乎全是无效 UTF-8 的字符串，解码后单值即超 2 GiB，会在 `append_value` 内部直接 panic，且单行无法二分。作者权衡后认为修复该问题需要在顶层、嵌套和字典 builder 的每次字符串追加前做边界检查，改动范围较大，因此拆分出独立 Issue **#7803**（并在后续 PR **#7809** 中彻底解决），获得 `@sunchao` 认可。
- **有效字符串批次被切为 1/3 的保守代价**：对所有含字符串的 Schema 统一乘以 3 虽保守（有效 UTF-8 批次会在 ~341 MiB 处切分），但实现零值扫描开销且绝对安全；作者在 #7803 中已规划在引入精确 append 检查后评估移除 ×3 权重。
- **CI 环境问题**：PR 期间 Fork CI 出现红色失败，经 `@sunchao` 核实均为 Maven Central 返回 HTTP 429 导致父 POM 解析失败，与代码无关。

---

## 5. Review 评论与社区讨论

本 PR 共收到 **7 条 Review** 和 **8 条行内评论**，来自维护者 `@sunchao`（MEMBER）与 `@comphead`（CONTRIBUTOR），所有评审意见均得到逐一回应与验证：

1. **`@sunchao`（2026-11-30 05:24，行内评论 #4735271068 — `MAX_BATCH_ROW_BYTES`）**：
   - **问题**：指出 `get_string` 会将每个无效字节转为 3 字节 `U+FFFD`（Spark 的 binary-to-string cast 可产生）。实测 8,192 个互不相同的 96 KiB 字符串（`0xff` 填充 + 8 位 ASCII 行号）仅占 ~768 MiB 行数据，但字典值缓冲区超 2 GiB，复现了 `byte array offset overflow`。建议对含字符串（含嵌套）的 Schema 按 3× 预算，并在追加前检查超大单行。
   - **作者回复（#4745682576）**：已在 `c44cb99c2`（rebase 后为 `ef67ec54`）中通过 `row_weight` 实现全 Schema 嵌套字符串 3× 预算，并添加全尺寸回归测试 `invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`。针对单行解码超 2 GiB 的剩余场景，说明其需覆盖顶层/嵌套/字典 builder 检查，已另开 #7803 跟踪。

2. **`@sunchao`（2026-11-30 05:24，行内评论 #4735271075 — 注释中的大小假设）**：
   - **问题**：指出即便没有字符串，整个 IPC Block 也可能膨胀超过 2×。实测 8,192 行、每行含 10,000 个 4-`BIGINT` null struct 的数组，行数据共 665,845,760 字节，但因 Arrow 为每个子列分配槽位，关闭压缩后 `ShuffleBlockWriter` 拒绝了一个 2,672,673,620 字节的 Block。建议在更新 checksum 和写盘前对超限多行块进行拆分重试，或收窄注释声明。
   - **作者回复（#4745683021）**：已在 `c44cb99c2` 中实现 `encode_batch` 截断回滚、归还缓冲容量并二分重编码；添加全尺寸测试 `blocks_past_i32_max_from_null_structs_are_split` 及轻量级测试 `oversized_blocks_are_split_before_the_checksum_and_the_file`；同时收窄了 `MAX_BATCH_ROW_BYTES` 的注释表述。

3. **`@comphead`（2026-11-30 18:56，总评 + 行内评论 #4743956504）**：
   - **肯定**：认可将批次切分放在 Native 层是最合适的层次（JVM 侧两个 writer 均未限制字节数，Native 侧每行开销仅一次加法和比较）。
   - **问题**：指出该改动改变了文档描述的行为，但未更新文档：`jvm_shuffle.md`（Write Path 第 5 步及配置表）、`native_shuffle.md`（配置表）、`memory.md`（Batch Size 章节）及 `CometConf.scala` 中 `COMET_SHUFFLE_JVM_BATCH_SIZE` 的 `.doc(...)`（`configs.md` 由此生成）。
   - **作者回复（#4745437718）**：在 `2c24fc5a6`（rebase 后为 `a3b8e320`）中全部补齐上述 4 处文档和配置说明。

4. **`@comphead`（2026-11-30 18:56，行内评论 #4743956514 — 冗余测试）**：
   - **问题**：指出 `batch_has_room_takes_the_first_row_then_respects_both_limits` 测试的所有场景（首行必收、字节预算闭区间、行数上限）已完全被 `sorted_row_partition_ends_batches_at_the_byte_budget` 的表驱动集成测试覆盖，建议删除。
   - **作者回复（#4745438038）**：同意并在 `2c24fc5a6` 中移除该冗余单测。

5. **`@sunchao`（2026-11-30 23:27 — APPROVED）**：
   - 在本地重新验证了所有 **216 个常规 shuffle 测试**全部通过，并单独运行了两个 `#[ignore]` 全尺寸回归测试：null-struct 案例成功将超大 IPC Block 拆分为 2 块并完整保留全部 8,192 行；无效 UTF-8 案例保持在偏移限制内并正确解码全部 8,192 行。确认单行超大字符串留给 #7803 处理，正式给出 **APPROVED**。

---

## 6. 测试覆盖与性能验证

### 6.1 新增 Rust 单元测试（`native/shuffle/src/spark_unsafe/row.rs`）

所有测试均在真实入口（`process_sorted_row_partition_within` / `process_sorted_partitions_within`）上构建真实的 8 字节对齐 `UnsafeRow` 并通过 `crate::writers::decode_blocks` 读回校验：

1. **`sorted_row_partition_ends_batches_at_the_byte_budget`**：
   - 使用 `DataType::Binary`（权重为 1）测试 10 行数据的 6 组 `(batch_size, budget, expected_blocks)` 组合：
     - `(8192, MAX_BATCH_ROW_BYTES, 1)`：正常大批次；
     - `(4, MAX_BATCH_ROW_BYTES, 3)`：行数上限生效；
     - `(8192, 3 * row_bytes, 4)` 与 `(8192, 3 * row_bytes + 1, 4)`：字节预算闭区间边界；
     - `(2, 3 * row_bytes, 5)`：行数先于字节触发；
     - `(8192, row_bytes - 1, 10)`：单行超预算时首行仍单独成批。
   - 验证写出 Block 数量及读回字符串内容与顺序完全一致。
2. **`row_weight_triples_rows_whose_schema_holds_a_string`**：
   - 验证纯 `Int64`/`Binary` 返回 1，顶层 `Utf8`、嵌套 `List<Struct<Utf8>>`、`Map<entries: Struct<Utf8>>` 返回 3，`List<Struct<Binary>>` 返回 1。
3. **`string_columns_budget_for_invalid_utf8_tripling`**：
   - 在 `3 * row_bytes` 预算下写入 10 行：`DataType::Binary` 写出 4 个 Block，而 `DataType::Utf8` 因 3× 权重每批仅容纳 1 行，写出 10 个 Block，数据完整无损。
4. **`oversized_blocks_are_split_before_the_checksum_and_the_file`**：
   - 先测出完整 10 行单块大小 `whole.len()`，再分别注入 `block_bytes = whole.len() - 1`（折半为 2 块）与 `block_bytes = 1`（递归拆至 10 个单行块）。
   - 验证读回值完整无误，且返回的 `Checksum` 与最终文件内容重新计算的校验和严格一致（证明被丢弃的超大块未污染校验和）。
5. **`sorted_partitions_end_batches_at_the_byte_budget`**：
   - 按 Spark Sorter 内存页布局（4 字节 record length + 4 字节大端 row length + row payload）构造跨分区数据（分区 0 含 5 行、分区 1 为空、分区 2 含 3 行），以 `2 * row_bytes` 预算调用 `process_sorted_partitions_within`。
   - 验证空分区长度为 0、`partition_lengths` 之和等于文件总长、分区 0/2 分别产出 3/2 个 Block 且数据回环一致。

### 6.2 全尺寸 `#[ignore]` 回归测试（需数 GiB 内存，`--ignored` 运行）

6. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`**：
   - 构造 8,192 行 96 KiB 全 `0xff` + 8 位行号字符串。
   - 先断言不限字节（`usize::MAX / 4`）会 panic/失败，再断言默认 `BatchLimits::new(8192)` 成功写出 ≥3 个 Block、总行数 8,192、首行解码为 `"00000000" + "\u{fffd}".repeat(96 * 1024 - 8)`。
7. **`blocks_past_i32_max_from_null_structs_are_split`**：
   - 构造 8,192 行、每行 10,000 个 4-`Int64` null struct 的数组（总行大小精确等于 665,845,760 字节），关闭压缩。
   - 先断言关闭拆分（`block_bytes = usize::MAX`）会报错 `exceeds maximum size`，再断言默认 `BatchLimits::new(8192)` 成功拆分为 2 个 Block，8,192 行及所有 8,192 × 10,000 个 null 元素完全保留。

### 6.3 现有集成测试与性能影响

- **Scala / Spark 套件**：`CometShuffleSuite`、`DisableAQECometShuffleSuite`、`CometShuffleChecksumDisabledSuite` 全部通过；`@sunchao` 本地运行全部 216 个 shuffle 测试通过。
- **性能特征**：对于总行字节数小于 1 GiB（含字符串时约 341 MiB）的常规批次，批次切分行为与原先完全一致；每行仅增加 1 次整数乘法、1 次加法与 1 次比较，热路径开销可忽略不计。

---

# English Report

## 1. Background & Problem Statement

This PR resolves sub-issue **#7497** (`Offset overflow - JVM columnar shuffle cuts row-to-Arrow batches by row count only`) under tracking epic **#7267** (`[EPIC] Native operators overflow Arrow's 2 GiB offset limit on large string/binary columns`).

### 1.1 Core Problem

Arrow `Utf8` and `Binary` arrays store all values in a single contiguous buffer indexed by signed 32-bit (`i32`) offsets, capping any single column in a `RecordBatch` at `2^31 - 1` bytes (~2 GiB).

In Comet's **JVM columnar shuffle**, Spark hands sorted `UnsafeRow`s to native code (`native/shuffle/src/spark_unsafe/row.rs`), which converts them into Arrow batches and writes compressed Arrow IPC shuffle blocks. Previously, both native entry points cut batches strictly by row count (`spark.comet.shuffle.jvm.batchSize`, capped by `spark.comet.batchSize`, default 8,192):

1. **`process_sorted_row_partition`** (bypass / single-partition path): always took `std::cmp::min(batch_size, row_num - current_row)` rows.
2. **`process_sorted_partitions`** (sort-based / multi-partition spill path): sliced each partition's record pointers via `run.chunks(batch_size)`.

When a string or binary column contains large values (e.g., > ~256 KiB per value at 8,192 rows):
- Appending via Arrow's `append_value` panics with **`byte array offset overflow`** (a panic escaping JNI is undefined behavior); or
- When a dictionary-encoded column does not pay off and falls back to plain `Utf8`/`Binary`, casting fails with **`OffsetOverflowError`**.

Vanilla Spark shuffles row-by-row and has no batch offset limit, so the same query succeeds without Comet. The only prior workaround was globally lowering `spark.comet.shuffle.jvm.batchSize`, hurting all shuffles.

### 1.2 Two Expansion Edge Cases Uncovered During Review

After the initial 1 GiB raw-row byte budget implementation, reviewer `@sunchao` reproduced two cases where the Arrow representation expands well beyond the raw `UnsafeRow` size:
1. **3× invalid UTF-8 expansion**: `get_string` replaces each invalid UTF-8 byte with the 3-byte `U+FFFD` replacement character (producible via Spark binary-to-string casts). 8,192 distinct 96 KiB strings filled with `0xff` occupy ~768 MiB as rows (under the 1 GiB budget) yet exceed 2 GiB once decoded, still triggering `byte array offset overflow`.
2. **Null struct array IPC block expansion past `i32::MAX`**: Spark stores a null element in `ARRAY<STRUCT<a: BIGINT, b: BIGINT, c: BIGINT, d: BIGINT>>` in a single slot, whereas Arrow allocates a slot in all four child arrays. 8,192 rows × 10,000 null structs take 665,845,760 bytes as rows, but with compression disabled produce a 2,672,673,620-byte IPC block—rejected by `ShuffleBlockWriter` and unusable by JVM's `NativeBatchDecoderIterator` (`Integer.MAX_VALUE` limit).

---

## 2. Overview of Key Changes

**5 files modified** (+616 / -37):

| File Path | Diff | Summary |
| :--- | :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | +600 / -31 | Added `BatchLimits`, `MAX_BATCH_ROW_BYTES`, `MAX_BLOCK_BYTES`, `row_weight`; refactored `process_sorted_row_partition` / `process_sorted_partitions` via private `*_within` helpers; split `SortedRowEncoder::encode_batch` / `encode_block` with halving retry for oversized blocks; added 7 unit & full-size regression tests |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +3 / -1 | Updated `COMET_SHUFFLE_JVM_BATCH_SIZE` `.doc(...)` to describe it as the maximum rows per batch with early byte-budget cutoffs |
| `docs/source/contributor-guide/jvm_shuffle.md` | +7 / -2 | Updated Write Path step 5 and config table to document the 1 GiB byte budget, 3× string weighting, and `i32::MAX` block halving |
| `docs/source/contributor-guide/native_shuffle.md` | +1 / -1 | Updated `spark.comet.shuffle.jvm.batchSize` description from `"Target rows per batch"` to `"Maximum rows per batch"` |
| `docs/source/user-guide/latest/tuning/memory.md` | +5 / -2 | Updated Batch Size tuning guide to explain early batch termination for large rows (~1 GiB, or 1/3 for string schemas) |

---

## 3. Solution Design & Implementation Details

All native changes live in `native/shuffle/src/spark_unsafe/row.rs`, keeping all public Rust signatures and JNI call sites unchanged.

### 3.1 `BatchLimits` and Budget Constants

- `const MAX_BATCH_ROW_BYTES: usize = 1 << 30;` (1 GiB): weighted row byte budget per batch. Leaving half of `i32::MAX` as headroom keeps most uncompressed/incompressible encoded blocks within `NativeBatchDecoderIterator`'s `Integer.MAX_VALUE` limit.
- `const MAX_BLOCK_BYTES: usize = i32::MAX as usize;`: maximum encoded shuffle block size.
- `struct BatchLimits { rows: usize, row_bytes: usize, block_bytes: usize }`:
  - `BatchLimits::new(rows)` populates the production defaults.
  - `BatchLimits::has_room(&self, rows: usize, bytes: usize, row_bytes: usize) -> bool`:
    ```rust
    rows == 0 || (rows < self.rows && bytes + row_bytes <= self.row_bytes)
    ```
    Key invariants:
    1. A batch **always takes its first row** (`rows == 0`) to guarantee forward progress even if a single row exceeds the budget.
    2. Byte budget is inclusive (`<=`) and row count is exclusive (`<`).
    3. Per-row overhead is negligible (one multiply, one add, one compare on sizes already present—no value inspection).

### 3.2 3× String Schema Weighting (`row_weight`)

`row_weight(schema: &[DataType]) -> usize` recursively inspects the schema via `has_string(data_type: &DataType) -> bool`:
- Matches `Utf8 | LargeUtf8 | Utf8View` directly;
- Recurses into `List`, `LargeList`, `Map`, `Struct` fields, and `Dictionary` value types.
- Returns `3` if any string type exists anywhere in the schema, otherwise `1`.

With `MAX_BATCH_ROW_BYTES = 1 GiB`, even if every byte in a string batch is invalid UTF-8 and triples to `U+FFFD`, any single column stays around ≤1 GiB—safely below Arrow's 2 GiB `i32` offset ceiling.

### 3.3 Dual Entry Points & Testable `*_within` Delegation

Both public functions delegate to private `*_within` variants accepting `limits: BatchLimits` so tests can inject small limits without allocating gigabytes:

1. **`process_sorted_row_partition` → `process_sorted_row_partition_within`**:
   - Passes `limits.block_bytes` into `SortedRowEncoder::try_new` and computes `weight = row_weight(schema)`.
   - Replaces fixed `min(batch_size, row_num - current_row)` slicing with an inner loop accumulating `row_bytes = (unsafe { *row_sizes_ptr.add(end) }.max(0) as usize) * weight` until `!limits.has_room(end - current_row, bytes, row_bytes)`.
   - Encodes `[current_row, end)` and advances `current_row = end`.

2. **`process_sorted_partitions` → `process_sorted_partitions_within`**:
   - Replaces `for pointers in run.chunks(batch_size)` with streaming iteration over `run`:
     - Resolves `(address, size) = resolve_record(pointer, page_addresses, uao_size)?` and computes `row_bytes = (size.max(0) as usize) * weight`.
     - If `!limits.has_room(row_addresses.len(), bytes, row_bytes)`, flushes the accumulated batch via `encoder.encode_batch(...)`, clears `row_addresses`/`row_sizes`, and resets `bytes = 0`.
     - Appends the current row and accumulates `bytes`.
   - Flushes the final trailing batch after the loop.

### 3.4 Oversized IPC Block Splitting (`SortedRowEncoder::encode_batch`)

- Added `max_block_bytes: usize` to `SortedRowEncoder`.
- Extracted the core row-to-Arrow + `ShuffleBlockWriter::write_batch` logic into private `encode_block(...)`, which only appends into `self.buffer` without touching `checksum` or flushing to disk.
- `encode_batch(...)` records `start = self.buffer.len()`, calls `encode_block(...)`, and checks:
  ```rust
  if self.buffer.len() - start > self.max_block_bytes && row_end - row_start > 1 {
      self.buffer.truncate(start);
      self.buffer.shrink_to(start.max(OUTPUT_BUFFER_BYTES));
      let mid = row_start + (row_end - row_start) / 2;
      let first = self.encode_batch(..., row_start, mid, checksum.as_deref_mut())?;
      let second = self.encode_batch(..., mid, row_end, checksum)?;
      return Ok(first + second);
  }
  ```
  - Handles both `Ok` (for injected small limits in tests) and `Err` (when `ShuffleBlockWriter` itself rejects a >`i32::MAX` block after writing it to `self.buffer`).
  - `truncate(start)` ensures dropped oversized blocks never taint the running checksum or output file; `shrink_to(start.max(OUTPUT_BUFFER_BYTES))` releases multi-GiB scratch capacity back to the allocator.
  - On non-splittable errors, truncates back to `start` and propagates `Err(e)`.
  - Only updates `checksum` and flushes (`>= OUTPUT_BUFFER_BYTES`) once an in-bounds block succeeds.

---

## 4. Challenges, Trade-offs & Evolution

### 4.1 Commit-by-Commit Evolution

1. **Commit 1 (`51babf5f`)**: Initial `MAX_BATCH_ROW_BYTES = 1 << 30` and `batch_has_room` cut in both entry points, assuming encoded blocks stayed close to raw row bytes.
2. **Commit 2 (`a3b8e320`)**: Addressed `@comphead`'s review—updated all 4 doc/config locations and removed the redundant `batch_has_room_takes_the_first_row_then_respects_both_limits` unit test.
3. **Commit 3 (`ef67ec54`)**: Addressed `@sunchao`'s two full-size reproductions—introduced `BatchLimits`, `row_weight` (3× for string schemas), `encode_batch`/`encode_block` halving retry with buffer shrinking, narrowed doc comments, and added both `#[ignore]` full-size regression tests.

### 4.2 Trade-offs & Remaining Edge Case (#7803)

- **Single-row string decoding past 2 GiB**: Because a batch always takes its first row (`rows == 0`), a single row containing ≥~716 MiB of mostly invalid UTF-8 still panics inside Arrow's `append_value` before any block exists to split. Fixing this requires checked appends across top-level, nested, and dictionary builders, so the author tracked it separately in **#7803** (later solved in PR **#7809**), which `@sunchao` agreed with.
- **Conservative 3× string weighting**: Valid UTF-8 batches cut at ~341 MiB instead of 1 GiB, trading slightly smaller batches on huge-string workloads for zero per-byte scanning overhead and guaranteed safety (with #7803 noting the option to benchmark and remove 3× once checked appends exist).
- **CI note**: Red fork CI runs were confirmed by `@sunchao` to be transient Maven Central HTTP 429 failures fetching the parent POM before tests ran.

---

## 5. Reviewer Comments & Discussion

The PR received **7 reviews** and **8 inline comments** from `@sunchao` (MEMBER) and `@comphead` (CONTRIBUTOR):

1. **`@sunchao` (2026-11-30, inline #4735271068 on `MAX_BATCH_ROW_BYTES`)**:
   - Reproduced `byte array offset overflow` with 8,192 distinct 96 KiB `0xff` strings + 8-digit ASCII IDs (~768 MiB raw rows expanding past 2 GiB via `U+FFFD` replacement in `get_string`). Requested 3× budgeting for schemas containing strings (including nested) and checking oversized single rows before appending.
   - **Author reply (#4745682576)**: Implemented 3× `row_weight` for all top-level/nested/dictionary string schemas and added the full-size `invalid_utf8_strings_tripled_past_2_gib_do_not_overflow` test; filed #7803 for the remaining single-row case requiring per-append checks across all builders.

2. **`@sunchao` (2026-11-30, inline #4735271075 on buffer size claim)**:
   - Reproduced a 2,672,673,620-byte uncompressed IPC block from 665,845,760 bytes of rows (8,192 rows × 10,000 null 4-`BIGINT` structs), rejected by `ShuffleBlockWriter`. Requested splitting and retrying oversized multi-row blocks before checksumming/writing, or narrowing the comment claim.
   - **Author reply (#4745683021)**: Implemented halving retry + `shrink_to` in `encode_batch`, added both `blocks_past_i32_max_from_null_structs_are_split` (`#[ignore]`) and `oversized_blocks_are_split_before_the_checksum_and_the_file`, and narrowed the comment.

3. **`@comphead` (2026-11-30, review + inline #4743956504)**:
   - Endorsed placing the cut on the native side (neither JVM writer bounds bytes, and per-row cost is minimal). Noted missing documentation updates in `jvm_shuffle.md`, `native_shuffle.md`, `memory.md`, and `CometConf.scala` (`COMET_SHUFFLE_JVM_BATCH_SIZE`).
   - **Author reply (#4745437718)**: Updated all four files in commit `2c24fc5a6` (`a3b8e320`).

4. **`@comphead` (2026-11-30, inline #4743956514)**:
   - Pointed out that `batch_has_room_takes_the_first_row_then_respects_both_limits` was redundant with the table-driven test `sorted_row_partition_ends_batches_at_the_byte_budget`.
   - **Author reply (#4745438038)**: Removed the redundant test in `2c24fc5a6`.

5. **`@sunchao` (2026-11-30, APPROVED)**:
   - Re-verified commit `c44cb99c` locally: all 216 regular shuffle tests passed, and both full-size `#[ignore]` regressions passed (null-struct case split into 2 blocks preserving all 8,192 rows; invalid UTF-8 case stayed within offset limits and decoded all 8,192 rows). Approved the PR with #7803 left for the single-row edge case.

---

## 6. Test Coverage & Verification

### 6.1 Unit & Integration Tests in `native/shuffle/src/spark_unsafe/row.rs`

1. **`sorted_row_partition_ends_batches_at_the_byte_budget`**: Table-driven test over 6 `(batch_size, budget, expected_blocks)` combinations on 10 binary rows, covering row limit, inclusive byte limit (`3 * row_bytes` and `3 * row_bytes + 1`), combined limits, and sub-row budget (`row_bytes - 1` yielding 10 single-row blocks). Verifies exact block counts and round-tripped values.
2. **`row_weight_triples_rows_whose_schema_holds_a_string`**: Verifies `row_weight` returns `1` for `Int64`/`Binary`/`List<Struct<Binary>>` and `3` for `Utf8`, `List<Struct<Utf8>>`, and `Map<entries: Struct<Utf8>>`.
3. **`string_columns_budget_for_invalid_utf8_tripling`**: With a `3 * row_bytes` budget over 10 rows, verifies `Binary` produces 4 blocks while `Utf8` produces 10 blocks, all values intact.
4. **`oversized_blocks_are_split_before_the_checksum_and_the_file`**: Injects `whole.len() - 1` (splits into 2 blocks) and `1` (splits down to 10 single-row blocks), verifying round-tripped strings and exact `Checksum` equality against the written file bytes.
5. **`sorted_partitions_end_batches_at_the_byte_budget`**: Constructs Spark-sorter-formatted page records across partitions 0 (5 rows), 1 (empty), and 2 (3 rows) with a `2 * row_bytes` budget; verifies `lengths[1] == 0`, total length matches file size, block counts `(3, 2)`, and round-tripped values.

### 6.2 Full-Size `#[ignore]` Regression Tests (`--ignored`)

6. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`**: 8,192 distinct 96 KiB `0xff` strings with 8-digit IDs; proves rows-only cut fails while `BatchLimits::new(8192)` writes ≥3 valid blocks preserving all 8,192 decoded `U+FFFD` strings.
7. **`blocks_past_i32_max_from_null_structs_are_split`**: 8,192 rows × 10,000 null 4-`BIGINT` structs (665,845,760 bytes) with `CompressionCodec::None`; proves unsplittable path fails with `exceeds maximum size` while `BatchLimits::new(8192)` splits into 2 valid blocks preserving all 8,192 rows and every null element.

### 6.3 Existing Suite Verification

- `CometShuffleSuite`, `DisableAQECometShuffleSuite`, `CometShuffleChecksumDisabledSuite` all passed; `@sunchao` verified all 216 native shuffle tests locally.
