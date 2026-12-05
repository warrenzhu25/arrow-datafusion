# PR #27920: `perf: find each group's new MIN/MAX bytes without a per-batch hash map`

| Field | Value |
|---|---|
| **Repository** | `apache/datafusion` |
| **PR URL** | https://github.com/apache/datafusion/pull/27920 |
| **Branch** | `min-max-bytes-high-cardinality` → `main` |
| **Status** | OPEN (CI `Rust (fork)` PASSED) |
| **Author** | `@warrenzhu25` (Warren Zhu) |
| **Linked Issues / PRs** | Closes [#27914](https://github.com/apache/datafusion/issues/27914); follows [#18044](https://github.com/apache/datafusion/pull/18044) & [#17897](https://github.com/apache/datafusion/issues/17897); motivated by `apache/datafusion-comet#7146` |
| **Changed Files** | 2 files (`+304 / -35`): `datafusion/functions-aggregate/src/min_max/min_max_bytes.rs` (`+190 / -27`), `datafusion/functions-aggregate/benches/min_max_bytes.rs` (`+114 / -8`) |
| **Commits** | `aec7b095` — `perf: find each group's new MIN/MAX bytes without a per-batch hash map` (2026-12-01) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

在 Apache DataFusion 中，针对变长字节类型（`Utf8`、`LargeUtf8`、`Utf8View`、`Binary`、`LargeBinary`、`BinaryView`）的分组聚合 `MIN`/`MAX` 由 `MinMaxBytesAccumulator` 及其内部状态 `MinMaxBytesState`（位于 `datafusion/functions-aggregate/src/min_max/min_max_bytes.rs`）实现。

该实现经历过一次重要的历史演进：
1. **早期版本（#17897）**：在每次 `update_batch` 调用中，代码分配了一个长度为 `total_num_groups` 的临时数组 `let mut locations = vec![MinMaxLocation::ExistingMinMax; total_num_groups]`，目的是先找出当前 batch 中每个分组的新最值，再对每个分组的堆上 `Vec<u8>` 至多更新一次，避免批内重复拷贝。然而，如果每个新 batch 引入 8K 个新分组，总分配和初始化开销会呈 $O(G^2)$ 二次增长（$8\text{K} + 16\text{K} + 24\text{K} + \dots$），在高基数聚合（如 `SELECT l_orderkey, l_partkey, MIN(l_comment) FROM lineitem GROUP BY l_orderkey, l_partkey`）下性能崩溃。
2. **PR #18044 的修复**：用每批次新建的 `HashMap<usize, &[u8]>::with_capacity(group_indices.len())` 替换了 `locations` 向量，从而将每批复杂度从 $O(\text{total\_num\_groups})$ 降回 $O(\text{batch\_size})$，消除了二次退化。

然而，在 **#27914** 中，作者发现在真实的高基数 Hash Aggregate 场景（例如 `SELECT user_id, max(email) FROM t GROUP BY user_id`，也是作者在 Apache DataFusion Comet `apache/datafusion-comet#7146` 中遇到的瓶颈：当字符串 `min`/`max` 使用 Hash Aggregate 替代 Sort + Streaming Aggregate 时，低基数快数倍，但在数百万分组时反而更慢），每行开销仍随分组数急剧上升。

在 4M 行（每批 8192 行）、随机键、按首次出现顺序编号分组的基准测试下，原实现耗时如下：

| 去重分组数 (`distinct keys`) | 总耗时 | 相对 10K 的单行开销 |
|---|---|---|
| 10K | 66 ms | 1.0x |
| 100K | 150 ms | ~2.3x |
| 1M | 551 ms | **> 8.3x** |
| 4M | 666 ms | > 10x |

对 1M 分组场景执行 `perf` 采样后，热点分布如下：
- **~39%** 在 `memcmp`：将当前行的新值与该分组已有最值比较（本质是访问随机分组堆上 `Vec<u8>` 导致的缓存未命中）；
- **~13%** 在 `MinMaxBytesState::update_batch` 自身：主要来自每批构建 `HashMap<usize, &[u8]>` 时的**逐行哈希计算、探测、插入与每批重新分配/释放**；
- **~11%** 在各分组独立 `Vec<u8>` 的 `malloc`/`free`；
- **~9%** 在字节拷贝。

关键洞察在于：`locations` 哈希表的键是密集连续的 `group_index: usize`（范围为 `0..total_num_groups`），其唯一作用是确保每个分组的堆上 `Vec<u8>` 在每个 batch 中至多更新一次。因此根本不需要哈希表——可以直接通过数组下标索引，并只重置当前 batch 实际触及的分组，从而既**消除哈希开销**，又**绝不重演 #17897 的二次复杂度问题**。

---

## 2. 核心改动总览

本 PR 共修改 2 个文件（`+304 / -35`）：

1. **`datafusion/functions-aggregate/src/min_max/min_max_bytes.rs`（`+190 / -27`）**
   - 移除 `datafusion_common::{HashMap, hash_map::Entry}` 依赖。
   - 在 `MinMaxBytesState` 中新增两个跨批次复用的 scratch 向量：
     - `batch_best_row: Vec<u32>`：按 `group_index` 直接索引，记录当前 batch 中刷新该分组最值的行号，未命中时为哨兵值 `const NO_ROW: u32 = u32::MAX`。
     - `batch_groups: Vec<usize>`：记录当前 batch 中在 `batch_best_row` 被写入过非 `NO_ROW` 值的分组索引列表。
   - 重写 `MinMaxBytesState::update_batch`：用直接数组索引 + 稀疏重置（sparse reset）替代每批创建 `HashMap<usize, &[u8]>`。
   - 更新 `MinMaxBytesState::emit_to`（`EmitTo::All` 释放两个 scratch 向量，`EmitTo::First(n)` 截断 `batch_best_row`）和 `MinMaxBytesState::size`（将两个向量的容量纳入内存统计）。
   - 新增随机化正确性测试 `update_batch_matches_reference` 和全类型过滤测试 `update_batch_for_each_bytes_type`，并更新 `expected_size` 辅助函数。

2. **`datafusion/functions-aggregate/benches/min_max_bytes.rs`（`+114 / -8`）**
   - 泛化 `create_bytes_accumulator(data_type, is_min)` 辅助函数。
   - 新增 `HashAggregateInput` / `hash_aggregate_input` 与 `bench_min_max_bytes_hash_aggregate` 基准测试：模拟真实 Hash Aggregate 的访问模式（4M 行、随机键、按首次出现分配组号，每批混合新旧分组），覆盖 `100` / `10_000` / `100_000` / `1_000_000` / `4_000_000` 分组、`Utf8` 与 `Utf8View`、`min` 与 `max`。

---

## 3. 解决方案与实现细节

### 3.1 数据结构变更（`MinMaxBytesState`）

在 `datafusion/functions-aggregate/src/min_max/min_max_bytes.rs` 中：

```rust
struct MinMaxBytesState {
    min_max: Vec<Option<Vec<u8>>>,
    data_type: DataType,
    total_data_bytes: usize,
    total_data_capacity: usize,
    /// Scratch for `update_batch`, reused across batches: for each group, the row of the
    /// current batch holding its best new value, or [`NO_ROW`].
    batch_best_row: Vec<u32>,
    /// Scratch for `update_batch`: the groups whose entry in `batch_best_row` is set.
    batch_groups: Vec<usize>,
}

const NO_ROW: u32 = u32::MAX;
```

设计要点：
- **哨兵编码**：使用 `u32` 而非 `Option<usize>`，每个分组仅占用 **4 字节**（1M 分组仅约 4 MB），远低于 `alamb` 在 #17897 讨论中担心的 8–16 字节/分组；同时 `u32::MAX` 作为 `NO_ROW` 哨兵值，支持单批最多 $2^{32} - 1$ 行（DataFusion 常规 batch 为 8192 行）。
- **批间不变量（Invariant）**：在每次 `update_batch` 结束时，`batch_best_row` 中的每一个元素都保证恢复为 `NO_ROW`，且 `batch_groups` 保证为空。

### 3.2 `update_batch` 算法对比（Before vs. After）

**修改前（#18044）**：
- 每批分配 `HashMap::<usize, &[u8]>::with_capacity(group_indices.len())`。
- 遍历 `(new_val, group_index)`，通过 `locations.entry(group_index)` 做哈希查找/插入。
- 遍历 `locations` 调用 `self.set_value(*group_index, location)`。
- 函数退出时释放整个 `HashMap`。

**修改后（#27920）**：
1. **按需扩容 scratch**：
   ```rust
   self.min_max.resize(total_num_groups, None);
   if self.batch_best_row.len() < total_num_groups {
       self.batch_best_row.resize(total_num_groups, NO_ROW);
   }
   ```
   因为 `batch_best_row` 跨批次复用，只有当 `total_num_groups` 增长时才追加 `NO_ROW`，绝不会在每批重新初始化整个数组。
2. **物化批次切片并校验行号上限**：
   ```rust
   let values: Vec<Option<&[u8]>> = iter.into_iter().collect();
   if values.len() >= NO_ROW as usize {
       return internal_err!("MinMaxBytesAccumulator batch of {} rows", values.len());
   }
   ```
   将 `iter` 收集为 `Vec<Option<&[u8]>>`，使得后续可以通过 `values[best_row as usize]` 以 $O(1)$ 随机访问批内已有最佳值，无需在 `batch_best_row` 中存储 16 字节的 `&[u8]` 胖指针。若极端情况下批大小达到 `u32::MAX`，返回 `internal_err!` 防止行号与 `NO_ROW` 冲突。
3. **单遍扫描找每组最佳行**：
   ```rust
   for (row, (new_val, &group_index)) in values.iter().zip(group_indices).enumerate() {
       let Some(new_val) = new_val else {
           continue; // skip nulls
       };
       let best_row = self.batch_best_row[group_index];
       let replaces = if best_row != NO_ROW {
           // A row earlier in the batch already beat the existing value.
           values[best_row as usize].is_some_and(|best| cmp(new_val, best))
       } else {
           match self.min_max[group_index].as_ref() {
               Some(old_val) => cmp(new_val, old_val),
               None => true,
           }
       };
       if replaces {
           if best_row == NO_ROW {
               self.batch_groups.push(group_index);
           }
           self.batch_best_row[group_index] = row as u32;
       }
   }
   ```
   只有当该分组在本批**首次**出现更优值（`best_row == NO_ROW`）时才将其压入 `self.batch_groups`，确保 `batch_groups` 中无重复分组索引。
4. **写回最值并稀疏重置**：
   ```rust
   let mut batch_groups = std::mem::take(&mut self.batch_groups);
   for &group_index in &batch_groups {
       let best_row = std::mem::replace(&mut self.batch_best_row[group_index], NO_ROW);
       if let Some(best) = values[best_row as usize] {
           self.set_value(group_index, best);
       }
   }
   batch_groups.clear();
   self.batch_groups = batch_groups;
   ```
   使用 `std::mem::take` 临时移出 `self.batch_groups` 以满足 Rust 借用检查（循环内需要 `&mut self` 调用 `self.set_value`），最后清空并放回原字段以保留已分配容量。

### 3.3 `emit_to` 与 `size()` 内存记账

- **`EmitTo::All`**：将 `self.batch_best_row = vec![]`、`self.batch_groups = vec![]` 彻底释放内存。
- **`EmitTo::First(n)`**：由于批间不变量保证了 `batch_best_row` 全为 `NO_ROW`，无需逐个搬移剩余元素，直接调用：
  ```rust
  self.batch_best_row
      .truncate(self.batch_best_row.len().saturating_sub(n));
  ```
  这是 $O(1)$ 操作，且保持长度与剩余 `self.min_max` 对齐（`saturating_sub` 防御性处理 `batch_best_row` 尚未扩容的情况）。
- **`size(&self)`**：将 `self.batch_best_row.capacity() * size_of::<u32>()` 与 `self.batch_groups.capacity() * size_of::<usize>()` 计入返回值，确保 DataFusion 内存池（MemoryPool / Spill 触发）能够精确感知这部分常驻开销。

### 3.4 时间与空间复杂度分析

| 维度 | 原版 (#17897 前) | #18044 (`HashMap`) | 本 PR (#27920) |
|---|---|---|---|
| 单批时间复杂度 | $O(G + B)$（总计 $O(G^2/B)$） | $O(B)$（带哈希/探测/分配常数） | $O(B)$（直接数组索引 + 稀疏重置，无哈希） |
| 均摊扩容成本 | 每批重分配 $O(G)$ | 每批分配释放 $O(B)$ | 仅随 $G$ 增长均摊 $O(1)$/组 |
| 常驻额外内存 | 0 | 0 | $4G + 8 \cdot \min(B, G)$ 字节（约 4 MB / 1M 组） |

其中 $G$ 为总分组数，$B$ 为单批行数。

---

## 4. 遇到的问题、权衡与演进过程

在关联 Issue #27914 中，作者系统性地评估并排除了几种备选优化方案：

1. **按分组排序批内访问以改善缓存局部性**：
   - 思路：在将批内新值与 `self.min_max[group_index]` 比较之前，先按 `group_index` 对当前批触及的分组排序，期望按升序地址访问。
   - 结果：**显著变慢**（10K 分组慢 **+141%**，1M 分组慢 **+22%**）。原因是排序本身开销大于收益，而且每个分组的 `Vec<u8>` 是在该分组首次被赋非空值时独立 `malloc` 的，物理地址并不按 `group_index` 有序排列。
2. **用单一连续 Arena/Buffer 替代每组独立 `Vec<u8>`**：
   - 思路：消除约 11% 的 `malloc`/`free` 开销。
   - 权衡：一旦最值被替换就需要垃圾回收/压缩（compaction），改动规模大；历史 PR #18006 曾探索过大规模重构但未能合入。因此本 PR 保持聚焦、低风险。
3. **在每组中内联存储短前缀（inline prefix）**：
   - 思路：多数比较无需解引用堆指针。
   - 权衡：高度依赖数据分布（对 URL 等共享长前缀的字符串无效），需要更贴近真实分布的基准测试再评估。
4. **为什么使用 `Vec<u32>` 而不是 `Vec<Option<&[u8]>>`**：
   - 批间保留的 `Vec` 不能携带指向已释放 batch 的生命周期 `&'a [u8]`；存储 `u32` 行号既解决了生命周期问题，又把单组空间压到 4 字节。
   - 代价是需要先把 `iter` 收集到临时 `values: Vec<Option<&[u8]>>`（每批 8192 行约 128 KB，常驻 L2 缓存，开销极小）。
5. **端到端收益边界的诚实评估**：
   - 作者明确指出，高基数下剩余的主要开销是随机访问分组已有值时的 L3/内存缓存未命中（`memcmp` 占 ~39%），本 PR 不改变这一部分；在多分区并行的 ClickBench 上，单个分区看到的分组数较少，因此端到端无显著变化；真正的收益出现在**单分区处理大量分组**的场景（例如大任务上的 Partial Hash Aggregate）。

---

## 5. Review 评论与社区讨论

截至抓取数据时间（2026-12-01），PR #27920 处于 **OPEN** 状态，`Rust (fork)` CI 检查已全部通过，尚无 Reviewer 评论或 Issue 评论。

历史背景讨论（来自 #17897 与 #18044）：
- 在 #17897 中，`@alamb` 曾提出过将 `locations` 作为结构体字段复用的想法，但担心 `Vec<MinMaxLocation>` 会带来 8–16 字节/分组的内存开销，因而提议先尝试 `HashMap`（即 #18044）。
- 本 PR 通过 `Vec<u32>` + `NO_ROW` 哨兵值将常驻开销压缩到仅 **4 字节/分组**，同时配合 `batch_groups` 实现 $O(\text{batch\_size})$ 的稀疏重置，完美结合了直接索引的速度与 `HashMap` 的线性扩展性。

---

## 6. 测试覆盖与性能验证

### 6.1 单元测试

在 `datafusion/functions-aggregate/src/min_max/min_max_bytes.rs` 的 `mod tests` 中：
- **`update_batch_matches_reference`（新增）**：
  - 使用固定种子 `StdRng::seed_from_u64(7)`，分别对 `MIN` 和 `MAX` 运行 200 个随机批次。
  - 每批随机增长分组数（0..4）、随机批长度（0..40）、80% 非空概率、随机 0..4 字节内容、批内重复分组、仅含 null 的分组，并以 30% 概率在批间调用随机 `EmitTo::First(n)`。
  - 每一步都将 `MinMaxBytesState` 的输出与朴素参考实现逐组比对，并断言 `state.size() == expected_size(&state)`，最后用 `EmitTo::All` 比对剩余全部状态。
- **`update_batch_for_each_bytes_type`（新增）**：
  - 通过公开入口 `GroupsAccumulator::update_batch` 和 `evaluate(EmitTo::All)` 测试全部 6 种字节类型：`Utf8`、`LargeUtf8`、`Utf8View`、`Binary`、`LargeBinary`、`BinaryView`，覆盖 `MIN` 和 `MAX`。
  - 构造 2 个包含批内重复分组、null 值以及 `BooleanArray` 过滤条件（含 `Some(true)`、`Some(false)` 和 `None`）的批次，验证过滤与多批合并语义完全正确。
- **`expected_size` & `size_tracks_growth_and_emit_reuse`（更新）**：
  - 更新 `expected_size` 计入 `batch_best_row.capacity() * size_of::<u32>()` 和 `batch_groups.capacity() * size_of::<usize>()`，确保现有内存跟踪测试与 `EmitTo` 复用测试全部通过。
- 现有 `min_max_bytes` 单元测试与 aggregate sqllogictests 均通过。

### 6.2 性能基准测试

1. **新增微基准 `min_max_bytes_hash_aggregate`**（`cargo bench -p datafusion-functions-aggregate --bench min_max_bytes`，对比 `main`，4M 行，~35 字节随机字符串，以下所有改进均满足 $p < 0.05$）：

| 去重分组数 (`distinct keys`) | `min`, `Utf8` | `max`, `Utf8` | `min`, `Utf8View` | `max`, `Utf8View` |
|---|---|---|---|---|
| 100 | −13% | −9% | −11% | −8% |
| 10,000 | −15% | −18% | −20% | −18% |
| 100,000 | −20% | −16% | −20% | −23% |
| 1,000,000 | **−26% (549 → 407 ms)** | −17% | −25% | −26% |
| 4,000,000 | −25% | −17% | −20% | **−27%** |

2. **既有微基准 `min_max_bytes/10` … `min_max_bytes/500`**（每批全是新分组，验证无二次退化）：
   - 提速 **22% 至 37%**，且保持严格线性扩展。

3. **端到端 ClickBench 验证**（单文件 `hits.parquet`，`dfbench`，`release-nonlto`，64 核，两轮交替共 10 次取中位数）：
   - 包含字符串 `MIN` 的查询：Q21 −2.8%、Q22 +2.2%、Q28 −2.5%；不含字符串 `MIN`/`MAX` 的对照组 Q16 为 +5.0%（噪声范围内）。由于 64 核高分区并行导致每分区组数较少且耗时集中在其他算子，端到端无显著变化。

---

# English Report

## 1. Background & Problem Statement

In Apache DataFusion, grouped `MIN`/`MAX` over variable-length byte types (`Utf8`, `LargeUtf8`, `Utf8View`, `Binary`, `LargeBinary`, `BinaryView`) is implemented by `MinMaxBytesAccumulator` and its internal `MinMaxBytesState` in `datafusion/functions-aggregate/src/min_max/min_max_bytes.rs`.

This implementation previously underwent a notable performance fix:
1. **Original implementation (before #18044, tracked in #17897)**: On every `update_batch` call, it allocated `let mut locations = vec![MinMaxLocation::ExistingMinMax; total_num_groups]` so that each group's owned `Vec<u8>` would be updated at most once per batch. However, when each batch introduced new groups (e.g., 8K per batch), the allocation and initialization work grew quadratically ($O(G^2)$), severely degrading high-cardinality queries such as `SELECT l_orderkey, l_partkey, min(l_comment) FROM lineitem GROUP BY l_orderkey, l_partkey`.
2. **PR #18044**: Replaced the `locations` vector with a fresh per-batch `HashMap<usize, &[u8]>::with_capacity(group_indices.len())`, restoring linear $O(\text{batch\_size})$ per-batch scaling.

However, in **#27914**, the author observed that grouped `MIN`/`MAX` over strings/binary still slows down substantially per row as group cardinality rises. This pattern (e.g., `SELECT user_id, max(email) FROM t GROUP BY user_id`) was encountered in Apache DataFusion Comet (`apache/datafusion-comet#7146`), where hash aggregation for string `min`/`max` beat sort + streaming aggregate by several times at low cardinality, but lost at millions of groups.

Feeding `MinMaxBytesAccumulator` 4M rows (batches of 8192, random keys numbered in first-seen order) showed:

| Distinct keys | Total time | Relative per-row cost vs. 10K |
|---|---|---|
| 10K | 66 ms | 1.0x |
| 100K | 150 ms | ~2.3x |
| 1M | 551 ms | **> 8.3x** |
| 4M | 666 ms | > 10x |

A `perf` profile of the 1M-key benchmark revealed:
- **~39%** in `memcmp`, comparing incoming values against each group's existing value (dominated by cache misses on random group heap allocations);
- **~13%** in `MinMaxBytesState::update_batch` itself, largely per-row hashing, probing, and per-batch allocation/deallocation of `HashMap<usize, &[u8]>`;
- **~11%** in `malloc`/`free` for each group's individual `Vec<u8>`;
- **~9%** in byte copies.

The core insight is that the map is keyed by dense group indices `0..total_num_groups` solely to ensure each group's owned value is updated at most once per batch. Direct indexing into a reused scratch vector combined with sparse resetting eliminates all hashing overhead while preserving $O(\text{batch\_size})$ per-batch cost.

---

## 2. Overview of Key Changes

This PR modifies 2 files (`+304 / -35`):

1. **`datafusion/functions-aggregate/src/min_max/min_max_bytes.rs` (`+190 / -27`)**
   - Removed `datafusion_common::{HashMap, hash_map::Entry}` imports.
   - Added two reused scratch vectors to `MinMaxBytesState`:
     - `batch_best_row: Vec<u32>`: indexed by `group_index`, storing the row index in the current batch holding that group's best new value, or sentinel `const NO_ROW: u32 = u32::MAX`.
     - `batch_groups: Vec<usize>`: records the distinct group indices whose `batch_best_row` entry was set in the current batch.
   - Rewrote `MinMaxBytesState::update_batch` to use direct indexing + sparse reset instead of building a per-batch `HashMap<usize, &[u8]>`.
   - Updated `MinMaxBytesState::emit_to` (`EmitTo::All` releases both scratch vectors; `EmitTo::First(n)` truncates `batch_best_row`) and `MinMaxBytesState::size` (accounts for both vectors' capacities).
   - Added unit tests `update_batch_matches_reference` and `update_batch_for_each_bytes_type`, and updated `expected_size`.

2. **`datafusion/functions-aggregate/benches/min_max_bytes.rs` (`+114 / -8`)**
   - Generalized `create_bytes_accumulator(data_type, is_min)`.
   - Added `HashAggregateInput`, `hash_aggregate_input`, and `bench_min_max_bytes_hash_aggregate` to simulate realistic hash-aggregate feeding (4M rows, random keys, first-seen group numbering across batches) for `100`, `10_000`, `100_000`, `1_000_000`, and `4_000_000` distinct keys across `Utf8`/`Utf8View` and `min`/`max`.

---

## 3. Solution Design & Implementation Details

### 3.1 State Representation (`MinMaxBytesState`)

```rust
struct MinMaxBytesState {
    min_max: Vec<Option<Vec<u8>>>,
    data_type: DataType,
    total_data_bytes: usize,
    total_data_capacity: usize,
    batch_best_row: Vec<u32>,
    batch_groups: Vec<usize>,
}

const NO_ROW: u32 = u32::MAX;
```

- **Compact sentinel encoding**: Storing `u32` row indices costs only **4 bytes per group** (~4 MB for 1M groups), avoiding the 8–16 bytes/group concern previously raised on #17897. `u32::MAX` serves as `NO_ROW`.
- **Between-batch invariant**: After every `update_batch` call, every entry in `batch_best_row` is `NO_ROW` and `batch_groups` is empty.

### 3.2 `update_batch` Algorithm (Before vs. After)

**Before (#18044)**: Allocated a new `HashMap::<usize, &[u8]>::with_capacity(group_indices.len())` per batch, performed hashed `entry(group_index)` lookups per non-null row, iterated over map entries to call `self.set_value`, and dropped the map.

**After (#27920)**:
1. **Grow scratch lazily**:
   ```rust
   self.min_max.resize(total_num_groups, None);
   if self.batch_best_row.len() < total_num_groups {
       self.batch_best_row.resize(total_num_groups, NO_ROW);
   }
   ```
   Because `batch_best_row` persists across batches, only newly added groups are initialized to `NO_ROW`.
2. **Materialize batch slices & guard sentinel overflow**:
   ```rust
   let values: Vec<Option<&[u8]>> = iter.into_iter().collect();
   if values.len() >= NO_ROW as usize {
       return internal_err!("MinMaxBytesAccumulator batch of {} rows", values.len());
   }
   ```
   Materializing `values` allows $O(1)$ lookup by `best_row as usize` without storing 16-byte slices in the persistent scratch buffer, and guards against batch lengths reaching `u32::MAX`.
3. **Single pass over batch rows**:
   For each non-null `(row, (new_val, &group_index))`:
   - Read `best_row = self.batch_best_row[group_index]`.
   - If `best_row != NO_ROW`, compare `new_val` against `values[best_row as usize]`.
   - Otherwise, compare `new_val` against `self.min_max[group_index]` (or accept unconditionally if `None`).
   - If `replaces`: push `group_index` to `self.batch_groups` only when `best_row == NO_ROW` (avoiding duplicates), and set `self.batch_best_row[group_index] = row as u32`.
4. **Apply updates & sparsely reset**:
   Temporarily `std::mem::take(&mut self.batch_groups)` to satisfy the borrow checker while calling `self.set_value(group_index, best)`, resetting each touched `self.batch_best_row[group_index]` back to `NO_ROW` via `std::mem::replace`, then clearing and restoring `self.batch_groups` to retain its capacity.

### 3.3 `emit_to` & Memory Accounting (`size`)

- **`EmitTo::All`**: Releases both scratch vectors (`self.batch_best_row = vec![]`, `self.batch_groups = vec![]`).
- **`EmitTo::First(n)`**: Since every entry in `batch_best_row` is `NO_ROW` between batches, dropping the emitted groups' slots is an $O(1)$ truncation:
  ```rust
  self.batch_best_row
      .truncate(self.batch_best_row.len().saturating_sub(n));
  ```
- **`size(&self)`**: Adds `self.batch_best_row.capacity() * size_of::<u32>() + self.batch_groups.capacity() * size_of::<usize>()` so DataFusion's memory pool accurately accounts for the retained scratch memory.

### 3.4 Complexity Comparison

| Metric | Pre-#18044 (`Vec`) | #18044 (`HashMap`) | PR #27920 (Direct + Sparse Reset) |
|---|---|---|---|
| Per-batch time | $O(G + B)$ ($O(G^2/B)$ total) | $O(B)$ (hash + probe + alloc) | $O(B)$ (direct index + sparse reset) |
| Retained extra memory | 0 | 0 | $4G + 8\min(B, G)$ bytes (~4 MB / 1M groups) |

---

## 4. Challenges, Trade-offs & Evolution

In linked issue #27914, the author investigated and ruled out several alternative optimizations:
1. **Sorting touched groups per batch to improve memory access locality**: Tested and found **slower** (+141% at 10K keys, +22% at 1M keys). Sorting overhead exceeded any prefetch gain, and because each group's `Vec<u8>` is heap-allocated upon first non-null insertion rather than in group-index order, ascending group indices do not correspond to ascending memory addresses.
2. **Single-buffer arena instead of per-group `Vec<u8>`**: Could recover ~11% `malloc`/`free` overhead, but requires garbage collection/compaction when values are replaced and represents a large redesign (previously explored in unmerged #18006).
3. **Inline short prefix per group**: Could avoid heap dereferences during comparison, but is sensitive to value distributions (ineffective for shared prefixes like URLs) and requires realistic distribution benchmarks first.
4. **Row index (`u32`) vs. storing `&[u8]`**: A reused struct field cannot hold batch-scoped references `&'a [u8]`; storing `u32` row indices solves the lifetime constraint and halves/quarters memory footprint at the modest cost of collecting `iter` into a temporary per-batch `Vec<Option<&[u8]>>`.
5. **Remaining bottleneck**: At high cardinality, the remaining cost is primarily `memcmp` cache misses on random groups' existing values, which this PR intentionally leaves untouched.

---

## 5. Reviewer Comments & Discussion

As of the snapshot date (2026-12-01), PR #27920 is **OPEN** with `Rust (fork)` CI passing and no review or issue comments yet.

Historical context from #17897 and #18044:
- In #17897, `@alamb` suggested reusing a `Vec<MinMaxLocation>` field on the struct, but noted it could incur 8–16 bytes/group of retained overhead and suggested evaluating a `HashMap` (which became #18044).
- PR #27920 revisits the reused-vector idea with a compact 4-byte `u32` sentinel plus a sparse `batch_groups` reset list, achieving both $O(B)$ per-batch scaling and direct-index speed.

---

## 6. Test Coverage & Verification

### 6.1 Unit Tests (`datafusion/functions-aggregate/src/min_max/min_max_bytes.rs`)

- **`update_batch_matches_reference` (new)**: Drives `MinMaxBytesState` with 200 seeded random batches (`StdRng::seed_from_u64(7)`) for both `MIN` and `MAX`, exercising repeated groups within a batch, null-only groups, growing group counts, and random `EmitTo::First(n)` calls (30% chance per step). Verifies every emitted result against a plain reference `Vec<Option<Vec<u8>>>` and checks `state.size() == expected_size(&state)` after every batch.
- **`update_batch_for_each_bytes_type` (new)**: Tests all 6 byte types (`Utf8`, `LargeUtf8`, `Utf8View`, `Binary`, `LargeBinary`, `BinaryView`) for both `MIN` and `MAX` via the `GroupsAccumulator` trait across two batches with repeated groups, nulls, and a `BooleanArray` filter containing `Some(true)`, `Some(false)`, and `None`.
- **`expected_size` & `size_tracks_growth_and_emit_reuse` (updated)**: Updated to include `batch_best_row` and `batch_groups` capacities.
- Existing `min_max_bytes` unit tests and aggregate sqllogictests pass.

### 6.2 Benchmarks

1. **New `min_max_bytes_hash_aggregate` microbenchmark** (`cargo bench -p datafusion-functions-aggregate --bench min_max_bytes`, vs. `main`, 4M rows, ~35-byte synthetic strings; all changes statistically significant at $p < 0.05$):

| Distinct keys | `min`, `Utf8` | `max`, `Utf8` | `min`, `Utf8View` | `max`, `Utf8View` |
|---|---|---|---|---|
| 100 | −13% | −9% | −11% | −8% |
| 10,000 | −15% | −18% | −20% | −18% |
| 100,000 | −20% | −16% | −20% | −23% |
| 1,000,000 | **−26% (549 → 407 ms)** | −17% | −25% | −26% |
| 4,000,000 | −25% | −17% | −20% | **−27%** |

2. **Existing `min_max_bytes/10` … `min_max_bytes/500`** (every batch introduces new groups): **22% to 37% faster** while preserving linear scaling.

3. **End-to-end ClickBench** (`hits.parquet`, `dfbench`, `release-nonlto`, 64 cores, median of 10 runs over two alternating rounds): No measurable change on string-`MIN` queries (Q21 −2.8%, Q22 +2.2%, Q28 −2.5%, vs. +5.0% noise on Q16 which has no string `MIN`/`MAX`), because high partition counts leave fewer groups per accumulator and runtime is dominated elsewhere. The gains materialize when a single partition aggregates many groups (e.g., partial aggregate on a large task).
