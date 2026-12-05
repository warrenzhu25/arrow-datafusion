# Apache DataFusion & DataFusion Comet — Complete PR Technical Reports (Merged Edition) / PR 技术报告合集（合并版）

本文档合并了全部 **16 份** Apache DataFusion 与 Apache DataFusion Comet 的中英文双语 PR 技术报告（包含 7 个已提交 PR 与 9 个本地/Fork 已准备待提交分支）。

This document merges all **16** bilingual (Chinese + English) technical reports for Apache DataFusion and Apache DataFusion Comet (7 submitted PRs and 9 prepared unsubmitted local/fork branches).

## 目录 / Table of Contents

- **Part 1: Apache DataFusion — 已提交 PR / Submitted PRs**
  - 1. DataFusion PR #27920 — MIN/MAX Bytes Without Per-Batch HashMap (`datafusion-pr-27920-min-max-bytes-no-hashmap.md`)
  - 2. DataFusion PR #27936 — Preserve Unique Right-Branch Aliases in Set Operations (`datafusion-pr-27936-set-expr-right-branch-aliases.md`)
  - 3. DataFusion PR #27938 — Compact List<Dictionary> Aggregate Spill Chunks (`datafusion-pr-27938-list-dict-aggregate-spill.md`)
- **Part 2: Apache DataFusion — 本地/Fork 已准备待提交 / Prepared Unsubmitted Drafts**
  - 4. DataFusion Draft — Recompute Derived State in AggregateExec::with_new_aggr_exprs (`datafusion-draft-aggregate-exec-builder-aggr-exprs.md`)
  - 5. DataFusion Draft (#26339) — Spark Implicit Cast in last_day, monthname, weekday, round & unbase64 (`datafusion-draft-26339-spark-implicit-cast.md`)
  - 6. DataFusion Draft — Prune Through Casts from Binary to String Types (`datafusion-draft-prune-binary-to-string-cast.md`)
  - 7. DataFusion WIP Draft (#25509) — Read binary_as_string Columns as Binary and Cast (UTF-8 Validation) (`datafusion-draft-25509-binary-as-string-invalid-utf8.md`)
- **Part 3: Apache DataFusion Comet — 已提交 PR / Submitted PRs**
  - 8. Comet PR #7776 — Translate parquet.columnindex.truncate.length for Native Iceberg Writes (`comet-pr-7776-iceberg-columnindex-truncate-length.md`)
  - 9. Comet PR #7787 — Cut JVM Columnar Shuffle Batches by Bytes as Well as Rows (`comet-pr-7787-jvm-shuffle-batch-byte-budget.md`)
  - 10. Comet PR #7809 — Return Error Instead of Panicking When Shuffle Strings Pass 2 GiB (`comet-pr-7809-shuffle-string-2gib-error.md`)
  - 11. Comet PR #7817 — Run Native Sort Aggregates Without the Sort on Grouping Keys (`comet-pr-7817-native-sort-aggregate-without-sort.md`)
- **Part 4: Apache DataFusion Comet — 本地/Fork 已准备待提交 / Prepared Unsubmitted Drafts**
  - 12. Comet Draft (#7501) — Grouped Accumulator Offset Overflow & O(emitted) EmitTo::First (`comet-draft-7501-collect-list-offset-overflow.md`)
  - 13. Comet Draft — Native Delta Scans on Single-Container ADLS Gen2 Tables (`comet-draft-delta-abfs-single-container.md`)
  - 14. Comet Draft — Report Split Classloader Instead of Version Mismatch on NoClassDefFoundError (`comet-draft-delta-classloader-warning.md`)
  - 15. Comet Draft (#7074) — Optimize JVM Columnar Shuffle Insert Loop (4 Commits) (`comet-draft-7074-jvm-shuffle-insert-loop.md`)
  - 16. Comet Draft (#7269) — Native Shuffle Writer Offset Overflow Retry & Oversized Block Splitting (`comet-draft-7269-native-shuffle-offset-overflow.md`)

---

## Part 1: Apache DataFusion — 已提交 PR / Submitted PRs

### 1. DataFusion PR #27920 — MIN/MAX Bytes Without Per-Batch HashMap

> Source file: [`datafusion-pr-27920-min-max-bytes-no-hashmap.md`](./datafusion-pr-27920-min-max-bytes-no-hashmap.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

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

##### 2. 核心改动总览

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

##### 3. 解决方案与实现细节

###### 3.1 数据结构变更（`MinMaxBytesState`）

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

###### 3.2 `update_batch` 算法对比（Before vs. After）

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

###### 3.3 `emit_to` 与 `size()` 内存记账

- **`EmitTo::All`**：将 `self.batch_best_row = vec![]`、`self.batch_groups = vec![]` 彻底释放内存。
- **`EmitTo::First(n)`**：由于批间不变量保证了 `batch_best_row` 全为 `NO_ROW`，无需逐个搬移剩余元素，直接调用：
  ```rust
  self.batch_best_row
      .truncate(self.batch_best_row.len().saturating_sub(n));
  ```
  这是 $O(1)$ 操作，且保持长度与剩余 `self.min_max` 对齐（`saturating_sub` 防御性处理 `batch_best_row` 尚未扩容的情况）。
- **`size(&self)`**：将 `self.batch_best_row.capacity() * size_of::<u32>()` 与 `self.batch_groups.capacity() * size_of::<usize>()` 计入返回值，确保 DataFusion 内存池（MemoryPool / Spill 触发）能够精确感知这部分常驻开销。

###### 3.4 时间与空间复杂度分析

| 维度 | 原版 (#17897 前) | #18044 (`HashMap`) | 本 PR (#27920) |
|---|---|---|---|
| 单批时间复杂度 | $O(G + B)$（总计 $O(G^2/B)$） | $O(B)$（带哈希/探测/分配常数） | $O(B)$（直接数组索引 + 稀疏重置，无哈希） |
| 均摊扩容成本 | 每批重分配 $O(G)$ | 每批分配释放 $O(B)$ | 仅随 $G$ 增长均摊 $O(1)$/组 |
| 常驻额外内存 | 0 | 0 | $4G + 8 \cdot \min(B, G)$ 字节（约 4 MB / 1M 组） |

其中 $G$ 为总分组数，$B$ 为单批行数。

---

##### 4. 遇到的问题、权衡与演进过程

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

##### 5. Review 评论与社区讨论

截至抓取数据时间（2026-12-01），PR #27920 处于 **OPEN** 状态，`Rust (fork)` CI 检查已全部通过，尚无 Reviewer 评论或 Issue 评论。

历史背景讨论（来自 #17897 与 #18044）：
- 在 #17897 中，`@alamb` 曾提出过将 `locations` 作为结构体字段复用的想法，但担心 `Vec<MinMaxLocation>` 会带来 8–16 字节/分组的内存开销，因而提议先尝试 `HashMap`（即 #18044）。
- 本 PR 通过 `Vec<u32>` + `NO_ROW` 哨兵值将常驻开销压缩到仅 **4 字节/分组**，同时配合 `batch_groups` 实现 $O(\text{batch\_size})$ 的稀疏重置，完美结合了直接索引的速度与 `HashMap` 的线性扩展性。

---

##### 6. 测试覆盖与性能验证

###### 6.1 单元测试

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

###### 6.2 性能基准测试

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

#### English Report

##### 1. Background & Problem Statement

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

##### 2. Overview of Key Changes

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

##### 3. Solution Design & Implementation Details

###### 3.1 State Representation (`MinMaxBytesState`)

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

###### 3.2 `update_batch` Algorithm (Before vs. After)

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

###### 3.3 `emit_to` & Memory Accounting (`size`)

- **`EmitTo::All`**: Releases both scratch vectors (`self.batch_best_row = vec![]`, `self.batch_groups = vec![]`).
- **`EmitTo::First(n)`**: Since every entry in `batch_best_row` is `NO_ROW` between batches, dropping the emitted groups' slots is an $O(1)$ truncation:
  ```rust
  self.batch_best_row
      .truncate(self.batch_best_row.len().saturating_sub(n));
  ```
- **`size(&self)`**: Adds `self.batch_best_row.capacity() * size_of::<u32>() + self.batch_groups.capacity() * size_of::<usize>()` so DataFusion's memory pool accurately accounts for the retained scratch memory.

###### 3.4 Complexity Comparison

| Metric | Pre-#18044 (`Vec`) | #18044 (`HashMap`) | PR #27920 (Direct + Sparse Reset) |
|---|---|---|---|
| Per-batch time | $O(G + B)$ ($O(G^2/B)$ total) | $O(B)$ (hash + probe + alloc) | $O(B)$ (direct index + sparse reset) |
| Retained extra memory | 0 | 0 | $4G + 8\min(B, G)$ bytes (~4 MB / 1M groups) |

---

##### 4. Challenges, Trade-offs & Evolution

In linked issue #27914, the author investigated and ruled out several alternative optimizations:
1. **Sorting touched groups per batch to improve memory access locality**: Tested and found **slower** (+141% at 10K keys, +22% at 1M keys). Sorting overhead exceeded any prefetch gain, and because each group's `Vec<u8>` is heap-allocated upon first non-null insertion rather than in group-index order, ascending group indices do not correspond to ascending memory addresses.
2. **Single-buffer arena instead of per-group `Vec<u8>`**: Could recover ~11% `malloc`/`free` overhead, but requires garbage collection/compaction when values are replaced and represents a large redesign (previously explored in unmerged #18006).
3. **Inline short prefix per group**: Could avoid heap dereferences during comparison, but is sensitive to value distributions (ineffective for shared prefixes like URLs) and requires realistic distribution benchmarks first.
4. **Row index (`u32`) vs. storing `&[u8]`**: A reused struct field cannot hold batch-scoped references `&'a [u8]`; storing `u32` row indices solves the lifetime constraint and halves/quarters memory footprint at the modest cost of collecting `iter` into a temporary per-batch `Vec<Option<&[u8]>>`.
5. **Remaining bottleneck**: At high cardinality, the remaining cost is primarily `memcmp` cache misses on random groups' existing values, which this PR intentionally leaves untouched.

---

##### 5. Reviewer Comments & Discussion

As of the snapshot date (2026-12-01), PR #27920 is **OPEN** with `Rust (fork)` CI passing and no review or issue comments yet.

Historical context from #17897 and #18044:
- In #17897, `@alamb` suggested reusing a `Vec<MinMaxLocation>` field on the struct, but noted it could incur 8–16 bytes/group of retained overhead and suggested evaluating a `HashMap` (which became #18044).
- PR #27920 revisits the reused-vector idea with a compact 4-byte `u32` sentinel plus a sparse `batch_groups` reset list, achieving both $O(B)$ per-batch scaling and direct-index speed.

---

##### 6. Test Coverage & Verification

###### 6.1 Unit Tests (`datafusion/functions-aggregate/src/min_max/min_max_bytes.rs`)

- **`update_batch_matches_reference` (new)**: Drives `MinMaxBytesState` with 200 seeded random batches (`StdRng::seed_from_u64(7)`) for both `MIN` and `MAX`, exercising repeated groups within a batch, null-only groups, growing group counts, and random `EmitTo::First(n)` calls (30% chance per step). Verifies every emitted result against a plain reference `Vec<Option<Vec<u8>>>` and checks `state.size() == expected_size(&state)` after every batch.
- **`update_batch_for_each_bytes_type` (new)**: Tests all 6 byte types (`Utf8`, `LargeUtf8`, `Utf8View`, `Binary`, `LargeBinary`, `BinaryView`) for both `MIN` and `MAX` via the `GroupsAccumulator` trait across two batches with repeated groups, nulls, and a `BooleanArray` filter containing `Some(true)`, `Some(false)`, and `None`.
- **`expected_size` & `size_tracks_growth_and_emit_reuse` (updated)**: Updated to include `batch_best_row` and `batch_groups` capacities.
- Existing `min_max_bytes` unit tests and aggregate sqllogictests pass.

###### 6.2 Benchmarks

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

---

### 2. DataFusion PR #27936 — Preserve Unique Right-Branch Aliases in Set Operations

> Source file: [`datafusion-pr-27936-set-expr-right-branch-aliases.md`](./datafusion-pr-27936-set-expr-right-branch-aliases.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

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

##### 2. 核心改动总览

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

##### 3. 解决方案与实现细节

###### 3.1 修改前 vs. 修改后行为对比

| 表达式类型 | 修改前（#27473） | 修改后（#27936） |
|---|---|---|
| `Expr::Column(c)` | 不修改 | 不修改，且名称预先加入 `reserved` |
| 唯一的 `Expr::Alias(a)`（`name_counts[a.name] == 1`） | 强制改名为 `field.name()`（破坏下游引用） | **保留原别名**，且名称预先加入 `reserved` |
| 重复的 `Expr::Alias(a)`（`name_counts[a.name] > 1`） | 改名为 `field.name()`（可能与同分支其他保留别名冲突） | 使用 `next_unique_name(field.name(), i, &mut reserved)` 分配无冲突名 |
| 其他表达式（字面量、函数调用等） | 强制加别名 `field.name()`（可能与保留别名冲突） | 若 `!reserved.contains(field.name()) \|\| is_dup`，用 `next_unique_name` 重命名；否则保留原名并登记进 `reserved` |

###### 3.2 `project_with_validation` 核心算法（`datafusion/expr/src/logical_plan/builder.rs`）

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

##### 4. 遇到的问题、权衡与演进过程

###### 4.1 两种修复思路的权衡

在 Issue #27927 中，`@adriangb` 曾提出过一种未经验证的思路：
> "One idea, which I have not tested: resolve the clauses against the original aliases, and do the rename only on the final projection of the branch."

作者在本 PR 中选择了在 `project_with_validation` 内**精准保留唯一别名、仅对冲突名消歧**的方案，原因与优势如下：
1. **避免延迟到最终投影前就发生重复字段错误**：在 `select_to_plan` 中，中间的 `Projection` 节点本身要求 `DFSchema` 内不能有重复字段名。如果不在 `project_with_validation` 阶段消歧（例如 `SELECT 1 AS x, 2 AS x` 或两个 `count(*)`），构建中间 `LogicalPlan::Projection` 时就会立刻失败，根本走不到“最终投影”。
2. **保持现有逻辑计划快照稳定**：当不存在冲突时，非 `Column`/非 `Alias` 表达式依然沿用左分支字段名，因此 `datafusion-sql` 中全部 10 个 `union` integration snapshot 测试无需修改即 100% 通过。
3. **防止二次命名冲突**：单纯跳过唯一 `Expr::Alias` 还不够——当右分支把左分支第 1 列的列名用作第 0 列的唯一别名（如 `SELECT 1 AS a, 2 AS b, 3 AS c UNION ALL SELECT 10 AS b, 20, 20` 或 `SELECT 10 AS x, 20 AS x, b AS a FROM t GROUP BY a`），直接按位置借用左分支列名会导致新的重复字段名错误。`reserved` 集合 + `next_unique_name` 完整闭环了这一边界。

###### 4.2 提交演进

1. `94e5ca4a`（`@warrenzhu25`）：提交核心修复逻辑与 `union.slt` 全部新增测试用例。
2. `cbfa5c69`（`@AdamGS`）：将最新 `main` 合并进 PR 分支以触发完整 CI 检查并开始 Review。

---

##### 5. Review 评论与社区讨论

- **Issue #27927**（`@adriangb`）：通过三个精确的 commit（#27473 的父提交 `1841fb6e`、合并提交 `e2dc8b04`、当前 `main` `4b9d3544`）定位了回归来源，不仅复现了 `GROUP BY` 报错，还敏锐地发现了互换别名时 `HAVING` 静默返回错误结果的严重 Bug，并验证了 `UNION`、`INTERSECT`、`EXCEPT`、`QUALIFY`、`DISTINCT ON` 以及单列豁免的条件，同时 `@AdamGS` 协助排查。
- **PR #27936 Issue Comment**（`@AdamGS`，2026-12-02）：
  > "Thanks @warrenzhu25! I'll take a look."
  随后 `@AdamGS` 亲自将 `main` 合并到了 PR 分支（`cbfa5c69`）以运行 CI。目前 PR 尚无 inline code review comments。

---

##### 6. 测试覆盖与性能验证

###### 6.1 新增 SQL Logic Tests（`datafusion/sqllogictest/test_files/union.slt`）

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

###### 6.2 本地与 CI 验证结果

- `cargo test --test sqllogictests -- union`：通过。
- `cargo test -p datafusion-sql --test sql_integration union`：10/10 通过，既有计划快照无变化。
- `cargo test -p datafusion-expr --lib logical_plan::builder`：30/30 通过。
- `cargo fmt --all` & `cargo clippy -p datafusion-expr -p datafusion-sql --all-targets -- -D warnings`：通过。
- CI：`Rust (fork)`、`Check cargo fmt`、`Check semver`、`CodeQL`、`Detect Unused Dependencies`、`Spell Check with Typos` 等全部 PASSED。

---

#### English Report

##### 1. Background & Problem Statement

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

##### 2. Overview of Key Changes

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

##### 3. Solution Design & Implementation Details

###### 3.1 Before vs. After Behavior

| Expression kind | Before (#27473) | After (#27936) |
|---|---|---|
| `Expr::Column(c)` | Unchanged | Unchanged; pre-added to `reserved` |
| Unique `Expr::Alias(a)` (`count == 1`) | Renamed to `field.name()` (breaks downstream clauses) | **Preserved**; pre-added to `reserved` |
| Colliding `Expr::Alias(a)` (`count > 1`) | Renamed to `field.name()` (can collide with preserved alias) | Renamed via `next_unique_name(field.name(), i, &mut reserved)` |
| Other expressions | Always aliased to `field.name()` (can collide with preserved alias) | Renamed via `next_unique_name` if `!reserved.contains(field.name()) \|\| is_dup`; else kept and inserted into `reserved` |

###### 3.2 Algorithm in `project_with_validation` (`datafusion/expr/src/logical_plan/builder.rs`)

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

##### 4. Challenges, Trade-offs & Evolution

###### 4.1 Design Trade-offs

In #27927, `@adriangb` suggested an untested alternative: resolving `GROUP BY`/`HAVING` against original aliases and deferring renaming to the final projection of the branch. PR #27936 instead disambiguates in `project_with_validation` while preserving unique aliases because:
1. **Intermediate `LogicalPlan::Projection` requires unique schema names**: Duplicate names such as `1 AS x, 2 AS x` or repeated `count(*)` must be disambiguated before building the intermediate projection, otherwise `DFSchema` validation fails before reaching any final projection.
2. **Backward-compatible plan snapshots**: Non-`Column`/non-`Alias` expressions still take the left branch's field name whenever it does not collide, keeping all 10 existing `datafusion-sql` union integration plan snapshots completely unchanged.
3. **Secondary collision prevention**: Simply skipping unique aliases is insufficient when a unique right-branch alias matches a left-branch field name at a different position alongside duplicate aliases or unaliased expressions. The `reserved` set + `next_unique_name` fallback handles this cleanly without introducing duplicate field errors.

###### 4.2 Commit History

1. `94e5ca4a` (`@warrenzhu25`): Core fix in `builder.rs` and new tests in `union.slt`.
2. `cbfa5c69` (`@AdamGS`): Merged `main` into `fix-set-expr-right-branch-aliases` to trigger CI and review.

---

##### 5. Reviewer Comments & Discussion

- **Issue #27927 (`@adriangb`)**: Bisected the regression across three commits (`1841fb6e`, `e2dc8b04`, `4b9d3544`), uncovered both the `No field named` error and the silent wrong-result bug with swapped aliases in `HAVING`, verified impact across `UNION`/`INTERSECT`/`EXCEPT`/`QUALIFY`/`DISTINCT ON`, and pinged `@AdamGS`.
- **PR #27936 Comment (`@AdamGS`, 2026-12-02)**:
  > "Thanks @warrenzhu25! I'll take a look."
  Followed immediately by merging `main` into the PR branch (`cbfa5c69`). No inline review comments have been posted yet.

---

##### 6. Test Coverage & Verification

###### 6.1 Added SQL Logic Tests (`datafusion/sqllogictest/test_files/union.slt`)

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

###### 6.2 Verification Results

- `cargo test --test sqllogictests -- union`: passed.
- `cargo test -p datafusion-sql --test sql_integration union`: 10/10 passed, existing snapshots unchanged.
- `cargo test -p datafusion-expr --lib logical_plan::builder`: 30/30 passed.
- `cargo fmt --all` and `cargo clippy -p datafusion-expr -p datafusion-sql --all-targets -- -D warnings`: passed.
- CI checks (`Rust (fork)`, `Check cargo fmt`, `Check semver`, `CodeQL`, `Detect Unused Dependencies`, `Spell Check with Typos`, etc.): all PASSED.

---

### 3. DataFusion PR #27938 — Compact List<Dictionary> Aggregate Spill Chunks

> Source file: [`datafusion-pr-27938-list-dict-aggregate-spill.md`](./datafusion-pr-27938-list-dict-aggregate-spill.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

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

##### 2. 核心改动总览

本 PR 共修改 2 个文件（`+265 / -12`）：

1. **`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`（`+223 / -12`）**
   - 在 `ColumnSize` 枚举中新增变体 `CompactedListDictionary(Vec<usize>)`，记录被标记压缩的 `List<Dictionary>` / `LargeList<Dictionary>` / `FixedSizeList<Dictionary>` 列中每一行的精确字节大小（offset + keys + 该行引用的每个去重字典值计一次）。
   - 更新 `ColumnSize::new` 的 `List`、`LargeList`、`FixedSizeList` 分支，检测子数组是否为 `DataType::Dictionary(_, _)`，并通过新辅助函数 `list_column_size` 与 `list_dictionary_column_size` 计算按行去重的引用数与逐行字节数。
   - 更新 `ColumnSize::compacted`（对 `CompactedListDictionary` 返回 `true`）、`fixed_row`（返回 `None`）、`max_row`（返回 `per_row` 最大值）、`rows(start, end)`（返回 `per_row[start..end]` 之和）。
   - 新增 3 个单元测试（`nested_dictionary_repeated_within_group_is_compacted`、`nested_dictionary_shared_across_groups_stays_shared`、`sliced_and_nullable_nested_dictionaries`），并更新既有测试断言（`max_row` 从按最大元素估算收紧为精确最大行大小）。

2. **`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt`（`+42 / -0`）**
   - 新增 `target_partitions = 1` 和 `target_partitions = 2`、内存限制 `24M`、`repeat('x', 1000)`、每值重复 10 次的 `ARRAY_AGG` 回归测试及 `EXPLAIN ANALYZE` 检查，验证查询在 24 MB 内存限制下成功完成且 `spilled_bytes` 保持在 MB 量级。

---

##### 3. 解决方案与实现细节

###### 3.1 `ColumnSize` 扩展与分支分发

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

###### 3.2 单遍去重计数与提前退出算法（`list_dictionary_column_size`）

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

###### 3.3 复杂度分析

- **时间复杂度**：最坏 $O(N_{\text{keys}} + N_{\text{values}})$ 单遍线性扫描，且当字典跨组高度共享时在 $2 \cdot N_{\text{values}}$ 次不同 `(row, val)` 引用后即提前退出。
- **空间复杂度**：临时 `last_seen` 占 $4 \cdot N_{\text{values}}$ 字节，函数返回时即释放；常驻 `per_row` 仅占 $8 \cdot N_{\text{rows}}$ 字节（通常一个聚合状态批只有几十到几千个分组行）。
- **额外收益**：`CompactedListDictionary::max_row()` 直接取 `per_row` 的精确最大值，比原先 `List::max_row()`（用最长列表长度 × 最大单元素字节数估算）更紧致，避免了不必要的保守切分。

---

##### 4. 遇到的问题、权衡与演进过程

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

##### 5. Review 评论与社区讨论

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

##### 6. 测试覆盖与性能验证

###### 6.1 单元测试（`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`）

`cargo test -p datafusion-physical-plan spilled_row_sizes` 全部 **14/14** 通过，包含 3 个新增测试：
- **`nested_dictionary_repeated_within_group_is_compacted`**：构造 2 个 list 行，每个字典值在各自的行内重复 4 次（key `[0,0,0,0,1,1,1,1]`），行间不共享（每值 1 行引用 `< 2`）。验证 `compacted_columns() == [0]`，且每行精确计入 `4 (list offset) + 4*4 (keys) + (4 + len)`（每个去重字典值只算一次）。
- **`nested_dictionary_shared_across_groups_stays_shared`**：构造 2 个 list 行均引用全部 2 个字典值（key `[0,1,0,1]`，每值 2 行引用 `>= 2`）。验证 `compacted_columns()` 为空，每行仅计入 `4 + 2*4`（list offset + keys）。
- **`sliced_and_nullable_nested_dictionaries`**：
  - 测试切片后的 `List<Dictionary>`（`list.slice(1, 2)`），包含一个 null list 行和一个含重复键的非空行（且原数组含 null 字典键），验证行大小与压缩标记正确。
  - 测试切片后的 `FixedSizeList<Dictionary>`（`fsl.slice(1, 1)`，宽度 2），验证 `base = list.offset() * size` 正确偏移到子字典第 2 组元素。
- 既有 `nested_dictionary_sizes` 断言同步更新，验证 `max_row` 精确等于最大行字节数（`4 + 28 + 13`）而非原先的保守上界（`4 + 2 * 38`）。

###### 6.2 端到端 SQL Logic Tests（`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt`）

`cargo test --test sqllogictests -- aggregate_memory_spill` 通过：
- `memory_limit = '24M'`，`target_partitions = 1`：50 万行、每值组内重复 10 次、1000 字节字典字符串的 `array_agg` 查询正常返回 `32 500000`；`EXPLAIN ANALYZE` 断言发生 spill 且 `spilled_bytes` 为 `MB` 级。
- `memory_limit = '24M'`，`target_partitions = 2`：相同查询正常返回 `32 500000`，不再触发 `ResourcesExhausted`。
- 代码规范：`cargo fmt --all`、`cargo clippy -p datafusion-physical-plan --all-targets -- -D warnings` 及 CI `Rust (fork)` 均通过。

---

#### English Report

##### 1. Background & Problem Statement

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

##### 2. Overview of Key Changes

This PR modifies 2 files (`+265 / -12`):

1. **`datafusion/physical-plan/src/spill/spilled_row_sizes.rs` (`+223 / -12`)**
   - Added `ColumnSize::CompactedListDictionary(Vec<usize>)` to store exact per-row byte sizes (list offset + keys + each distinct dictionary value referenced by that row counted once).
   - Updated `ColumnSize::new` for `DataType::List`, `DataType::LargeList`, and `DataType::FixedSizeList` to detect child `DataType::Dictionary(_, _)` arrays and delegate to `list_column_size` / `list_dictionary_column_size`.
   - Updated `ColumnSize::compacted` (returns `true` for `CompactedListDictionary`), `fixed_row` (`None`), `max_row` (max of `per_row`), and `rows(start, end)` (sum of `per_row[start..end]`).
   - Added 3 unit tests (`nested_dictionary_repeated_within_group_is_compacted`, `nested_dictionary_shared_across_groups_stays_shared`, `sliced_and_nullable_nested_dictionaries`) and tightened an existing `max_row` assertion.

2. **`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt` (`+42 / -0`)**
   - Added end-to-end regression tests under `memory_limit = '24M'` for `target_partitions = 1` and `target_partitions = 2` (500K rows, 10 repeats/value, 1000-byte strings), plus an `EXPLAIN ANALYZE` check asserting spill occurs in `MB`.

---

##### 3. Solution Design & Implementation Details

###### 3.1 `ColumnSize` Dispatch

- `DataType::List(_)` and `DataType::LargeList(_)` call `list_column_size(offsets, len, nulls, values)`. If `values` is a `Dictionary`, it invokes `list_dictionary_column_size`; on `Err(key_width)` (shared or empty), it falls back to `ColumnSize::List(offsets, Box::new(ColumnSize::Fixed(key_width)))`.
- `DataType::FixedSizeList(_, size)` handles sliced arrays accurately by computing `base = list.offset() * size` and passing `|row| (base + row * size, base + (row + 1) * size)` with `offset_width = 0`. On `Err(key_width)`, it falls back to `Self::FixedSizeList(size, Box::new(Self::Fixed(key_width)))`.

###### 3.2 Single-Pass Row-Deduplicated Counting (`list_dictionary_column_size`)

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

##### 4. Challenges, Trade-offs & Evolution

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

##### 5. Reviewer Comments & Discussion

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

##### 6. Test Coverage & Verification

###### 6.1 Unit Tests (`datafusion/physical-plan/src/spill/spilled_row_sizes.rs`)

`cargo test -p datafusion-physical-plan spilled_row_sizes` (14/14 passing):
- **`nested_dictionary_repeated_within_group_is_compacted`**: 2 list rows, each repeating its own dictionary value 4 times (1 referencing row/value < 2). Verifies `compacted_columns() == [0]` and exact per-row sizes (`offset + 4*key + distinct_value_bytes`).
- **`nested_dictionary_shared_across_groups_stays_shared`**: 2 list rows both referencing all values (2 referencing rows/value). Verifies `compacted_columns().is_empty()` and key-only sizing (`offset + 2*key`).
- **`sliced_and_nullable_nested_dictionaries`**: Covers sliced `List<Dictionary>` with a null list row and null dictionary key, plus sliced `FixedSizeList<Dictionary>` verifying `base = list.offset() * size`.
- Updated existing `max_row` assertion to reflect the tighter exact bound (`4 + 28 + 13` vs. `4 + 2 * 38`).

###### 6.2 End-to-End SQL Logic Tests (`datafusion/sqllogictest/test_files/aggregate_memory_spill.slt`)

`cargo test --test sqllogictests -- aggregate_memory_spill`:
- Verified `ARRAY_AGG` over 500K rows of 1000-byte dictionary strings repeating 10 times per group under `memory_limit = '24M'` for both `target_partitions = 1` (with `EXPLAIN ANALYZE` asserting `spilled_bytes=... MB`) and `target_partitions = 2`.
- Passed `cargo fmt --all`, `cargo clippy -p datafusion-physical-plan --all-targets -- -D warnings`, and CI `Rust (fork)`.

---

## Part 2: Apache DataFusion — 本地/Fork 已准备待提交 / Prepared Unsubmitted Drafts

### 4. DataFusion Draft — Recompute Derived State in AggregateExec::with_new_aggr_exprs

> Source file: [`datafusion-draft-aggregate-exec-builder-aggr-exprs.md`](./datafusion-draft-aggregate-exec-builder-aggr-exprs.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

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

##### 2. 核心改动总览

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

##### 3. 解决方案与实现细节

###### 3.1 基于指针相等的快速短路路径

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

###### 3.2 Schema 兼容性校验（`validate_schema_compatibility`）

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

###### 3.3 通过 `try_new_with_schema` 重算派生状态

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

###### 3.4 动态过滤器规格比对与实例复用（`AggrDynFilter::matches_spec`）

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

##### 4. 遇到的问题、权衡与演进过程

1. **API 变更权衡（返回 `Result<Self>`）**：
   - 将签名从 `-> Self` 改为 `-> Result<Self>` 是一次签名变更，但 `with_new_aggr_exprs` 在文档中已明确标注为 `# Public Only for Internal Use`（供 `datafusion-physical-optimizer` 内部调用，不作为外部稳定 API）。改为返回 `Result<Self>` 使 schema 校验和 `try_new_with_schema` 的错误能够显式传播，避免静默构造非法物理算子。
2. **为何不能用 `PartialEq` 做短路**：
   - 在编写和测试过程中明确捕捉到 `AggregateFunctionExpr::PartialEq` 忽略 `distinct` / `ignore_nulls` / `order_bys` 的陷阱（并在单测中显式 `assert_eq!(count_b, count_distinct_b)` 锁定这一事实），最终采用 `Arc::ptr_eq` 作为精确、零成本的短路条件。
3. **动态过滤器的保留 vs. 重建**：
   - 如果一刀切地总是使用 `try_new_with_schema` 新建的 `dynamic_filter`，当优化器仅重写了同一批 `min`/`max` 表达式（如改变排序需求或重新构建 `Arc`）时，会生成新的 `expression_id`，导致之前已经下推到 `DataSourceExec` 的动态过滤器失效（脱钩）。通过 `AggrDynFilter::matches_spec` 精确判断规格一致性，实现了“同规格保链接，异规格必重建”。
4. **当前状态**：
   - 已在本地分支 `fix-aggregate-exec-builder-aggr-exprs` 完成单提交 `f6a78a00`（2026-12-02），尚未提交为上游 GitHub PR。

---

##### 5. Review 评论与社区讨论

本改动目前处于本地/Fork 草稿分支阶段（`fix-aggregate-exec-builder-aggr-exprs`），尚未在 `apache/datafusion` 上开启 PR，因此暂无社区 Review 评论。

---

##### 6. 测试覆盖与性能验证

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

#### English Report

##### 1. Background & Problem Statement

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

##### 2. Overview of Key Changes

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

##### 3. Solution Design & Implementation Details

###### 3.1 Pointer-Based Short-Circuit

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

###### 3.2 Output Schema Compatibility Validation (`validate_schema_compatibility`)

Computes `replacement_schema = create_schema(&self.input.schema(), self.group_by(), &aggr_expr, self.mode)?` and checks:
- Matching field count (`replacement.fields().len() == existing.fields().len()`).
- Per-field equality of `data_type()`, `is_nullable()`, and `metadata()`.
- Field names (aliases) are intentionally allowed to differ in the replacement expressions; passing `Arc::clone(&self.schema)` to `try_new_with_schema` preserves the original output column names for parent operators.

###### 3.3 Full Derived-State Recomputation via `try_new_with_schema`

Calling `AggregateExec::try_new_with_schema` with `self.mode`, `self.group_by()`, `aggr_expr.to_vec()`, `self.clone_filter_exprs()`, `self.input`, `self.input_schema`, and `self.schema` ensures `required_input_ordering`, `input_order_mode`, `PlanProperties`, and `dynamic_filter` are all recomputed consistently through the single canonical constructor, and any previous `TopK`/`DistinctLimit` specialization is safely dropped to `AggregateKind::General`.

###### 3.4 Dynamic Filter Spec Matching (`AggrDynFilter::matches_spec`)

`AggrDynFilter::matches_spec` checks that both filters have the same `accumulator_dyn_filter_info` (`aggr_type` and `aggr_index`) and equal `filter.children()` expressions. If `old_df.matches_spec(new_df)` is true, `new.dynamic_filter = Some(Arc::clone(old_df))` preserves the existing `DynamicFilterPhysicalExpr` instance (and its `expression_id` shared with pushed-down scan filters). Otherwise, the newly built `new.dynamic_filter` (or `None` for non-filterable aggregates like `sum`) takes effect.

---

##### 4. Challenges, Trade-offs & Evolution

1. **Signature change (`Self` → `Result<Self>`)**: Acceptable because `with_new_aggr_exprs` is explicitly marked `# Public Only for Internal Use` (internal to workspace crates such as `datafusion-physical-optimizer`), and returning `Result<Self>` makes schema incompatibilities fail fast rather than silently corrupting plans.
2. **`Arc::ptr_eq` vs. `PartialEq`**: Explicitly avoided `PartialEq` because `AggregateFunctionExpr::PartialEq` ignores `DISTINCT`, `IGNORE NULLS`, and `ORDER BY`.
3. **Preserving pushdown links for unchanged dynamic filters**: Always taking the freshly constructed `dynamic_filter` would mint a new `expression_id` and sever existing scan pushdown references; `matches_spec` preserves links when semantically identical while guaranteeing rebuilds on any kind/column change.
4. **Status**: Single prepared commit `f6a78a00` on local/fork branch `fix-aggregate-exec-builder-aggr-exprs` (2026-12-02), not yet opened as an upstream PR.

---

##### 5. Reviewer Comments & Discussion

This change resides on an unsubmitted local/fork branch (`fix-aggregate-exec-builder-aggr-exprs`), so there are no upstream PR review comments yet.

---

##### 6. Test Coverage & Verification

4 unit tests added in `datafusion/physical-plan/src/aggregates/mod.rs` (`+313` lines):

1. **`with_new_aggr_exprs_recomputes_required_input_ordering`**: Verifies transitioning `array_agg(b)` (unordered) → `array_agg(b ORDER BY b)` (ordered) → `array_agg(b)` (unordered) adds and then removes `required_input_ordering()`.
2. **`with_new_aggr_exprs_validates_output_schema`**: Verifies compatible renamed replacement (`max(b) AS other_name` for `min(b) AS agg_col`) succeeds and keeps the original output schema, while mismatches in data type (`Utf8` vs. `Int64`), nullability (`count` vs. `min`), field metadata (`{"k": "v"}`), and field count all return `Err`.
3. **`with_new_aggr_exprs_updates_dynamic_filter`**: Starting from `Partial` `min(a)`, verifies: freshly allocated `min(a)` preserves `expression_id`; `max(a)` rebuilds with `DynamicFilterAggregateType::Max`; `min(b)` rebuilds targeting column `b`; `sum(a)` drops `dynamic_filter` to `None`; switching back to `min(a)` creates a new dynamic filter.
4. **`with_new_aggr_exprs_short_circuits_by_pointer_not_partial_eq`**: Asserts `count(b) == count(DISTINCT b)` under `PartialEq` yet `with_new_aggr_exprs` applies `count_distinct_b` (`is_distinct() == true`); also verifies on a `TopKMinMax` aggregate (`try_optimize_topk`) that passing `Arc::clone(&min_b)` retains `limit_options()`, whereas passing a newly allocated `min_b_new` drops it.

---

### 5. DataFusion Draft (#26339) — Spark Implicit Cast in last_day, monthname, weekday, round & unbase64

> Source file: [`datafusion-draft-26339-spark-implicit-cast.md`](./datafusion-draft-26339-spark-implicit-cast.md)

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion` |
| **Branch** | `fix-26339-spark-implicit-cast` (Local / Fork draft, not yet submitted upstream) |
| **Status** | Prepared Draft (3 local commits, unsubmitted) |
| **Linked Issues** | `apache/datafusion#26339` (`Closes #26339`) |
| **Changed Files & Diff Stats** | 10 files changed, +293 / -40 lines (cumulative across 3 commits; net diff: 10 files) |
| **Commits** | 1. `9889e0dd16` — `fix(spark): accept implicitly cast arguments in last_day, monthname, weekday, round and unbase64` (2026-10-16 15:44:09 UTC)<br>2. `3761d6c0d4` — `fix(spark): keep LargeBinary result for LargeUtf8 in unbase64, add coverage` (2026-10-16 16:12:28 UTC)<br>3. `1a45c70d01` — `test(spark): document last_day time zone behavior for zoned timestamps` (2026-10-16 16:17:58 UTC) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

在 Apache Spark 中，SQL 函数的类型系统支持较宽松的隐式类型转换（implicit casting）。对于部分日期时间、数学及字符串/编码函数，Spark 会在求值前将入参隐式转换为目标类型：

- `last_day(expr)`：Spark 将参数隐式转换为 `DATE`，因此除 `DATE` 外还接受 `STRING`（`Utf8`、`LargeUtf8`、`Utf8View`）和 `TIMESTAMP`。
- `monthname(expr)` 和 `weekday(expr)`：同样将参数隐式转换为 `DATE`，在 DataFusion 之前只允许 `TIMESTAMP` 隐式转为 `DATE`，拒绝了 `STRING` 参数。
- `round(expr[, scale])`：Spark 会将 `STRING` 隐式转换为 `DOUBLE`（`Float64`）后再执行舍入；DataFusion 之前的 `SparkRound` 仅允许 `Numeric` 隐式转 `Float64`，传入字符串时会报 `Function 'round' failed to match any signature`。
- `unbase64(expr)`：Spark 会将入参（包括数值类型 `Int32`、`Int64` 等）隐式转换为 `STRING` 后再进行 Base64 解码；而 DataFusion 之前的 `SparkUnBase64` 仅允许 `Binary` 和 `String`（转 `Binary`），传入整数等数值类型会报 `Function 'unbase64' requires Binary, but received Int32`。

Issue `apache/datafusion#26339` 跟踪了这五个 Spark 兼容 UDF 缺少隐式类型转换的问题。为了提升 `datafusion-spark` 与 Apache Spark 的 SQL 语义兼容性，需要更新它们的 `Signature` 定义，并妥善处理简化（`simplify`）阶段的类型转换及返回类型推导。

##### 2. 核心改动总览

本次草稿分支共修改 **10 个文件**（5 个 Rust 实现文件 + 5 个 SQL Logic Test 文件）：

| 模块 | 文件路径 | 核心改动 |
| --- | --- | --- |
| 日期时间 UDF | `datafusion/spark/src/function/datetime/last_day.rs` | `SparkLastDay::new()` 的签名从 `Signature::exact([Date32])` 改为 `Signature::coercible`（接受 `Date` 以及隐式转换 `String`、`Timestamp` -> `NativeType::Date`） |
| 日期时间 UDF | `datafusion/spark/src/function/datetime/monthname.rs` | `SparkMonthName::new()` 的隐式源类型从仅 `[Timestamp]` 扩展为 `[Native(logical_string()), Timestamp]` |
| 日期时间 UDF | `datafusion/spark/src/function/datetime/weekday.rs` | `SparkWeekDay::new()` 的隐式源类型从仅 `[Timestamp]` 扩展为 `[Native(logical_string()), Timestamp]` |
| 数学 UDF | `datafusion/spark/src/function/math/round.rs` | `SparkRound::new()` 中 `float64` 的 `Coercion::new_implicit` 源类型从 `[Numeric]` 扩展为 `[Numeric, Native(logical_string())]` |
| 字符串/编码 UDF | `datafusion/spark/src/function/string/base64.rs` | `SparkUnBase64` 签名改为 `Signature::one_of`（分支 1 精确匹配 `Binary`，分支 2 匹配 `String` 并隐式接受 `Numeric` -> `NativeType::String`）；`return_field_from_args` 对 `LargeUtf8` 返回 `LargeBinary`；`simplify` 中显式将 `Utf8`/`LargeUtf8`/`Utf8View` `cast` 为对应的 `Binary`/`LargeBinary`/`BinaryView` 再调用 `decode` |
| 集成测试 | `datafusion/sqllogictest/test_files/spark/datetime/last_day.slt` | 新增字符串（含 `LargeUtf8`、`Utf8View`、时间戳格式字符串、单数字月日、NULL、列输入）、时间戳（无时区/有时区）、非法输入边界测试 |
| 集成测试 | `datafusion/sqllogictest/test_files/spark/datetime/monthname.slt` | 新增 `STRING`（含 `LargeUtf8`、`Utf8View`、NULL、列输入、非法日期串）测试 |
| 集成测试 | `datafusion/sqllogictest/test_files/spark/datetime/weekday.slt` | 新增 `STRING`（含 `LargeUtf8`、`Utf8View`、NULL、列输入、非法日期串）测试 |
| 集成测试 | `datafusion/sqllogictest/test_files/spark/math/round.slt` | 新增 `STRING`（单参/双参、负数、`LargeUtf8`、`Utf8View`、科学计数法 `'1e3'`、NULL、列输入、返回类型 `Float64` 验证、非法字符串）测试 |
| 集成测试 | `datafusion/sqllogictest/test_files/spark/string/base64.slt` | 新增 `LargeUtf8`->`LargeBinary`、`Utf8View`->`Binary`、数值输入（`Int32`/`Int64`/NULL）、无填充 Base64 错误行为测试 |

##### 3. 解决方案与实现细节

###### 3.1 日期时间函数：`SparkLastDay`、`SparkMonthName`、`SparkWeekDay`

- **改动前**：
  - `SparkLastDay::new()` 使用 `Signature::exact(vec![DataType::Date32], Volatility::Immutable)`，完全不接受隐式类型转换。
  - `SparkMonthName::new()` 与 `SparkWeekDay::new()` 使用 `Coercion::new_implicit(TypeSignatureClass::Native(logical_date()), vec![TypeSignatureClass::Timestamp], NativeType::Date)`，仅允许 `Timestamp` 隐式转 `Date`。
- **改动后**：
  三者统一为如下签名：
  ```rust
  Signature::coercible(
      vec![Coercion::new_implicit(
          TypeSignatureClass::Native(logical_date()),
          vec![
              TypeSignatureClass::Native(logical_string()),
              TypeSignatureClass::Timestamp,
          ],
          NativeType::Date,
      )],
      Volatility::Immutable,
  )
  ```
- **效果**：DataFusion 的逻辑计划类型推导/强制转换（type coercion）阶段会自动在 `Utf8`/`LargeUtf8`/`Utf8View` 或任意精度/时区的 `Timestamp` 入参外包一层 `CAST(... AS Date32)`，UDF 内部实现保持纯粹只处理 `Date32`，零额外运行时分支。

###### 3.2 数学函数：`SparkRound`

- **改动前**：`SparkRound::new()` 中 `float64` 分支定义为：
  ```rust
  let float64 = Coercion::new_implicit(
      TypeSignatureClass::Native(logical_float64()),
      vec![TypeSignatureClass::Numeric],
      NativeType::Float64,
  );
  ```
- **改动后**：在源类型列表中加入 `TypeSignatureClass::Native(logical_string())`：
  ```rust
  let float64 = Coercion::new_implicit(
      TypeSignatureClass::Native(logical_float64()),
      vec![
          TypeSignatureClass::Numeric,
          TypeSignatureClass::Native(logical_string()),
      ],
      NativeType::Float64,
  );
  ```
- **效果**：单参数 `round('1.5')` 和双参数 `round('3.14159', 2)` 的字符串入参都会在逻辑计划阶段被隐式转换为 `Float64`，返回类型也为 `Float64`（与 Spark 一致），同时保留了 `round(boolean)` 报错的行为。

###### 3.3 Base64 解码：`SparkUnBase64`

这是本次改动中最有技术细节的部分，涉及签名设计、返回类型推导以及 `simplify` 阶段的二次类型对齐：

1. **为什么不能直接给 `Binary` 的 `Coercion` 添加 `Numeric`？**
   - 在 Arrow / DataFusion 中，没有直接从 `Int32`/`Int64` 等数值类型 `CAST` 到 `Binary` 的转换（即使有，数值的字节表示也不是其十进制 ASCII 字符串）。
   - Spark 的语义是：先把数值转成 `STRING`（例如 `1234` -> `'1234'`），再把该字符串当作 Base64 文本解码（`'1234'` -> `0xd76df8`）。
2. **两分支 `Signature::one_of`**：
   ```rust
   Signature::one_of(
       vec![
           TypeSignature::Coercible(vec![Coercion::new_exact(
               TypeSignatureClass::Binary,
           )]),
           // Spark casts the input to STRING, so numbers are accepted too.
           // Strings are converted to binary in `simplify`.
           TypeSignature::Coercible(vec![Coercion::new_implicit(
               TypeSignatureClass::Native(logical_string()),
               vec![TypeSignatureClass::Numeric],
               NativeType::String,
           )]),
       ],
       Volatility::Immutable,
   )
   ```
   - 传入 `Binary`/`LargeBinary`/`BinaryView` 时精确匹配第一分支，不发生多余转换。
   - 传入 `Utf8`/`LargeUtf8`/`Utf8View` 或 `Numeric` 时匹配第二分支：数值被隐式 `CAST` 为 `Utf8`，字符串保持原样（`Utf8`/`LargeUtf8`/`Utf8View`）。
3. **返回类型推导（`return_field_from_args`）**：
   - 改动前只匹配 `DataType::LargeBinary => DataType::LargeBinary`。
   - 改动后扩展为 `DataType::LargeBinary | DataType::LargeUtf8 => DataType::LargeBinary`，其余返回 `DataType::Binary`。这是因为 `LargeUtf8` 经过 `simplify` 转为 `LargeBinary` 后，`decode(LargeBinary, 'base64pad')` 的输出类型是 `LargeBinary`，必须保持逻辑返回类型与简化后表达式类型一致。
4. **`simplify` 中的显式 `cast`**：
   - `SparkUnBase64::simplify` 将表达式改写为 `datafusion_functions::expr_fn::decode(bin, lit("base64pad"))`。
   - **关键约束**：表达式简化（`ExprSimplifier`）发生在类型强制转换（type coercion）之后，简化生成的 `decode(...)` **不会再经过一轮 type coercion**。如果直接把 `Utf8`/`LargeUtf8`/`Utf8View` 传给 `decode`，会因为类型不匹配而报错或行为异常。
   - 因此在 `simplify` 中通过 `info.get_data_type(&bin)?` 显式按对应关系包装 `cast`：
     - `DataType::Utf8` -> `cast(bin, DataType::Binary)`
     - `DataType::LargeUtf8` -> `cast(bin, DataType::LargeBinary)`
     - `DataType::Utf8View` -> `cast(bin, DataType::BinaryView)`
     - 其他（已是 Binary 族）-> 原样透传。

##### 4. 遇到的问题、权衡与演进过程

从 3 个 commit 的演进可以清晰看到作者在自查和测试中发现并解决的边界问题：

1. **Commit 1 (`9889e0dd16`) — 核心实现**：
   完成了全部 5 个 UDF 的签名更新、`SparkUnBase64::simplify` 改写以及初步的 `.slt` 测试。
2. **Commit 2 (`3761d6c0d4`) — 修复 `LargeUtf8` 返回类型与补齐覆盖**：
   发现当 `SparkUnBase64` 接收 `LargeUtf8` 时，如果统一转成 `Binary` 或 `return_field_from_args` 返回 `Binary`，会导致与原先 `LargeUtf8 -> LargeBinary` 的大字符串处理语义不一致（或 `simplify` 前后返回类型不匹配）。因此在 `return_field_from_args` 中加入 `DataType::LargeUtf8 => DataType::LargeBinary`，并在 `simplify` 中按 `Utf8 -> Binary`、`LargeUtf8 -> LargeBinary`、`Utf8View -> BinaryView` 一一映射，同时补充了 `last_day.slt`、`round.slt`、`base64.slt` 的覆盖用例。
3. **Commit 3 (`1a45c70d01`) — 记录带时区 Timestamp 的语义差异**：
   专门在 `last_day.slt` 中增加了带时区时间戳的用例 `arrow_cast('2024-01-31 23:00:00', 'Timestamp(Second, Some("America/New_York"))')`，明确文档化与 Spark 的已知差异。

**明确记录的 Spark vs. DataFusion 已知语义差异（权衡保留为 DataFusion 现有 cast/decode 行为）**：
- **非法字符串转换**：Spark 在 ANSI 关闭时对 `last_day('foo')`、`monthname('not-a-date')`、`weekday('not-a-date')`、`round('hello')` 返回 `NULL`；DataFusion 的 `CAST` 会直接报错（例如 `Cannot cast string 'foo' to value of Date32 type`）。
- **宽松日期字符串解析**：Spark 接受 `'2016-02'` 或带首尾空格的 `' 2016-02-07 '` 并返回 `2016-02-29`；DataFusion 的字符串转 `Date32` 更严格，会报错。
- **带时区 Timestamp 的 `last_day`**：对于 `2024-01-31 23:00:00 America/New_York`（对应 UTC `2024-02-01 04:00:00`），Spark 按 session 时区（UTC）转换日期并返回 `2024-02-29`，而 DataFusion 使用时间戳自带的时区，返回 `2024-01-31`。
- **无填充 Base64 输入**：`unbase64(12::integer)` 在 Spark 中解码 `'12'` 返回 `0xd7`，而 DataFusion 的 `base64pad` 解码器拒绝未对齐/无填充的 Base64 输入并报错 `Failed to decode value using base64pad`。

##### 5. Review 评论与社区讨论

本分支（`fix-26339-spark-implicit-cast`）目前为本地/Fork 准备好的草稿分支，**尚未向上游提交 PR**，因此暂无社区 Review 评论。

##### 6. 测试覆盖与性能验证

所有行为均通过 `datafusion/sqllogictest` 下的 5 个 Spark 测试文件验证，覆盖标量、列向量、`Utf8`/`LargeUtf8`/`Utf8View`、NULL 及错误路径：

- **`last_day.slt`**：
  - 字符串：`last_day('2016-02-07')`、`::string`、`LargeUtf8`、`Utf8View`、带空格/T 分隔符的时间戳字符串（`'2016-02-07 01:02:03'`、`'2016-02-07T01:02:03'`）、非补零日期 `'2016-2-7'`、`null::string`、`VALUES` 多行列输入。
  - 时间戳：`TIMESTAMP '2016-02-07 01:02:03'`、`Timestamp(Microsecond, None)`、带时区 `Timestamp(Second, Some("America/New_York"))`。
  - 错误路径：`'foo'`、`'2016-02'`、`' 2016-02-07 '`、`'2016-02-31'::string`、`123`（`Function 'last_day' requires Date, but received Int64`）、参数个数错误（0 个或 2 个）。
- **`monthname.slt` & `weekday.slt`**：
  - `'2016-02-07'`、`LargeUtf8`、`Utf8View`、`null::string`、`VALUES` 列输入，以及 `'not-a-date'` 报错断言。
- **`round.slt`**：
  - `round('1.5')`、`round('-2.5'::varchar)`、`round('3.14159', 2)`、`round(LargeUtf8('125'), -1)`、`round(Utf8View('2.345'), 2)`、`VALUES` 列输入、`round('1e3')`、`round(null::varchar)`、`arrow_typeof(round('1.5')) == Float64`、以及 `'hello'::varchar` 报错断言。
- **`base64.slt`**：
  - `unbase64(LargeUtf8('U3BhcmsgU1FM'))` 返回 `537061726b2053514c` 且 `arrow_typeof` 为 `LargeBinary`；
  - `unbase64(Utf8View('U3BhcmsgU1FM'))` 返回 `537061726b2053514c` 且 `arrow_typeof` 为 `Binary`；
  - 数值输入 `1234::integer` -> `d76df8`、`12345678::bigint` -> `d76df8e7aefc`、`null::integer` -> `NULL`；
  - 无填充输入 `12::integer` 断言报错 `Failed to decode value using base64pad`。
- **性能影响**：所有隐式转换均在逻辑计划阶段（type coercion / `simplify`）生成标准 Arrow `CastExpr`，对已传入目标类型的查询无任何额外开销。

---

#### English Report

##### 1. Background & Problem Statement

Apache Spark performs permissive implicit type casting on arguments to many built-in SQL functions before evaluation:

- `last_day(expr)`: Spark casts the argument to `DATE`, accepting `STRING` (`Utf8`, `LargeUtf8`, `Utf8View`) and `TIMESTAMP` in addition to `DATE`.
- `monthname(expr)` and `weekday(expr)`: Spark likewise casts the argument to `DATE`; DataFusion previously allowed only `TIMESTAMP` -> `DATE` coercion and rejected `STRING`.
- `round(expr[, scale])`: Spark implicitly casts `STRING` to `DOUBLE` (`Float64`); DataFusion's `SparkRound` previously only coerced `Numeric` to `Float64`, rejecting string inputs with `Function 'round' failed to match any signature`.
- `unbase64(expr)`: Spark casts inputs (including numeric types such as `Int32` and `Int64`) to `STRING` before Base64 decoding; DataFusion's `SparkUnBase64` previously only accepted `Binary` and `String` (coerced to `Binary`), failing on numeric inputs with `Function 'unbase64' requires Binary, but received Int32`.

Issue `apache/datafusion#26339` tracks these missing implicit casts across the five Spark-compatible scalar UDFs in `datafusion-spark`.

##### 2. Overview of Key Changes

This draft branch modifies **10 files** (5 Rust UDF implementations and 5 SQL Logic Test suites):

| Component | File Path | Summary of Changes |
| --- | --- | --- |
| Datetime UDF | `datafusion/spark/src/function/datetime/last_day.rs` | Replaced `Signature::exact([DataType::Date32])` with `Signature::coercible` accepting `Date` and implicitly coercing `String` and `Timestamp` to `NativeType::Date` |
| Datetime UDF | `datafusion/spark/src/function/datetime/monthname.rs` | Expanded `Coercion::new_implicit` source types from `[Timestamp]` to `[Native(logical_string()), Timestamp]` |
| Datetime UDF | `datafusion/spark/src/function/datetime/weekday.rs` | Expanded `Coercion::new_implicit` source types from `[Timestamp]` to `[Native(logical_string()), Timestamp]` |
| Math UDF | `datafusion/spark/src/function/math/round.rs` | Expanded `float64` `Coercion::new_implicit` source types from `[Numeric]` to `[Numeric, Native(logical_string())]` |
| String/Encoding UDF | `datafusion/spark/src/function/string/base64.rs` | Switched `SparkUnBase64` signature to `Signature::one_of` (exact `Binary`, or `String` with implicit `Numeric` -> `NativeType::String`); updated `return_field_from_args` to map `LargeUtf8` -> `LargeBinary`; updated `simplify` to explicitly `cast` `Utf8`/`LargeUtf8`/`Utf8View` to `Binary`/`LargeBinary`/`BinaryView` before calling `decode` |
| SLT Tests | `datafusion/sqllogictest/test_files/spark/datetime/last_day.slt` | Added tests for string variants (`Utf8`, `LargeUtf8`, `Utf8View`, timestamp strings, unpadded dates, NULL, column input), naive & zoned timestamps, and error cases |
| SLT Tests | `datafusion/sqllogictest/test_files/spark/datetime/monthname.slt` | Added tests for `STRING` inputs (`Utf8`, `LargeUtf8`, `Utf8View`, NULL, column input, invalid date string) |
| SLT Tests | `datafusion/sqllogictest/test_files/spark/datetime/weekday.slt` | Added tests for `STRING` inputs (`Utf8`, `LargeUtf8`, `Utf8View`, NULL, column input, invalid date string) |
| SLT Tests | `datafusion/sqllogictest/test_files/spark/math/round.slt` | Added tests for `STRING` inputs (1-arg/2-arg, negative, `LargeUtf8`, `Utf8View`, scientific notation `'1e3'`, NULL, column input, `Float64` return type check, invalid string) |
| SLT Tests | `datafusion/sqllogictest/test_files/spark/string/base64.slt` | Added tests for `LargeUtf8` -> `LargeBinary`, `Utf8View` -> `Binary`, numeric inputs (`Int32`/`Int64`/NULL), and unpadded Base64 error behavior |

##### 3. Solution Design & Implementation Details

###### 3.1 Datetime UDFs: `SparkLastDay`, `SparkMonthName`, `SparkWeekDay`

- **Before**: `SparkLastDay` used `Signature::exact(vec![DataType::Date32], Volatility::Immutable)`. `SparkMonthName` and `SparkWeekDay` used `Coercion::new_implicit(TypeSignatureClass::Native(logical_date()), vec![TypeSignatureClass::Timestamp], NativeType::Date)`.
- **After**: All three share the same coercible signature:
  ```rust
  Signature::coercible(
      vec![Coercion::new_implicit(
          TypeSignatureClass::Native(logical_date()),
          vec![
              TypeSignatureClass::Native(logical_string()),
              TypeSignatureClass::Timestamp,
          ],
          NativeType::Date,
      )],
      Volatility::Immutable,
  )
  ```
- DataFusion's logical-plan type coercion wraps `Utf8`/`LargeUtf8`/`Utf8View` and `Timestamp` arguments in `CAST(... AS Date32)`, keeping the UDF execution kernels focused solely on `Date32`.

###### 3.2 Math UDF: `SparkRound`

- **Before**: `float64` coercion only listed `vec![TypeSignatureClass::Numeric]`.
- **After**: `vec![TypeSignatureClass::Numeric, TypeSignatureClass::Native(logical_string())]` with target `NativeType::Float64`.
- Both 1-argument (`round('1.5')`) and 2-argument (`round('3.14159', 2)`) string calls coerce to `Float64` and return `Float64`, while unsupported types like `Boolean` continue to fail planning.

###### 3.3 Base64 Decoding: `SparkUnBase64`

1. **Why not coerce `Numeric` directly to `Binary`?**
   - Arrow/DataFusion does not cast numbers directly to `Binary`, and Spark's semantics are to convert numeric values to their decimal `STRING` representation first (e.g., `1234` -> `'1234'`) and then Base64-decode the resulting string (`'1234'` -> `0xd76df8`).
2. **Two-branch `Signature::one_of`**:
   - Branch 1: `TypeSignature::Coercible(vec![Coercion::new_exact(TypeSignatureClass::Binary)])` — preserves `Binary`/`LargeBinary`/`BinaryView` without redundant casts.
   - Branch 2: `TypeSignature::Coercible(vec![Coercion::new_implicit(TypeSignatureClass::Native(logical_string()), vec![TypeSignatureClass::Numeric], NativeType::String)])` — accepts all string variants directly and implicitly casts `Numeric` to `String`.
3. **Return type preservation (`return_field_from_args`)**:
   - Updated from `DataType::LargeBinary => DataType::LargeBinary` to `DataType::LargeBinary | DataType::LargeUtf8 => DataType::LargeBinary` (defaulting to `DataType::Binary` otherwise), matching the output type of `decode` after simplification.
4. **Explicit cast inside `simplify`**:
   - `SparkUnBase64::simplify` rewrites the call to `datafusion_functions::expr_fn::decode(bin, lit("base64pad"))`.
   - Because expression simplification runs *after* type coercion, the newly constructed `decode` call is **not type-coerced again**. `simplify` inspects `info.get_data_type(&bin)?` and wraps string expressions with the matching binary cast:
     - `DataType::Utf8` -> `cast(bin, DataType::Binary)`
     - `DataType::LargeUtf8` -> `cast(bin, DataType::LargeBinary)`
     - `DataType::Utf8View` -> `cast(bin, DataType::BinaryView)`
     - Other (already binary) -> unchanged.

##### 4. Challenges, Trade-offs & Evolution

The 3-commit history shows iterative refinement of edge cases:

1. **Commit 1 (`9889e0dd16`)**: Initial implementation updating signatures for all 5 UDFs, adding `simplify` string-to-binary casting in `SparkUnBase64`, and adding baseline `.slt` coverage.
2. **Commit 2 (`3761d6c0d4`)**: Fixed `SparkUnBase64` to preserve `LargeBinary` output for `LargeUtf8` inputs (mapping `Utf8 -> Binary`, `LargeUtf8 -> LargeBinary`, `Utf8View -> BinaryView` in `simplify` and updating `return_field_from_args`), and expanded test coverage in `last_day.slt`, `round.slt`, and `base64.slt`.
3. **Commit 3 (`1a45c70d01`)**: Added an explicit test and comment in `last_day.slt` documenting zoned timestamp behavior.

**Documented Spark vs. DataFusion behavioral differences (intentionally left to DataFusion's standard cast/decode semantics)**:
- **Invalid string literals**: With ANSI mode off, Spark returns `NULL` for `last_day('foo')`, `monthname('not-a-date')`, `weekday('not-a-date')`, and `round('hello')`; DataFusion's cast returns an error.
- **Permissive date strings**: Spark accepts `'2016-02'` and padded `' 2016-02-07 '`; DataFusion's string-to-`Date32` cast is stricter and errors.
- **Zoned timestamps in `last_day`**: For `'2024-01-31 23:00:00'` in `America/New_York`, Spark converts the instant to the session time zone (UTC -> `2024-02-29`), whereas DataFusion uses the timestamp's own time zone (`2024-01-31`).
- **Unpadded Base64**: `unbase64(12::integer)` returns `0xd7` in Spark, while DataFusion's `base64pad` decoder rejects unpadded input (`Failed to decode value using base64pad`).

##### 5. Reviewer Comments & Discussion

This branch (`fix-26339-spark-implicit-cast`) is a prepared local/fork draft and has **not yet been submitted as an upstream PR**, so there are no community review comments yet.

##### 6. Test Coverage & Verification

All changes are verified via SQL Logic Tests under `datafusion/sqllogictest/test_files/spark/`:

- **`last_day.slt`**: Scalar & column `STRING` inputs (`Utf8`, `LargeUtf8`, `Utf8View`, `'2016-02-07 01:02:03'`, `'2016-02-07T01:02:03'`, `'2016-2-7'`, `null::string`), naive and zoned `Timestamp` inputs, and error assertions (`'foo'`, `'2016-02'`, `' 2016-02-07 '`, `'2016-02-31'::string`, `123`, wrong arity).
- **`monthname.slt` & `weekday.slt`**: `Utf8`, `LargeUtf8`, `Utf8View`, `null::string`, multi-row `VALUES` column inputs, and `'not-a-date'` cast error.
- **`round.slt`**: 1-arg and 2-arg string inputs, negative values, `LargeUtf8`, `Utf8View`, `VALUES` column input, scientific notation `'1e3'`, `null::varchar`, `arrow_typeof(round('1.5')) == Float64`, and `'hello'::varchar` cast error.
- **`base64.slt`**: `LargeUtf8` -> `LargeBinary` (value + `arrow_typeof`), `Utf8View` -> `Binary` (value + `arrow_typeof`), `1234::integer` -> `d76df8`, `12345678::bigint` -> `d76df8e7aefc`, `null::integer` -> `NULL`, and `12::integer` unpadded decode error.
- **Performance**: Coercions are resolved entirely during planning (`TypeCoercion` / `ExprSimplifier`) into standard Arrow casts, adding zero overhead when inputs already match the target type.

---

### 6. DataFusion Draft — Prune Through Casts from Binary to String Types

> Source file: [`datafusion-draft-prune-binary-to-string-cast.md`](./datafusion-draft-prune-binary-to-string-cast.md)

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion` |
| **Branch** | `perf-prune-binary-to-string-cast` (Local / Fork draft, not yet submitted upstream) |
| **Status** | Prepared Draft (1 local commit, unsubmitted) |
| **Linked Issues** | None explicitly referenced (related to `binary_as_string` / Parquet pruning path) |
| **Changed Files & Diff Stats** | 2 files changed, +162 / -8 lines |
| **Commits** | 1. `ba6b42b350` — `perf(pruning): prune through casts from binary to string types` (2026-10-20 15:42:38 UTC) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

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

##### 2. 核心改动总览

本次改动仅涉及 **2 个文件**（+162 / -8 行），设计非常克制且聚焦：

| 文件路径 | 核心改动 |
| --- | --- |
| `datafusion/pruning/src/pruning_predicate.rs` | 1. 新增辅助函数 `is_binary_or_string(data_type)`；<br>2. 在 `verify_support_type_for_prune` 中放行 binary <-> string 的保序转换；<br>3. 在 `rewrite_expr_to_prunable` 中，当 `from_type` 为 binary 且目标为 string 时，将统计信息表达式包装为 `TryCastExpr`（而非 `CastExpr`），非法 UTF-8 边界转为 `NULL` 以保守保留容器；<br>4. 在 `PruningExpressionBuilder` 中记录 `column_expr_type: DataType`，并修复 `build_like_match` 使用 `column_expr_type` 而非底层 `field.data_type()` 构造 `LIKE` 边界字面量；<br>5. 新增单元测试 `binary_setup`、`prune_binary_cast_to_string`、`row_group_predicate_cast_binary_string` |
| `datafusion/sqllogictest/test_files/parquet.slt` | 新增 `EXPLAIN` 与查询结果测试，验证 `WHERE binary_col LIKE 'b%'` 在 `DataSourceExec` 上生成带 `TRY_CAST(binary_col_min@0 AS Utf8View) <= c AND b <= TRY_CAST(binary_col_max@1 AS Utf8View)` 的 `pruning_predicate` |

##### 3. 解决方案与实现细节

###### 3.1 允许 Binary 与 String 之间的保序剪枝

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

###### 3.2 对统计信息使用 `TryCastExpr` 防御非法 UTF-8 边界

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

###### 3.3 修复 `LIKE` 前缀剪枝的目标类型推导（`PruningExpressionBuilder` & `build_like_match`）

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

##### 4. 遇到的问题、权衡与演进过程

1. **为什么使用 `TryCastExpr` 而不是在二进制空间反向转换字面量？**
   - 直接在统计列上包装 `TryCastExpr` 复用了现有的 `CastExpr` 剪枝重写框架，改动极小，同时自动支持 `=`、`>`、`<`、`LIKE` 等所有比较和模式匹配谓词。
   - 使用 `TRY_CAST` 而非 `CAST` 是关键权衡：Parquet 规范允许 writer 对 `BYTE_ARRAY` 统计值做截断，可能产生非法 UTF-8；退化为 `NULL`（不剪枝）保证了 100% 安全性（soundness），仅对合法 UTF-8 的常见统计值发挥剪枝加速。
2. **仅覆盖可变长二进制类型**：`is_binary_or_string` 匹配 `Binary`、`LargeBinary`、`BinaryView`，未包含 `FixedSizeBinary`（`FixedSizeBinary` 通常用于 UUID/哈希等定长二进制数据，且标准 Arrow cast 到字符串的行为需单独考量）。
3. **与 `binary_as_string` 修复的潜在协同**：若后续将 `binary_as_string` 改为“先读为 binary 再 cast 为 string”（如 `#25509` 草稿分支所示），本 PR 的改动正好能保住这些场景下的 Parquet row group 统计剪枝能力，避免性能回退。

##### 5. Review 评论与社区讨论

本分支（`perf-prune-binary-to-string-cast`）目前为本地/Fork 草稿分支，**尚未向上游提交 PR**，因此暂无社区 Review 评论。

##### 6. 测试覆盖与性能验证

###### 单元测试（`datafusion/pruning/src/pruning_predicate.rs`）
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

###### 端到端集成测试（`datafusion/sqllogictest/test_files/parquet.slt`）
- 对 `binary_as_string_default` 外部 Parquet 表执行 `EXPLAIN SELECT binary_col FROM binary_as_string_default WHERE binary_col LIKE 'b%'`，验证物理计划中的 `DataSourceExec` 包含预期的 `pruning_predicate`，并验证实际查询结果返回 `626262`。

---

#### English Report

##### 1. Background & Problem Statement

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

##### 2. Overview of Key Changes

Only **2 files** are modified (+162 / -8 lines):

| File Path | Summary of Changes |
| --- | --- |
| `datafusion/pruning/src/pruning_predicate.rs` | 1. Added `is_binary_or_string(data_type)`;<br>2. Updated `verify_support_type_for_prune` to allow order-preserving binary <-> string casts;<br>3. Updated `rewrite_expr_to_prunable` to wrap binary-to-string statistics casts in `TryCastExpr` instead of `CastExpr` so invalid UTF-8 bounds evaluate to `NULL` and conservatively keep the container;<br>4. Added `column_expr_type: DataType` to `PruningExpressionBuilder` and updated `build_like_match` to synthesize bounds using `column_expr_type` rather than `field.data_type()`;<br>5. Added unit tests `binary_setup`, `prune_binary_cast_to_string`, and `row_group_predicate_cast_binary_string` |
| `datafusion/sqllogictest/test_files/parquet.slt` | Added `EXPLAIN` and execution tests verifying `WHERE binary_col LIKE 'b%'` generates `pruning_predicate` with `TRY_CAST` bounds on `DataSourceExec` |

##### 3. Solution Design & Implementation Details

###### 3.1 Order-Preserving Type Check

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

###### 3.2 Safe Statistics Casting via `TryCastExpr`

In `rewrite_expr_to_prunable`, when rewriting a `CastExpr`:
- **Before**: Always constructed `phys_expr::CastExpr::new_with_target_field(left, Arc::clone(cast.target_field()), None)`.
- **After**: Inspects `from_type = left.data_type(schema)?`. When `!from_type.is_string() && is_binary_or_string(&from_type) && cast.cast_type().is_string()`, it constructs `phys_expr::TryCastExpr::new(left, cast.cast_type().clone())`.
- **Soundness**: Any invalid UTF-8 statistic bound (such as `b"A\xff"`) evaluates to `NULL`, which `PruningPredicate` treats as unknown and therefore **retains** the container without failing the query.

###### 3.3 Fixing `LIKE` Bound Synthesis Type (`PruningExpressionBuilder` & `build_like_match`)

- **Before**: `build_like_match` used `expr_builder.field.data_type()` (the underlying `Binary` column type) to type the synthesized prefix bounds (e.g., `'b'` and `'c'` for `LIKE 'b%'`), which mismatched the cast statistics expression type (`Utf8View`).
- **After**: `PruningExpressionBuilder` caches `column_expr_type = column_expr.data_type(schema)?` and `build_like_match` uses `&expr_builder.column_expr_type.clone()`, producing properly typed bounds:
  ```text
  binary_col_null_count@2 != row_count@3 AND TRY_CAST(binary_col_min@0 AS Utf8View) <= c AND b <= TRY_CAST(binary_col_max@1 AS Utf8View)
  ```

##### 4. Challenges, Trade-offs & Evolution

1. **`TryCastExpr` on statistics vs. inverse-casting literals**: Wrapping statistics with `TryCastExpr` integrates cleanly into the existing `CastExpr` rewriting pipeline and automatically covers `=`, `>`, `<`, and `LIKE`. Using `TRY_CAST` guarantees soundness on arbitrary or truncated Parquet binary statistics without sacrificing pruning on valid UTF-8 data.
2. **Scope of binary types**: Targets variable-length binary types (`Binary`, `LargeBinary`, `BinaryView`), excluding `FixedSizeBinary`.
3. **Synergy with `#25509`**: If `binary_as_string` is changed to read Parquet columns as binary and cast to string afterward (as explored in the `#25509` draft), this pruning enhancement ensures Parquet row-group pruning continues to work through the inserted cast without regression.

##### 5. Reviewer Comments & Discussion

This branch (`perf-prune-binary-to-string-cast`) is a prepared local/fork draft and has **not yet been submitted as an upstream PR**, so there are no community review comments yet.

##### 6. Test Coverage & Verification

###### Unit Tests (`datafusion/pruning/src/pruning_predicate.rs`)
- **`binary_setup`**: Creates 4-container test statistics: `[b"A", b"L"]`, `[b"N", b"Z"]`, `[None, None]`, and invalid UTF-8 `[b"A\xff", b"B\xff"]`.
- **`prune_binary_cast_to_string`**: Parameterized over `Binary`, `LargeBinary`, and `BinaryView`; verifies `CAST(b1 AS Utf8View) = 'M'` (`[false, false, true, true]`), `> 'M'` (`[false, true, true, true]`), `LIKE 'P%'` (`[false, true, true, true]`), and `CAST(b1 AS Utf8) = 'M'` (`[false, false, true, true]`).
- **`row_group_predicate_cast_binary_string`**: Asserts exact generated predicate string:
  `"c1_null_count@2 != row_count@3 AND TRY_CAST(c1_min@0 AS Utf8View) <= 1 AND 1 <= TRY_CAST(c1_max@1 AS Utf8View)"`.

###### End-to-End SLT Test (`datafusion/sqllogictest/test_files/parquet.slt`)
- Runs `EXPLAIN SELECT binary_col FROM binary_as_string_default WHERE binary_col LIKE 'b%'` to verify `DataSourceExec` emits the `TRY_CAST`-based `pruning_predicate`, followed by executing the query and asserting the result `626262`.

---

### 7. DataFusion WIP Draft (#25509) — Read binary_as_string Columns as Binary and Cast (UTF-8 Validation)

> Source file: [`datafusion-draft-25509-binary-as-string-invalid-utf8.md`](./datafusion-draft-25509-binary-as-string-invalid-utf8.md)

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion` |
| **Branch** | `fix-25509-binary-as-string-invalid-utf8` (Local / Fork WIP draft, not yet submitted upstream) |
| **Status** | WIP Draft (1 local commit, unsubmitted) |
| **Linked Issues** | `apache/datafusion#25509` (OPEN); upstream root cause `apache/arrow-rs#11140`; discovered while reviewing `apache/datafusion#25342` |
| **Changed Files & Diff Stats** | 2 files changed, +85 / -10 lines |
| **Commits** | 1. `a14d2ee61c` — `WIP: read binary_as_string columns as binary and cast (validates UTF-8) #25509` (2026-10-20 15:18:29 UTC) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

Issue `apache/datafusion#25509` 报告了一个严重的内存安全 / 崩溃漏洞（SIGSEGV / UB）：

当开启 `datafusion.execution.parquet.binary_as_string = true` 读取一个包含**非法 UTF-8 字节**（例如 `0xff`）的 Parquet `Binary`（`BYTE_ARRAY`）列时，DataFusion 不会返回错误，而是会直接导致进程 **SIGSEGV（退出码 139）** 或在 Debug 构建中触发 UB panic 并 abort。

最小复现：
```shell
datafusion-cli -c "COPY (SELECT decode('ff','hex') AS b) TO 'bin.parquet'" \
  -c "set datafusion.execution.parquet.binary_as_string = true" \
  -c "SELECT b FROM 'bin.parquet'"
```

在 `datafusion-cli` 54.0.0 与 `main` (`4e907557ad`, arrow/parquet 59.3.0) 上的实测表现：

| 列类型与目标类型 | 构建模式 | 崩溃表现 |
| --- | --- | --- |
| `Binary` -> `Utf8View`（默认） | release | `SIGSEGV`（故障点如 `comfy_table::Row::max_content_widths` 或 `alloc::str::to_uppercase`） |
| `Binary` -> `Utf8View`（默认） | debug | `core::str::validations` UB 检查触发不可展开 panic 并 abort |
| `Binary` -> `Utf8`（`schema_force_view_types = false`） | release | `SIGSEGV` |
| `Binary` -> `Utf8` | debug | `parquet-59.3.0/src/arrow/buffer/offset_buffer.rs:141` panic: `Invalid UTF8 sequence at string index 0` |
| `LargeBinary` -> `LargeUtf8` | release | `SIGSEGV` |
| `BinaryView` -> `Utf8View` | release | `SIGSEGV` |

而对同一批数据执行 `count(*)`、`octet_length(b)` 或按字节比较 `b = 'ok'` 时甚至不会立即报错，非法字符串数组会悄无声息地在执行计划中向下游传播，直到首个解码 UTF-8 的算子崩溃。

###### 根因分析

1. **上游 `parquet-rs` 缺陷（`apache/arrow-rs#11140`）**：
   `parquet/src/arrow/array_reader/byte_array.rs:192` 中 `ByteArrayColumnValueDecoder::new` 仅依据 Parquet 物理 schema 的 `ConvertedType` 决定是否校验 UTF-8：
   ```rust
   let validate_utf8 = desc.converted_type() == ConvertedType::UTF8;
   ```
   普通的 `BYTE_ARRAY` 列没有 `UTF8` 逻辑标注，因此即使 DataFusion 通过 `ArrowReaderOptions::with_schema` 要求 reader 将其读成 `Utf8`/`Utf8View`/`LargeUtf8`，`parquet-rs` 也不会校验 UTF-8，且在 release 构建中 `OffsetBuffer::into_array` 调用 `ArrayDataBuilder::build_unchecked`，直接构造出违反 Rust `&str` 不变量的非法 Arrow 字符串数组。
2. **DataFusion 侧触发路径**：
   `datafusion/datasource-parquet/src/schema_coercion.rs` 中的 `apply_file_schema_type_coercions_with_rle`（生成交给 Parquet reader 的文件 schema）此前将 `allow_binary_to_string` 参数设为 `true`，使 Parquet reader 直接把二进制列读作字符串数组，绕过了 DataFusion 的安全类型转换路径。

##### 2. 核心改动总览

本次 WIP 分支修改了 **2 个文件**（+85 / -10 行）：

| 文件路径 | 核心改动 |
| --- | --- |
| `datafusion/datasource-parquet/src/schema_coercion.rs` | 1. 更新模块级文档注释与 `apply_file_schema_type_coercions_with_rle` 文档注释，引用 `arrow-rs#11140` 和 `datafusion#25509`，阐明交给 Parquet reader 的 schema 绝不将二进制列直接强转为字符串；<br>2. 将 `apply_file_schema_type_coercions_with_rle` 中调用 `coerce_fields_by_name` 的第 3 个参数从 `true` 改为 `false`；<br>3. 更新单元测试：无 RLE 时 `Binary` -> `Utf8` 不再在 reader schema 层发生转换（返回 `None`） |
| `datafusion/sqllogictest/test_files/parquet.slt` | 新增端到端回归测试，覆盖 `Binary`/`LargeBinary`/`BinaryView` 含非法 UTF-8 `0xff` 以及合法多字节 UTF-8 `'héllo'`，在 `schema_force_view_types` 为 `true`（默认）和 `false` 两种配置下验证均优雅返回 `Encountered non.UTF-8 data` 错误而非崩溃 |

##### 3. 解决方案与实现细节

###### 3.1 关闭 Reader 层的 Binary-to-String 强转

在 `datafusion/datasource-parquet/src/schema_coercion.rs` 的 `apply_file_schema_type_coercions_with_rle` 中：

- **改动前**：
  ```rust
  let fields = coerce_fields_by_name(
      table_schema.fields(),
      file_schema.fields(),
      true,
      enable_rle_to_dictionary,
  )?;
  ```
- **改动后**：
  ```rust
  let fields = coerce_fields_by_name(
      table_schema.fields(),
      file_schema.fields(),
      false,
      enable_rle_to_dictionary,
  )?;
  ```

###### 3.2 执行链路变化（Before vs. After）

- **改动前**：
  `Parquet BYTE_ARRAY` ->（`ArrowReaderOptions::with_schema` 覆写为 `Utf8View`/`Utf8`/`LargeUtf8`）-> `parquet-rs` 跳过 UTF-8 校验并 `build_unchecked` -> 产生非法字符串数组 -> 下游 UB / SIGSEGV。
- **改动后**：
  `Parquet BYTE_ARRAY` -> `parquet-rs` 按原始二进制类型（`Binary`/`LargeBinary`/`BinaryView`）安全读出 -> DataFusion 现有的 schema adapter / casting 层将二进制数组 `cast` 为表 schema 声明的字符串类型（`Utf8View`/`Utf8`/`LargeUtf8`）-> Arrow 的 `cast` 内核执行严格 UTF-8 校验 ->
  - 合法 UTF-8（含多字节字符如 `'héllo'`）：零问题转换为目标字符串数组；
  - 非法 UTF-8（如 `0xff`）：立即返回安全的 `ArrowError::InvalidArgumentError("Encountered non UTF-8 data: ...")`，不再产生 UB，也不再出现 `WHERE binary_col = 'ok'` 静默放行非法数据的问题。

值得一提的是，这一改动使得顶层列和 struct 字段的行为与较新的 map value 字段行为完全统一（此前模块文档已说明 map children 就是走 validating cast 路径）。

##### 4. 遇到的问题、权衡与演进过程

1. **为什么该分支目前标记为 `WIP`？**
   - 将 binary-to-string 强转从 Parquet reader 下移到 DataFusion 的后置 `cast` 层后，有几个潜在的连锁影响需要进一步评估与验证：
     1. **剪枝性能影响**：原先 reader 直接输出字符串，谓词直接作用于字符串列；改为先读 binary 再 cast 后，需要确保 `CAST(binary_col AS Utf8View)` 不破坏 Parquet row group 剪枝（这正是兄弟草稿分支 `perf-prune-binary-to-string-cast` 所解决的问题！）。
     2. **性能开销**：Arrow `cast(Binary -> Utf8)` 需要做一次 UTF-8 扫描校验（但在保证内存安全的前提下这是必需的，除非上游 `arrow-rs#11140` 在 reader 内做同样校验）。
     3. **存量测试与 `coerce_fields_by_name` 清理**：如果 `allow_binary_to_string` 参数已无调用方传入 `true`，正式提交前可能还需决定是移除该死参数还是保留，并检查全仓库所有依赖 `apply_file_schema_type_coercions` / `apply_file_schema_type_coercions_with_rle` 的测试与 RLE dictionary 交互。
2. **与上游 `arrow-rs#11140` 的关系**：
   即使上游最终在 `parquet-rs` 修复 `validate_utf8` 的判定条件，在 DataFusion 升级到包含修复的 `arrow-rs` 版本之前，DataFusion 侧仍需要此修复来立即消除现网 SIGSEGV / UB 风险。

##### 5. Review 评论与社区讨论

- Issue `apache/datafusion#25509` 目前状态为 `OPEN`，尚无社区回复评论；该问题是在 Review `apache/datafusion#25342` 时发现的（`#25342` 将同类逻辑扩展到 map children，使更多查询落入此路径）。
- 本分支（`fix-25509-binary-as-string-invalid-utf8`）目前为本地 WIP 草稿，**尚未向上游提交 PR**。

##### 6. 测试覆盖与性能验证

###### 单元测试（`datafusion/datasource-parquet/src/schema_coercion.rs`）
- 更新已有测试，验证当 `enable_rle_to_dictionary = false` 且文件列为 `DataType::Binary`、表列为 `DataType::Utf8` 时，`apply_file_schema_type_coercions_with_rle` 返回 `None`（即不在 reader schema 阶段将 binary 变为 string）。

###### 端到端集成测试（`datafusion/sqllogictest/test_files/parquet.slt`）
- 通过 `COPY` 生成包含 4 列的测试 Parquet 文件 `invalid_utf8_binary.parquet`：
  - `binary_col`: `decode('ff', 'hex')` (`Binary`)
  - `largebinary_col`: `LargeBinary(0xff)`
  - `binaryview_col`: `BinaryView(0xff)`
  - `valid_col`: `Binary('héllo')`（含多字节 UTF-8）
- **配置 1：`invalid_utf8_view`（`binary_as_string = true`，默认 `schema_force_view_types = true`）**：
  - `SELECT binary_col` -> 报错 `Encountered non.UTF-8 data`
  - `SELECT largebinary_col` -> 报错 `Encountered non.UTF-8 data`
  - `SELECT binaryview_col` -> 报错 `Encountered non.UTF-8 data`
  - `SELECT upper(binary_col)` -> 报错 `Encountered non.UTF-8 data`
  - `SELECT count(*) FROM invalid_utf8_view WHERE binary_col = 'ok'` -> 报错 `Encountered non.UTF-8 data`（验证非法数据不再在过滤阶段静默通过）
  - `SELECT arrow_typeof(valid_col), valid_col` -> 返回 `Utf8View`, `héllo`
  - `SELECT count(*)` -> 返回 `1`（不读取非法列时元数据计数仍正常）
- **配置 2：`invalid_utf8_no_view`（`binary_as_string = true`, `schema_force_view_types = false`）**：
  - `SELECT binary_col`、`SELECT largebinary_col` -> 均报错 `Encountered non.UTF-8 data`
  - `SELECT arrow_typeof(valid_col), valid_col` -> 返回 `Utf8`, `héllo`

---

#### English Report

##### 1. Background & Problem Statement

Issue `apache/datafusion#25509` reports a memory-safety crash (SIGSEGV / UB):

When `datafusion.execution.parquet.binary_as_string = true` is enabled and a Parquet `Binary` (`BYTE_ARRAY`) column contains **invalid UTF-8 bytes** (such as `0xff`), DataFusion does not return an error; instead, the first operation that decodes the string terminates the process with **SIGSEGV (exit code 139)** in release builds or panics/aborts on UB checks in debug builds.

Minimal reproducer:
```shell
datafusion-cli -c "COPY (SELECT decode('ff','hex') AS b) TO 'bin.parquet'" \
  -c "set datafusion.execution.parquet.binary_as_string = true" \
  -c "SELECT b FROM 'bin.parquet'"
```

Observed results on `datafusion-cli` 54.0.0 and `main` (`4e907557ad`, arrow/parquet 59.3.0):

| Column & Target Type | Build | Result |
| --- | --- | --- |
| `Binary` -> `Utf8View` (default) | release | `SIGSEGV` (e.g., in `comfy_table::Row::max_content_widths` or `alloc::str::to_uppercase`) |
| `Binary` -> `Utf8View` (default) | debug | Non-unwinding panic from `core::str::validations` UB check, then abort |
| `Binary` -> `Utf8` (`schema_force_view_types = false`) | release | `SIGSEGV` |
| `Binary` -> `Utf8` | debug | Panic in `parquet-59.3.0/src/arrow/buffer/offset_buffer.rs:141`: `Invalid UTF8 sequence at string index 0` |
| `LargeBinary` -> `LargeUtf8` | release | `SIGSEGV` |
| `BinaryView` -> `Utf8View` | release | `SIGSEGV` |

Meanwhile, `count(*)`, `octet_length(b)`, and byte-wise comparisons like `b = 'ok'` silently succeed, allowing invalid string arrays to propagate through the plan.

###### Root Cause

1. **Upstream `parquet-rs` bug (`apache/arrow-rs#11140`)**:
   In `parquet/src/arrow/array_reader/byte_array.rs:192`, `ByteArrayColumnValueDecoder::new` sets:
   ```rust
   let validate_utf8 = desc.converted_type() == ConvertedType::UTF8;
   ```
   A plain `BYTE_ARRAY` column lacks the `UTF8` logical annotation, so overriding the target Arrow schema via `ArrowReaderOptions::with_schema` does not trigger UTF-8 validation. In release builds, `OffsetBuffer::into_array` calls `ArrayDataBuilder::build_unchecked`, constructing an invalid string array that violates Rust's `&str` UTF-8 invariant.
2. **DataFusion trigger path**:
   `apply_file_schema_type_coercions_with_rle` in `datafusion/datasource-parquet/src/schema_coercion.rs` previously passed `true` for binary-to-string coercion into `coerce_fields_by_name`, causing the Parquet reader to construct string arrays directly without UTF-8 validation.

##### 2. Overview of Key Changes

This WIP branch modifies **2 files** (+85 / -10 lines):

| File Path | Summary of Changes |
| --- | --- |
| `datafusion/datasource-parquet/src/schema_coercion.rs` | 1. Updated module and function docs referencing `arrow-rs#11140` and `datafusion#25509`, explaining why the schema handed to the Parquet reader must never coerce binary columns to strings;<br>2. Changed the 3rd argument of `coerce_fields_by_name` in `apply_file_schema_type_coercions_with_rle` from `true` to `false`;<br>3. Updated the unit test to assert `apply_file_schema_type_coercions_with_rle(..., false)` returns `None` for a `Binary` file field matching a `Utf8` table field |
| `datafusion/sqllogictest/test_files/parquet.slt` | Added end-to-end regression tests with invalid UTF-8 (`0xff`) across `Binary`, `LargeBinary`, `BinaryView`, plus valid multibyte UTF-8 (`'héllo'`), under both `schema_force_view_types = true` and `false` |

##### 3. Solution Design & Implementation Details

###### 3.1 Disabling Binary-to-String Coercion in the Parquet Reader Schema

In `apply_file_schema_type_coercions_with_rle`:
```rust
let fields = coerce_fields_by_name(
    table_schema.fields(),
    file_schema.fields(),
    false, // was: true
    enable_rle_to_dictionary,
)?;
```

###### 3.2 Execution Flow (Before vs. After)

- **Before**: `Parquet BYTE_ARRAY` -> overridden to `Utf8`/`Utf8View`/`LargeUtf8` in reader schema -> `parquet-rs` skips UTF-8 validation & calls `build_unchecked` -> invalid Arrow string array -> UB / SIGSEGV downstream.
- **After**: `Parquet BYTE_ARRAY` -> read safely as `Binary`/`LargeBinary`/`BinaryView` -> DataFusion's schema-adaptation cast layer casts the binary array to the table's string type -> Arrow's cast kernel validates UTF-8 ->
  - Valid UTF-8 (including multibyte strings like `'héllo'`) succeeds cleanly.
  - Invalid UTF-8 (e.g., `0xff`) fails cleanly with `Encountered non UTF-8 data`, matching explicit `arrow_cast(b, 'Utf8')` and preventing invalid arrays from ever entering the plan.

This also unifies top-level and struct fields with map children, which already went through the validating cast path.

##### 4. Challenges, Trade-offs & Evolution

1. **Why this branch is marked `WIP`**:
   - Moving binary-to-string conversion out of the Parquet reader into a post-read cast requires checking downstream interactions before upstream submission:
     1. **Pruning preservation**: Ensuring `CAST(binary_col AS Utf8View)` still allows Parquet row-group statistics pruning (addressed by the companion draft branch `perf-prune-binary-to-string-cast`).
     2. **Validation cost**: Arrow's `cast` validates UTF-8 bytes, which is inherently required for soundness.
     3. **Dead parameter / RLE cleanup**: Checking whether `coerce_fields_by_name`'s boolean parameter still has any `true` callers and verifying all RLE-to-dictionary coercion tests across the workspace.
2. **Relationship to `arrow-rs#11140`**:
   Even after `parquet-rs` fixes `validate_utf8` upstream, DataFusion needs a mitigation until it upgrades to a patched `arrow-rs` release.

##### 5. Reviewer Comments & Discussion

- Upstream issue `apache/datafusion#25509` is currently `OPEN` with no comments yet; it was discovered while reviewing `apache/datafusion#25342`.
- This branch (`fix-25509-binary-as-string-invalid-utf8`) is a local WIP draft and has **not yet been submitted as an upstream PR**.

##### 6. Test Coverage & Verification

###### Unit Test (`datafusion/datasource-parquet/src/schema_coercion.rs`)
- Updated test asserting `apply_file_schema_type_coercions_with_rle(&table_schema, &file_schema, false)` returns `None` when `file_schema` has `Binary` and `table_schema` has `Utf8`.

###### End-to-End SLT Tests (`datafusion/sqllogictest/test_files/parquet.slt`)
- Writes `invalid_utf8_binary.parquet` with `binary_col` (`Binary(0xff)`), `largebinary_col` (`LargeBinary(0xff)`), `binaryview_col` (`BinaryView(0xff)`), and `valid_col` (`Binary('héllo')`).
- **`invalid_utf8_view` (`binary_as_string = true`, default view types)**:
  - `SELECT binary_col`, `SELECT largebinary_col`, `SELECT binaryview_col`, `SELECT upper(binary_col)`, and `SELECT count(*) ... WHERE binary_col = 'ok'` all fail cleanly with `Encountered non.UTF-8 data`.
  - `SELECT arrow_typeof(valid_col), valid_col` returns `Utf8View` / `héllo`.
  - `SELECT count(*)` returns `1`.
- **`invalid_utf8_no_view` (`binary_as_string = true`, `schema_force_view_types = false`)**:
  - `SELECT binary_col` and `SELECT largebinary_col` fail with `Encountered non.UTF-8 data`.
  - `SELECT arrow_typeof(valid_col), valid_col` returns `Utf8` / `héllo`.

---

## Part 3: Apache DataFusion Comet — 已提交 PR / Submitted PRs

### 8. Comet PR #7776 — Translate parquet.columnindex.truncate.length for Native Iceberg Writes

> Source file: [`comet-pr-7776-iceberg-columnindex-truncate-length.md`](./comet-pr-7776-iceberg-columnindex-truncate-length.md)

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion-comet` |
| **PR URL** | https://github.com/apache/datafusion-comet/pull/7776 |
| **Branch** | `iceberg-columnindex-truncate-length` -> `main` |
| **Status** | OPEN (**APPROVED** by `comphead` on 2026-11-30; coordinating merge order with `#7775`) |
| **Linked Issues** | Part of `apache/datafusion-comet#6954` (epic `#5649` / `#5643`) |
| **Changed Files & Diff Stats** | 9 files changed, +308 / -24 lines |
| **Commits** | 1. `5a98920090` — `feat: translate parquet.columnindex.truncate.length for native Iceberg writes` (2026-11-27 22:07:17 UTC)<br>2. `7a0c5a1f32` — `test: check native and JVM column index bounds stay valid for non-ASCII and binary values` (2026-11-27 22:39:40 UTC) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

Issue `apache/datafusion-comet#6954`（由 Andy Grove 提出，隶属 Native Iceberg Writes Epic `#5649`）列举了一批当前会导致 Comet 原生 Iceberg Parquet 写入器回退（fallback）到 JVM `iceberg-java` 的 Parquet 配置项，这些配置项在 `parquet-rs` 中都有直接等价能力。

其中之一便是 `parquet.columnindex.truncate.length`：
- 在 `iceberg-java` 中，`Parquet.WriteBuilder` 会把 Iceberg 表属性（table properties）和写入属性（write properties）复制到其 Parquet writer 的 Hadoop `Configuration` 中；随后 `ParquetWriter` 通过 `conf.getInt("parquet.columnindex.truncate.length", 64)` 读取该值（默认 64 字节），用于截断 Parquet Page Column Index 的 min/max 边界。
- 此前 Comet 原生写入器忽略了该配置，因此准入守门器（gate：`CometIcebergNativeWrite`）将 `parquet.columnindex.truncate.length` 列入 `UnsupportedParquetMrKeys`，只要表属性、写入属性或 Hadoop 配置中设置了它，就会直接回退到 JVM 写入路径。
- 事实上 `parquet-rs` 直接支持 `WriterPropertiesBuilder::set_column_index_truncate_length(Some(len))`（且默认也为 `Some(64)`）。

本 PR 旨在从 Proto、JVM 准入与翻译层、Rust 原生写入层、文档与双写对比测试全链路支持表属性/写入属性中的 `parquet.columnindex.truncate.length`。

##### 2. 核心改动总览

本 PR 共修改 **9 个文件**（+308 / -24 行）：

| 层级 | 文件路径 | 行数变化 | 核心改动 |
| --- | --- | --- | --- |
| Protobuf | `native/proto/src/proto/operator.proto` | +3 / -0 | 在 `IcebergParquetWriteSettings` 中新增 `uint32 column_index_truncate_length = 8;`（恒为正整数） |
| JVM 翻译层 | `spark/src/main/scala/org/apache/comet/serde/operator/IcebergWriteProtoTranslation.scala` | +48 / -0 | 新增 `Keys.ColumnIndexTruncateLength`、默认值 `Defaults.ColumnIndexTruncateLength = 64`、校验函数 `columnIndexTruncateLengthRejection`、解析函数 `resolveColumnIndexTruncateLength` 与 `parseHadoopDecimalInt`，并在 `buildParquetSettings` 中写入 proto |
| JVM 准入守门器 | `spark/src/main/scala/org/apache/comet/serde/operator/CometIcebergNativeWrite.scala` | +13 / -10 | `UnsupportedParquetMrKeys` 重命名为 `ParquetMrKeysReadByWriter`；替换 `requireNoUnsupportedParquetMrProperties` 为 `requireNativeColumnIndexTruncateLength`；更新 `requireNoUnsupportedParquetMrHadoopSettings` 为 `requireNoParquetMrKeyOnlyInHadoopConf`（表/写属性覆盖 Hadoop 配置时放行，仅在 Hadoop 配置中设置时仍回退） |
| Rust 原生层 | `native/core/src/execution/operators/iceberg_write.rs` | +25 / -0 | 在 `build_writer_properties` 中防御 `column_index_truncate_length == 0`（返回 `DataFusionError::Internal` 防止 `parquet-rs` 的 `assert!` 跨 JNI panic），并调用 `.set_column_index_truncate_length(Some(...))`；新增 2 个 Rust 单元测试 |
| 端到端测试 | `spark/src/test/scala/org/apache/comet/CometIcebergWriteActionSuite.scala` | +140 / -3 | 更新 parquet-mr key 分类测试注释与错误信息；新增 `columnIndexBoundBytes`/`columnIndexBounds` 辅助方法；新增 2 个双写对比测试（ASCII 精确字节一致 + 非 ASCII UTF-8 与 Binary 合法性校验） |
| 准入测试 | `spark/src/test/scala/org/apache/comet/CometIcebergWriteDetectionSuite.scala` | +36 / -3 | 更新/新增 3 个检测测试：合法正整数表属性为 `Compatible`；`0` 和 `0x20` 回退；表属性覆盖 session Hadoop 配置为 `Compatible` |
| 翻译单元测试 | `spark/src/test/scala/org/apache/comet/serde/operator/IcebergWriteProtoTranslationSuite.scala` | +23 / -0 | 新增 3 个单元测试：默认 64、合法十进制写法（`"8"`、`" 16 "`、`"+32"`、`"0064"`）、非法值拒绝（`"0"`、`"-1"`、`"0x20"`、`"${len}"`、`"abc"`、`""`、`"2147483648"`） |
| 用户文档 | `docs/source/user-guide/latest/iceberg.md` | +16 / -6 | 更新 eligibility 表格、`parquet.*` 段落、fallback 计划列表，并在 accepted divergences 中新增关于 `parquet-mr` `BinaryTruncator` 与 `parquet-rs` 截断算法差异的说明 |
| 贡献者文档 | `docs/source/contributor-guide/iceberg-writes.md` | +4 / -2 | 将文档中的 `UnsupportedParquetMrKeys` 更新为 `ParquetMrKeysReadByWriter` 并说明翻译/回退策略 |

##### 3. 解决方案与实现细节

###### 3.1 Protobuf 定义（`operator.proto`）
在 `IcebergParquetWriteSettings` 中新增字段：
```protobuf
// `parquet.columnindex.truncate.length` from the table or write properties (default 64, as in
// iceberg-java's ParquetWriter). Always positive: parquet-rs has no zero length.
uint32 column_index_truncate_length = 8;
```

###### 3.2 JVM 解析与校验（`IcebergWriteProtoTranslation.scala`）
- **配置键与默认值**：
  - `Keys.ColumnIndexTruncateLength = "parquet.columnindex.truncate.length"`（这是 `parquet-mr` 的 key，不是 Iceberg `TableProperties` 常量）。
  - `Defaults.ColumnIndexTruncateLength = 64`（对应 `ParquetWriter.DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH`，在所有受支持 Iceberg 版本中为 private）。
- **精确对齐 Hadoop `Configuration.getInt` 的安全子集**：
  `Configuration.getInt` 会对字符串做 `String.trim()`，接受可选 `+`/`-`，同时也接受十六进制（如 `0x20`）和 `${var}` 变量替换。为了避免行为偏差，`parseHadoopDecimalInt` 仅接受纯十进制整数子集：
  ```scala
  private val DecimalInt = "[+-]?[0-9]+".r
  private def parseHadoopDecimalInt(raw: String): Option[Int] =
    raw.trim match {
      case s @ DecimalInt() => scala.util.Try(java.lang.Integer.parseInt(s)).toOption
      case _ => None
    }
  ```
- **准入拒绝规则（`columnIndexTruncateLengthRejection`）**：
  仅当 `parseHadoopDecimalInt(raw)` 返回 `Some(length)` 且 `length > 0` 时返回 `None`（放行）；否则返回明确的回退原因，拒绝 `0`（`parquet-rs` 不支持 0）、负数（`iceberg-java` 会失败）、溢出（如 `2147483648`）、十六进制（`0x20`）、`${var}` 引用、空字符串和非数字。
- **翻译防线（`resolveColumnIndexTruncateLength`）**：
  未设置时返回 `64`；若 gate 漏放了非法值，直接抛出 `IllegalArgumentException` 作为 translation-bug tripwire。

###### 3.3 准入守门器（`CometIcebergNativeWrite.scala`）
- 将 `UnsupportedParquetMrKeys` 重命名为 `ParquetMrKeysReadByWriter = Set(IcebergWriteProtoTranslation.Keys.ColumnIndexTruncateLength)`。
- 新增 `requireNativeColumnIndexTruncateLength` 规则调用 `columnIndexTruncateLengthRejection(ctx.properties)`。
- 将 `requireNoUnsupportedParquetMrHadoopSettings` 升级为 `requireNoParquetMrKeyOnlyInHadoopConf`：
  ```scala
  private val requireNoParquetMrKeyOnlyInHadoopConf: TriggerRule = ctx => {
    val confs = ctx.hadoopConf +: IcebergReflection.getFileIOHadoopConf(ctx.table).toSeq
    ParquetMrKeysReadByWriter
      .filterNot(ctx.properties.contains)
      .find(key => confs.exists(_.get(key) != null))
      .map(k => s"Hadoop configuration sets $k (reaches iceberg-java's writer but not native)")
  }
  ```
  **关键语义**：`iceberg-java` 的 `Parquet.WriteBuilder` 会把 table/write properties `conf.set` 覆盖在 `HadoopOutputFile` 的 conf 之上。因此：
  - 如果表/写属性设置了该 key，即便 session Hadoop conf 或 `FileIO` Hadoop conf 也设置了它，有效值以表/写属性为准 -> `filterNot(ctx.properties.contains)` 放行（`Compatible`）。
  - 如果**仅**在 session 或 `FileIO` Hadoop conf 中设置了该 key -> 仍然回退到 JVM，因为不同 `FileIO` 传递的 conf 行为存在差异。

###### 3.4 Rust 原生写入层（`iceberg_write.rs`）
在 `build_writer_properties(settings: &IcebergParquetWriteSettings)` 中：
```rust
// `set_column_index_truncate_length` panics on zero, and a panic must not escape the JNI call.
if settings.column_index_truncate_length == 0 {
    return Err(DataFusionError::Internal(
        "column index truncate length must be positive".to_string(),
    ));
}
```
随后在 `WriterProperties::builder()` 链上调用：
```rust
.set_column_index_truncate_length(Some(settings.column_index_truncate_length as usize))
```
这构成了双层防线：JVM gate 在计划阶段拦截 `0`，Rust 原生层在 JNI 边界再次拦截 `0` 避免 `parquet-rs` 内部的 `assert!` 引发跨 FFI panic。

###### 3.5 Manifest Metrics 无影响说明
Iceberg 的 manifest metrics 是由 JVM 端从 Parquet footer statistics 重新计算的，而 `parquet.columnindex.truncate.length` 仅影响 page 级 column index，不触及 footer statistics（代码中显式保留 `.set_statistics_truncate_length(None)`），因此 manifest metrics 天然保持 100% 一致。

##### 4. 遇到的问题、权衡与演进过程

###### 4.1 两阶段 Commit 演进
1. **Commit 1 (`5a98920090`)**：实现核心功能（Proto + JVM gate/translation + Rust `build_writer_properties` + ASCII 双写对比测试 + 文档）。
2. **Commit 2 (`7a0c5a1f32`)**：深入调研并验证了 `parquet-mr`（`BinaryTruncator`）与 `parquet-rs` 在**非 ASCII 多字节 UTF-8 字符串**和**无逻辑类型 `binary`/`fixed` 列**上的截断算法差异，补充了专门的双写边界有效性测试，并将该差异正式记录到用户指南的 Accepted Divergences 中。

###### 4.2 记录的 Accepted Divergence（截断算法差异）
当 column index 边界超过 `parquet.columnindex.truncate.length` 时：
- **`string` 列**：两者都在 UTF-8 字符边界截断；但在**向上抬升截断后的上界（upper bound）**时，`parquet-mr` 递增能保持合法 UTF-8 的最后一个字节，而 `parquet-rs` 递增最后一个 Unicode 码点（code point）。因此纯 ASCII 字符串两者字节完全一致，非 ASCII 字符串的上界字节可能不同。
- **`binary` / `fixed` 列**（无逻辑类型）：`parquet-mr` 若发现字节恰好是合法 UTF-8，仍按字符边界截断；`parquet-rs` 则一律按字节边界截断。
- **正确性结论**：无论哪种实现，截断后的 `[min, max]` 区间都严格包含页面内的所有原始值（`min <= v <= max` 按无符号字节序），因此 Parquet page pruning 始终保持正确。该差异在默认 64 字节时就已经存在，设置更小的截断长度只是让它在更短的值上更容易触发。

###### 4.3 与并行 PR `#7775` 的合并冲突权衡
社区贡献者 `@samarkumar4355` 同期在 `#7775` 中实现 `#6954` 的另一项设置 `parquet.enable.dictionary`，两个 PR 同时使用了 `IcebergParquetWriteSettings` 的 proto 字段编号 `8`，并同时修改了 7 个重叠文件。Reviewer `comphead` 确认无需为了避免字段冲突而把 proto 退化为通用 `map<string, string>`（因为强类型字段更契合现有消息结构，且 JVM gate 仍需逐项校验），只需两位作者协商合入顺序并由后合入者将字段重编号为 `9` 即可。

##### 5. Review 评论与社区讨论

###### 5.1 Issue `#6954` 分工讨论
- **2026-11-27 12:51 (`samarkumar4355`)**：认领 `parquet.enable.dictionary`，确认可以按“每个配置一个 PR”的粒度拆分提交。
- **2026-11-27 21:22 (`warrenzhu25`)**：表示既然 `@samarkumar4355` 负责 `parquet.enable.dictionary`，自己认领 `parquet.columnindex.truncate.length` 和 zstd `compression-level=0`（各一个 PR），并计划后续跟进 `write.parquet.stats-enabled.column.<col>`。

###### 5.2 PR `#7776` Review 与逐行评论
1. **`comphead` — `COMMENTED` (2026-11-30 18:57 UTC)**：
   - **总评**：验证了翻译逻辑与 `iceberg-java` 1.5.2、1.10.0、1.11.0 完全匹配（`ParquetWriter` 使用 `conf.getInt(..., 64)`，`Parquet.WriteBuilder` 将 table/write properties `conf.set` 覆盖在 `HadoopOutputFile` conf 之上）；验证了 `parquet-rs` 59.3.2 会在 `Some(0)` 时 assert panic，而 PR 的 gate 和 native 防护都阻止了这一点，且默认值为 `Some(64)`。**未发现任何正确性问题**，唯一需要敲定的是与 `#7775` 的重叠冲突。
   - **行内评论（`native/proto/src/proto/operator.proto:840`）**：
     指出 `#7775` 也在同一个 message 中新增了编号 `8`（`dictionary_enabled`），`git merge-tree` 显示两者在 `operator.proto`、`iceberg_write.rs`、`CometIcebergNativeWrite.scala`、`IcebergWriteProtoTranslation.scala`、`iceberg.md` 以及两个测试套件存在冲突；且两者都编辑了 `CometIcebergWriteActionSuite` 中 parquet-mr key 分类测试的 `gated` 集合（本 PR 将 `parquet.enable.dictionary` 保留在 `gated`，`#7775` 将其移入新的 `translated` 集合）。建议与 `#7775` 作者商定合并顺序，后合并的 PR 负责重编号字段与合并分类测试。
2. **`comphead` — `APPROVED` (2026-11-30 19:10 UTC)**：
   - `"thanks @warrenzhu25, the PR goes into right direction, please check some nits!"`（正式批准）。
3. **`warrenzhu25` — 回复行内评论 (2026-11-30 21:00 UTC)**：
   - 感谢 `@comphead`，并向 `@samarkumar4355` 提议：既然 `#7776` 已获批准，可否让 `#7776` 先合入，随后 `#7775` 使用字段号 `9` 并调整 `translated` 集合；同时表示如果对方更希望 `#7775` 先合入也完全没问题，告知后自己会 rebase `#7776`、重编号为 `9` 并对齐分类测试。

##### 6. 测试覆盖与性能验证

###### 6.1 完整测试矩阵
- **Rust 单元测试（`native/core/src/execution/operators/iceberg_write.rs`）**：
  - `translates_column_index_truncate_length`：设置 `column_index_truncate_length = 8`，断言 `props.column_index_truncate_length() == Some(8)`。
  - `rejects_zero_column_index_truncate_length`：设置 `column_index_truncate_length = 0`，断言返回错误且错误信息包含 `"column index truncate length"`。
- **Scala 翻译单元测试（`IcebergWriteProtoTranslationSuite.scala`）**：
  - `"column index truncate length defaults to iceberg-java's 64"`
  - `"column index truncate length is read the way Configuration.getInt reads a decimal"`（验证 `"8"`、`" 16 "`、`"+32"`、`"0064"`）
  - `"columnIndexTruncateLengthRejection declines what the native writer cannot read"`（验证 `"0"`、`"-1"`、`"0x20"`、`"${len}"`、`"abc"`、`""`、`"2147483648"` 既被 rejection 拒绝，也在 `buildParquetSettings` 中抛出 `IllegalArgumentException`）
- **Scala 准入检测测试（`CometIcebergWriteDetectionSuite.scala`）**：
  - `"Compatible when parquet.columnindex.truncate.length is a positive table property"`（`'32'` -> `Compatible`）
  - `"fall-back: parquet.columnindex.truncate.length the native writer cannot read"`（`'0'`、`'0x20'` -> 回退并包含 `"not a positive decimal int"`）
  - `"Compatible when a table property overrides parquet.columnindex.truncate.length in the session Hadoop configuration"`（表属性 `'32'` 覆盖 SQLConf `'16'` -> `Compatible`）
  - 既有测试 `"fall-back: catalog Hadoop override of a parquet.* key the writer reads"` 继续保持回退。
- **Scala 端到端双写对比测试（`CometIcebergWriteActionSuite.scala`）**：
  - `"native acceleration: parquet.columnindex.truncate.length matches the JVM writer"`：以 `'8'` 写入 `'aaaaaaaaaaaaAAAA'` 和 `'zzzzzzzzzzzzZZZZ'`，断言表数据、manifest `readable_metrics` 完全一致，且通过 `ParquetFileReader::readColumnIndex` 读取每一页的 column index，断言 native 与 JVM 边界逐字节一致（`min == "aaaaaaaa"`, `max == "zzzzzzz{"`，长度均为 8）。
  - `"native acceleration: parquet.columnindex.truncate.length keeps non-ASCII and binary column index bounds valid"`：以 `'4'`、单分区 `COALESCE(1)` 写入多字节 UTF-8（`\u00e9` 重复、日文字符串、跨越 4 字节切点的 4 字节 emoji `"abc\ud83d\ude00def"`）以及 3 种二进制（合法 UTF-8 `E697A5E69CACE8AA9E`、非法 UTF-8 `C3A9C3A9C3`、普通字节 `1020304050`），断言 native 真正走了 `CometIcebergWriteExec`，双写读取结果一致，且两个 writer 产出的 column index 均 `length <= 4` 且无符号字节序上严格包含页面内每个值（`compareUnsigned(min, v) <= 0 && compareUnsigned(v, max) <= 0`）。

###### 6.2 本地检查与 CI 状态
- **本地验证**（Spark 4.1 默认 profile, JDK 17）：通过上述 3 个 Scala 测试套件（Action suite 过滤 parquet 相关用例含 key 分类测试）、`iceberg_write` Rust 测试、`cargo clippy --all-targets --workspace -D warnings`、`cargo fmt`、Spotless 以及 semantic scalafix 检查。
- **GitHub CI**：元数据中记录的 `CI (fork)`（`Label pull requests trigger` workflow）为 `FAILURE`（fork PR 常见的打标签 workflow 权限问题，非代码测试失败）。

---

#### English Report

##### 1. Background & Problem Statement

Issue `apache/datafusion-comet#6954` (filed by Andy Grove under the Native Iceberg Writes epic `#5649`) tracks Parquet settings that currently force Comet's native Iceberg writer to fall back to `iceberg-java` despite having direct equivalents in `parquet-rs`.

One of those settings is `parquet.columnindex.truncate.length`:
- In `iceberg-java`, `Parquet.WriteBuilder` copies table and write properties into its Parquet writer's Hadoop `Configuration`, where `ParquetWriter` reads `parquet.columnindex.truncate.length` via `conf.getInt(..., 64)` to truncate Parquet page column index min/max bounds.
- Previously, Comet's native writer ignored this key and `CometIcebergNativeWrite` listed it in `UnsupportedParquetMrKeys`, rejecting any write that configured it.
- `parquet-rs` provides a direct equivalent: `WriterPropertiesBuilder::set_column_index_truncate_length(Some(len))` (also defaulting to `Some(64)`).

This PR wires `parquet.columnindex.truncate.length` end-to-end across Protobuf, JVM gating and translation, Rust `WriterProperties`, documentation, and dual-writer parity tests.

##### 2. Overview of Key Changes

This PR modifies **9 files** (+308 / -24 lines):

| Layer | File Path | Diff | Summary of Changes |
| --- | --- | --- | --- |
| Protobuf | `native/proto/src/proto/operator.proto` | +3 / -0 | Added `uint32 column_index_truncate_length = 8;` to `IcebergParquetWriteSettings` (always positive) |
| JVM Translation | `spark/src/main/scala/org/apache/comet/serde/operator/IcebergWriteProtoTranslation.scala` | +48 / -0 | Added `Keys.ColumnIndexTruncateLength`, `Defaults.ColumnIndexTruncateLength = 64`, `columnIndexTruncateLengthRejection`, `resolveColumnIndexTruncateLength`, and `parseHadoopDecimalInt`; populated the proto field in `buildParquetSettings` |
| JVM Gate | `spark/src/main/scala/org/apache/comet/serde/operator/CometIcebergNativeWrite.scala` | +13 / -10 | Renamed `UnsupportedParquetMrKeys` to `ParquetMrKeysReadByWriter`; replaced `requireNoUnsupportedParquetMrProperties` with `requireNativeColumnIndexTruncateLength`; updated `requireNoUnsupportedParquetMrHadoopSettings` to `requireNoParquetMrKeyOnlyInHadoopConf` |
| Rust Native | `native/core/src/execution/operators/iceberg_write.rs` | +25 / -0 | Added zero guard in `build_writer_properties` (returning `DataFusionError::Internal` so `parquet-rs`'s `assert!` cannot panic across JNI) and passed `Some(settings.column_index_truncate_length as usize)` to `set_column_index_truncate_length`; added 2 Rust unit tests |
| Action Tests | `spark/src/test/scala/org/apache/comet/CometIcebergWriteActionSuite.scala` | +140 / -3 | Updated parquet-mr key classification test wording; added `columnIndexBoundBytes`/`columnIndexBounds` helpers and 2 dual-writer tests (exact ASCII parity + non-ASCII/binary bound validity) |
| Detection Tests | `spark/src/test/scala/org/apache/comet/CometIcebergWriteDetectionSuite.scala` | +36 / -3 | Updated/added 3 detection tests: positive table property (`Compatible`), invalid values (`0`, `0x20` fallback), and table property overriding session Hadoop conf (`Compatible`) |
| Translation Tests | `spark/src/test/scala/org/apache/comet/serde/operator/IcebergWriteProtoTranslationSuite.scala` | +23 / -0 | Added 3 unit tests covering default `64`, accepted decimal spellings (`"8"`, `" 16 "`, `"+32"`, `"0064"`), and rejected values (`"0"`, `"-1"`, `"0x20"`, `"${len}"`, `"abc"`, `""`, `"2147483648"`) |
| User Docs | `docs/source/user-guide/latest/iceberg.md` | +16 / -6 | Updated eligibility table, `parquet.*` paragraph, fallback plan list, and added a new accepted divergence explaining `parquet-mr` vs. `parquet-rs` column index truncation differences |
| Contributor Docs | `docs/source/contributor-guide/iceberg-writes.md` | +4 / -2 | Updated `UnsupportedParquetMrKeys` reference to `ParquetMrKeysReadByWriter` |

##### 3. Solution Design & Implementation Details

###### 3.1 Protobuf (`operator.proto`)
Added field `uint32 column_index_truncate_length = 8;` to `IcebergParquetWriteSettings`, documented as always positive (default 64, matching `iceberg-java`'s `ParquetWriter`).

###### 3.2 JVM Parsing & Validation (`IcebergWriteProtoTranslation.scala`)
- `Keys.ColumnIndexTruncateLength = "parquet.columnindex.truncate.length"` and `Defaults.ColumnIndexTruncateLength = 64` (`ParquetWriter.DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH` is private across all supported Iceberg versions).
- `parseHadoopDecimalInt(raw)` implements the plain decimal subset of Hadoop's `Configuration.getInt`: `raw.trim` matched against `[+-]?[0-9]+` and parsed via `java.lang.Integer.parseInt`.
- `columnIndexTruncateLengthRejection(props)` accepts only `Some(length)` where `length > 0`. It falls back on `0` (`parquet-rs` rejects zero), negative numbers (`iceberg-java` fails), overflow (`2147483648`), hex (`0x20`), `${var}` substitutions, empty strings, and non-numeric strings.
- `resolveColumnIndexTruncateLength(props)` defaults to `64` when absent and throws `IllegalArgumentException` as a translation-bug tripwire if an unvetted value reaches translation.

###### 3.3 Native Write Gate (`CometIcebergNativeWrite.scala`)
- Renamed `UnsupportedParquetMrKeys` to `ParquetMrKeysReadByWriter`.
- Replaced `requireNoUnsupportedParquetMrProperties` with `requireNativeColumnIndexTruncateLength` (delegating to `columnIndexTruncateLengthRejection`).
- Updated `requireNoParquetMrKeyOnlyInHadoopConf` with `.filterNot(ctx.properties.contains)`: because `iceberg-java`'s `Parquet.WriteBuilder` overlays table and write properties onto the writer's Hadoop `Configuration`, a table/write property overrides any session or `FileIO` Hadoop setting and is `Compatible`, whereas a key set **only** in Hadoop configuration still falls back.

###### 3.4 Rust Native Writer (`iceberg_write.rs`)
`build_writer_properties` checks `if settings.column_index_truncate_length == 0` and returns `Err(DataFusionError::Internal("column index truncate length must be positive".to_string()))` before calling `.set_column_index_truncate_length(Some(settings.column_index_truncate_length as usize))`, preventing `parquet-rs`'s `assert!` from panicking across JNI. Footer statistics remain untouched (`.set_statistics_truncate_length(None)`), so JVM-derived Iceberg manifest metrics are unaffected.

##### 4. Challenges, Trade-offs & Evolution

###### 4.1 Commit-by-Commit Evolution
1. **Commit 1 (`5a98920090`)**: Full end-to-end feature implementation (proto, gate, translation, native `WriterProperties`, ASCII parity test, and docs).
2. **Commit 2 (`7a0c5a1f32`)**: Added targeted non-ASCII UTF-8 and binary column index bound validity testing and documented the `parquet-mr` vs. `parquet-rs` truncation divergence.

###### 4.2 Documented Accepted Divergence
- **`string` columns**: Both writers truncate on UTF-8 character boundaries, but when incrementing a truncated upper bound, `parquet-mr`'s `BinaryTruncator` increments the last byte that keeps valid UTF-8 whereas `parquet-rs` increments the last Unicode code point. ASCII upper bounds match byte-for-byte; non-ASCII upper bounds may differ.
- **`binary` and `fixed` columns** (no logical type): `parquet-mr` truncates valid UTF-8 values on a character boundary, while `parquet-rs` always truncates on a byte boundary.
- **Correctness**: Both writers produce valid bounds containing every value in the page, preserving sound page pruning. The difference already exists at the default length of 64; smaller lengths merely make it observable on shorter strings.

###### 4.3 Coordination with Parallel PR `#7775`
Both `#7775` (`parquet.enable.dictionary`) and `#7776` claimed field number `8` in `IcebergParquetWriteSettings` and touched 7 overlapping files. Reviewer `comphead` confirmed typed proto fields remain preferable to a generic map (since the JVM gate must vet each setting individually anyway), leaving merge-order coordination and renumbering to `9` for whichever PR lands second.

##### 5. Reviewer Comments & Discussion

###### 5.1 Issue `#6954` Coordination
- **`samarkumar4355` (2026-11-27 12:51 UTC)**: Claimed `parquet.enable.dictionary` as a standalone PR.
- **`warrenzhu25` (2026-11-27 21:22 UTC)**: Claimed `parquet.columnindex.truncate.length` and zstd `write.parquet.compression-level=0` (one PR each), with `write.parquet.stats-enabled.column.<col>` as a potential follow-up.

###### 5.2 PR `#7776` Reviews & Inline Thread
1. **`comphead` — `COMMENTED` (2026-11-30 18:57 UTC)**:
   - Confirmed exact parity with `iceberg-java` 1.5.2, 1.10.0, and 1.11.0 (`ParquetWriter` uses `conf.getInt(..., 64)`; `Parquet.WriteBuilder` overlays table/write properties via `conf.set` over `HadoopOutputFile` conf), and confirmed `parquet-rs` 59.3.2 asserts on `Some(0)` and defaults to `Some(64)`. Found **no correctness issues**; flagged only the overlap with `#7775`.
   - **Inline comment on `native/proto/src/proto/operator.proto:840`**: Noted `git merge-tree` conflicts with `#7775` in `operator.proto`, `iceberg_write.rs`, `CometIcebergNativeWrite.scala`, `IcebergWriteProtoTranslation.scala`, `iceberg.md`, and two test suites, including the `gated` vs. `translated` set in `CometIcebergWriteActionSuite`'s parquet-mr key classification test. Asked the authors to agree on landing order.
2. **`comphead` — `APPROVED` (2026-11-30 19:10 UTC)**:
   - `"thanks @warrenzhu25, the PR goes into right direction, please check some nits!"`
3. **`warrenzhu25` — Inline reply (2026-11-30 21:00 UTC)**:
   - Thanked `@comphead` and asked `@samarkumar4355` whether `#7776` can land first (leaving field `9` for `#7775`), while offering to rebase `#7776` onto `#7775`, renumber to `9`, and reconcile the classification test if `#7775` lands first instead.

##### 6. Test Coverage & Verification

###### 6.1 Test Suite Coverage
- **Rust (`native/core/src/execution/operators/iceberg_write.rs`)**:
  - `translates_column_index_truncate_length`: asserts `column_index_truncate_length = 8` produces `props.column_index_truncate_length() == Some(8)`.
  - `rejects_zero_column_index_truncate_length`: asserts `0` returns an `Err` mentioning `"column index truncate length"`.
- **Scala Translation (`IcebergWriteProtoTranslationSuite.scala`)**:
  - Default `64`, accepted decimal spellings (`"8"`, `" 16 "`, `"+32"`, `"0064"`), and rejected values (`"0"`, `"-1"`, `"0x20"`, `"${len}"`, `"abc"`, `""`, `"2147483648"`) checked against both `columnIndexTruncateLengthRejection` and `IllegalArgumentException` in `buildParquetSettings`.
- **Scala Detection (`CometIcebergWriteDetectionSuite.scala`)**:
  - Positive table property (`'32'`) -> `Compatible`; invalid values (`'0'`, `'0x20'`) -> fallback with `"not a positive decimal int"`; table property overriding session Hadoop conf (`'32'` over `'16'`) -> `Compatible`; existing catalog `hadoop.*` override test continues to fall back.
- **Scala End-to-End Parity (`CometIcebergWriteActionSuite.scala`)**:
  - `"native acceleration: parquet.columnindex.truncate.length matches the JVM writer"`: writes `'aaaaaaaaaaaaAAAA'` and `'zzzzzzzzzzzzZZZZ'` with length `8`, asserting identical rows, identical `readable_metrics`, and byte-identical 8-byte column index bounds (`"aaaaaaaa"` and `"zzzzzzz{"`) via `ParquetFileReader.readColumnIndex`.
  - `"native acceleration: parquet.columnindex.truncate.length keeps non-ASCII and binary column index bounds valid"`: writes multi-byte UTF-8 strings (including a 4-byte emoji straddling the 4-byte cut: `"abc\ud83d\ude00def"`) and 3 binary values (valid UTF-8, invalid UTF-8, plain bytes) with length `4` and `COALESCE(1)`. Asserts `CometIcebergWriteExec` engagement, identical query results, and for both writers that `min.length <= 4 && max.length <= 4` and `compareUnsigned(min, v) <= 0 && compareUnsigned(v, max) <= 0` for every value.

###### 6.2 Local Verification & CI
- **Local verification** (Spark 4.1 default profile, JDK 17): passed all three Scala suites (Action suite filtered to `parquet` tests including key classification), `iceberg_write` Rust tests, `cargo clippy --all-targets --workspace -D warnings`, `cargo fmt`, Spotless, and semantic scalafix.
- **GitHub CI**: `CI (fork)` (`Label pull requests trigger` workflow) reported `FAILURE` (fork labeler workflow failure unrelated to test execution).

---

### 9. Comet PR #7787 — Cut JVM Columnar Shuffle Batches by Bytes as Well as Rows

> Source file: [`comet-pr-7787-jvm-shuffle-batch-byte-budget.md`](./comet-pr-7787-jvm-shuffle-batch-byte-budget.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

本 PR 是大型 Epic **#7267**（`[EPIC] Native operators overflow Arrow's 2 GiB offset limit on large string/binary columns`）中子问题 **#7497**（`Offset overflow - JVM columnar shuffle cuts row-to-Arrow batches by row count only`）的修复实现。

###### 1.1 核心痛点

Apache Arrow 的 `Utf8` 和 `Binary` 数组使用 32 位有符号整数（`i32`）作为偏移量索引，单个批次（`RecordBatch`）中任意一列的值缓冲区上限为 `2^31 - 1` 字节（约 2 GiB）。

在 Comet 的 **JVM Columnar Shuffle** 路径中，Spark 侧将排序后的 `UnsafeRow` 交给 Native 层（`native/shuffle/src/spark_unsafe/row.rs`），由 Native 层将其转换为 Arrow 批次并写出为压缩的 IPC Shuffle Block。此前，JVM Shuffle 的两个核心入口均**仅按行数切分批次**（上限为 `spark.comet.shuffle.jvm.batchSize`，并受 `spark.comet.batchSize` 封顶，默认 8192 行）：

1. **`process_sorted_row_partition`**（Bypass 路径 / 单分区写路径）：每次固定取 `std::cmp::min(batch_size, row_num - current_row)` 行。
2. **`process_sorted_partitions`**（Sort-based 路径 / 多分区 spill 写路径）：直接使用 `run.chunks(batch_size)` 切分每个分区的记录指针。

当某一列包含较大的字符串或二进制值时（例如默认 8192 行下平均每值超过 ~256 KiB）：
- 直接追加到 Arrow builder（`append_value`）会触发 **panic：`byte array offset overflow`**（从 JNI 逃逸的 panic 属于未定义行为）；
- 或者在启用字典编码但字典收益不足、回退转换回普通 `Utf8`/`Binary` 时失败，抛出 **`OffsetOverflowError`**。

而在原生 Spark 中，Shuffle 以行为单位处理，不存在 Arrow 批次偏移量限制，同一查询可以正常成功。此前用户唯一的规避手段是全局调小 `spark.comet.shuffle.jvm.batchSize`，这会对所有不涉及大值的 Shuffle 带来性能惩罚。

###### 1.2 Review 中暴露的两个深层边界场景

初版实现引入 1 GiB 原始行字节预算后，评审人 `@sunchao` 通过实际复现发现了两类 Arrow 表达体积远超 `UnsafeRow` 原始字节数的极端情况：
1. **无效 UTF-8 字节 3 倍膨胀**：`get_string` 在解码无效 UTF-8 字节时会将每个无效字节替换为 3 字节的 `U+FFFD`（Spark 的 binary-to-string cast 可产生此类数据）。8,192 行各 96 KiB 的全 `0xff` 字符串原始行总计仅 ~768 MiB（未触及 1 GiB 预算），但解码后超过 2 GiB，仍触发 `byte array offset overflow`。
2. **嵌套空结构体（Null Struct）导致 IPC Block 膨胀超过 `i32::MAX`**：Spark 在 `UnsafeArrayData` 中仅用 1 个槽位存储 `ARRAY<STRUCT<a: BIGINT, b: BIGINT, c: BIGINT, d: BIGINT>>` 中的 null 元素，而 Arrow 必须在 4 个子数组中各分配一个槽位。8,192 行 × 10,000 个 null struct 原始行仅 665,845,760 字节，在无压缩（`CompressionCodec::None`）下生成的 IPC Block 高达 2,672,673,620 字节，超过 `ShuffleBlockWriter` 和 JVM 侧 `NativeBatchDecoderIterator` 所允许的 `i32::MAX` 上限。

---

##### 2. 核心改动总览

共修改 **5 个文件**（+616 / -37）：

| 文件路径 | 改动行数 | 核心职责 |
| :--- | :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | +600 / -31 | 引入 `BatchLimits`、`MAX_BATCH_ROW_BYTES`、`MAX_BLOCK_BYTES`、`row_weight`；改造 `process_sorted_row_partition` / `process_sorted_partitions` 及其私有 `*_within` 变体；改造 `SortedRowEncoder::encode_batch` 支持超限 Block 折半重试；新增 7 个单元与全量回归测试 |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +3 / -1 | 更新 `COMET_SHUFFLE_JVM_BATCH_SIZE`（`spark.comet.shuffle.jvm.batchSize`）的 `.doc(...)` 说明，明确其为最大行数且大行会提前结束批次 |
| `docs/source/contributor-guide/jvm_shuffle.md` | +7 / -2 | 更新 Write Path 第 5 步及配置表，完整说明 1 GiB 行字节预算、字符串 3 倍权重以及 `i32::MAX` Block 折半重编码逻辑 |
| `docs/source/contributor-guide/native_shuffle.md` | +1 / -1 | 配置表中将 `spark.comet.shuffle.jvm.batchSize` 描述从 `"Target rows per batch"` 改为 `"Maximum rows per batch"` |
| `docs/source/user-guide/latest/tuning/memory.md` | +5 / -2 | 在 Batch Size 章节说明 JVM Shuffle 批次会因大行提前结束（约 1 GiB，含字符串列时为其三分之一），大值场景无需手动调小配置 |

---

##### 3. 解决方案与实现细节

所有核心逻辑均位于 `native/shuffle/src/spark_unsafe/row.rs`，且**保持所有公开函数签名与 JNI 调用点完全不变**。

###### 3.1 `BatchLimits` 与字节预算常量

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

###### 3.2 字符串 Schema 3 倍加权（`row_weight`）

为防御无效 UTF-8 经 `get_string` 解码为 `U+FFFD` 后的 3 倍体积膨胀，新增递归检查函数 `row_weight(schema: &[DataType]) -> usize`：
- 内部递归函数 `has_string(data_type: &DataType) -> bool` 检查：
  - `DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View` → `true`
  - `DataType::List(field) | DataType::LargeList(field) | DataType::Map(field, _)` → 递归检查 `field.data_type()`
  - `DataType::Struct(fields)` → 任意子字段满足 `has_string`
  - `DataType::Dictionary(_, value)` → 递归检查值类型 `value`
  - 其他类型 → `false`
- 若 Schema 任意位置（包括嵌套结构与字典值类型）存在字符串，返回 `3`；否则返回 `1`。
- 结合 `MAX_BATCH_ROW_BYTES = 1 GiB`，即便一整批字符串的每个字节都是无效 UTF-8，单列解码后最多也仅约 1 GiB，远低于 Arrow 2 GiB `i32` 偏移上限。

###### 3.3 双入口接入与可测试性设计（`*_within` 模式）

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

###### 3.4 超大 IPC Block 折半重试（`SortedRowEncoder::encode_batch`）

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

##### 4. 遇到的问题、权衡与演进过程

###### 4.1 三个 Commit 的清晰演进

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

###### 4.2 关键权衡与遗留边界（#7803）

- **单行无效 UTF-8 字符串解码超 2 GiB**：由于批次必须接受首行（`rows == 0`），若**单个行**包含约 716 MiB 以上几乎全是无效 UTF-8 的字符串，解码后单值即超 2 GiB，会在 `append_value` 内部直接 panic，且单行无法二分。作者权衡后认为修复该问题需要在顶层、嵌套和字典 builder 的每次字符串追加前做边界检查，改动范围较大，因此拆分出独立 Issue **#7803**（并在后续 PR **#7809** 中彻底解决），获得 `@sunchao` 认可。
- **有效字符串批次被切为 1/3 的保守代价**：对所有含字符串的 Schema 统一乘以 3 虽保守（有效 UTF-8 批次会在 ~341 MiB 处切分），但实现零值扫描开销且绝对安全；作者在 #7803 中已规划在引入精确 append 检查后评估移除 ×3 权重。
- **CI 环境问题**：PR 期间 Fork CI 出现红色失败，经 `@sunchao` 核实均为 Maven Central 返回 HTTP 429 导致父 POM 解析失败，与代码无关。

---

##### 5. Review 评论与社区讨论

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

##### 6. 测试覆盖与性能验证

###### 6.1 新增 Rust 单元测试（`native/shuffle/src/spark_unsafe/row.rs`）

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

###### 6.2 全尺寸 `#[ignore]` 回归测试（需数 GiB 内存，`--ignored` 运行）

6. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`**：
   - 构造 8,192 行 96 KiB 全 `0xff` + 8 位行号字符串。
   - 先断言不限字节（`usize::MAX / 4`）会 panic/失败，再断言默认 `BatchLimits::new(8192)` 成功写出 ≥3 个 Block、总行数 8,192、首行解码为 `"00000000" + "\u{fffd}".repeat(96 * 1024 - 8)`。
7. **`blocks_past_i32_max_from_null_structs_are_split`**：
   - 构造 8,192 行、每行 10,000 个 4-`Int64` null struct 的数组（总行大小精确等于 665,845,760 字节），关闭压缩。
   - 先断言关闭拆分（`block_bytes = usize::MAX`）会报错 `exceeds maximum size`，再断言默认 `BatchLimits::new(8192)` 成功拆分为 2 个 Block，8,192 行及所有 8,192 × 10,000 个 null 元素完全保留。

###### 6.3 现有集成测试与性能影响

- **Scala / Spark 套件**：`CometShuffleSuite`、`DisableAQECometShuffleSuite`、`CometShuffleChecksumDisabledSuite` 全部通过；`@sunchao` 本地运行全部 216 个 shuffle 测试通过。
- **性能特征**：对于总行字节数小于 1 GiB（含字符串时约 341 MiB）的常规批次，批次切分行为与原先完全一致；每行仅增加 1 次整数乘法、1 次加法与 1 次比较，热路径开销可忽略不计。

---

#### English Report

##### 1. Background & Problem Statement

This PR resolves sub-issue **#7497** (`Offset overflow - JVM columnar shuffle cuts row-to-Arrow batches by row count only`) under tracking epic **#7267** (`[EPIC] Native operators overflow Arrow's 2 GiB offset limit on large string/binary columns`).

###### 1.1 Core Problem

Arrow `Utf8` and `Binary` arrays store all values in a single contiguous buffer indexed by signed 32-bit (`i32`) offsets, capping any single column in a `RecordBatch` at `2^31 - 1` bytes (~2 GiB).

In Comet's **JVM columnar shuffle**, Spark hands sorted `UnsafeRow`s to native code (`native/shuffle/src/spark_unsafe/row.rs`), which converts them into Arrow batches and writes compressed Arrow IPC shuffle blocks. Previously, both native entry points cut batches strictly by row count (`spark.comet.shuffle.jvm.batchSize`, capped by `spark.comet.batchSize`, default 8,192):

1. **`process_sorted_row_partition`** (bypass / single-partition path): always took `std::cmp::min(batch_size, row_num - current_row)` rows.
2. **`process_sorted_partitions`** (sort-based / multi-partition spill path): sliced each partition's record pointers via `run.chunks(batch_size)`.

When a string or binary column contains large values (e.g., > ~256 KiB per value at 8,192 rows):
- Appending via Arrow's `append_value` panics with **`byte array offset overflow`** (a panic escaping JNI is undefined behavior); or
- When a dictionary-encoded column does not pay off and falls back to plain `Utf8`/`Binary`, casting fails with **`OffsetOverflowError`**.

Vanilla Spark shuffles row-by-row and has no batch offset limit, so the same query succeeds without Comet. The only prior workaround was globally lowering `spark.comet.shuffle.jvm.batchSize`, hurting all shuffles.

###### 1.2 Two Expansion Edge Cases Uncovered During Review

After the initial 1 GiB raw-row byte budget implementation, reviewer `@sunchao` reproduced two cases where the Arrow representation expands well beyond the raw `UnsafeRow` size:
1. **3× invalid UTF-8 expansion**: `get_string` replaces each invalid UTF-8 byte with the 3-byte `U+FFFD` replacement character (producible via Spark binary-to-string casts). 8,192 distinct 96 KiB strings filled with `0xff` occupy ~768 MiB as rows (under the 1 GiB budget) yet exceed 2 GiB once decoded, still triggering `byte array offset overflow`.
2. **Null struct array IPC block expansion past `i32::MAX`**: Spark stores a null element in `ARRAY<STRUCT<a: BIGINT, b: BIGINT, c: BIGINT, d: BIGINT>>` in a single slot, whereas Arrow allocates a slot in all four child arrays. 8,192 rows × 10,000 null structs take 665,845,760 bytes as rows, but with compression disabled produce a 2,672,673,620-byte IPC block—rejected by `ShuffleBlockWriter` and unusable by JVM's `NativeBatchDecoderIterator` (`Integer.MAX_VALUE` limit).

---

##### 2. Overview of Key Changes

**5 files modified** (+616 / -37):

| File Path | Diff | Summary |
| :--- | :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | +600 / -31 | Added `BatchLimits`, `MAX_BATCH_ROW_BYTES`, `MAX_BLOCK_BYTES`, `row_weight`; refactored `process_sorted_row_partition` / `process_sorted_partitions` via private `*_within` helpers; split `SortedRowEncoder::encode_batch` / `encode_block` with halving retry for oversized blocks; added 7 unit & full-size regression tests |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +3 / -1 | Updated `COMET_SHUFFLE_JVM_BATCH_SIZE` `.doc(...)` to describe it as the maximum rows per batch with early byte-budget cutoffs |
| `docs/source/contributor-guide/jvm_shuffle.md` | +7 / -2 | Updated Write Path step 5 and config table to document the 1 GiB byte budget, 3× string weighting, and `i32::MAX` block halving |
| `docs/source/contributor-guide/native_shuffle.md` | +1 / -1 | Updated `spark.comet.shuffle.jvm.batchSize` description from `"Target rows per batch"` to `"Maximum rows per batch"` |
| `docs/source/user-guide/latest/tuning/memory.md` | +5 / -2 | Updated Batch Size tuning guide to explain early batch termination for large rows (~1 GiB, or 1/3 for string schemas) |

---

##### 3. Solution Design & Implementation Details

All native changes live in `native/shuffle/src/spark_unsafe/row.rs`, keeping all public Rust signatures and JNI call sites unchanged.

###### 3.1 `BatchLimits` and Budget Constants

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

###### 3.2 3× String Schema Weighting (`row_weight`)

`row_weight(schema: &[DataType]) -> usize` recursively inspects the schema via `has_string(data_type: &DataType) -> bool`:
- Matches `Utf8 | LargeUtf8 | Utf8View` directly;
- Recurses into `List`, `LargeList`, `Map`, `Struct` fields, and `Dictionary` value types.
- Returns `3` if any string type exists anywhere in the schema, otherwise `1`.

With `MAX_BATCH_ROW_BYTES = 1 GiB`, even if every byte in a string batch is invalid UTF-8 and triples to `U+FFFD`, any single column stays around ≤1 GiB—safely below Arrow's 2 GiB `i32` offset ceiling.

###### 3.3 Dual Entry Points & Testable `*_within` Delegation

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

###### 3.4 Oversized IPC Block Splitting (`SortedRowEncoder::encode_batch`)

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

##### 4. Challenges, Trade-offs & Evolution

###### 4.1 Commit-by-Commit Evolution

1. **Commit 1 (`51babf5f`)**: Initial `MAX_BATCH_ROW_BYTES = 1 << 30` and `batch_has_room` cut in both entry points, assuming encoded blocks stayed close to raw row bytes.
2. **Commit 2 (`a3b8e320`)**: Addressed `@comphead`'s review—updated all 4 doc/config locations and removed the redundant `batch_has_room_takes_the_first_row_then_respects_both_limits` unit test.
3. **Commit 3 (`ef67ec54`)**: Addressed `@sunchao`'s two full-size reproductions—introduced `BatchLimits`, `row_weight` (3× for string schemas), `encode_batch`/`encode_block` halving retry with buffer shrinking, narrowed doc comments, and added both `#[ignore]` full-size regression tests.

###### 4.2 Trade-offs & Remaining Edge Case (#7803)

- **Single-row string decoding past 2 GiB**: Because a batch always takes its first row (`rows == 0`), a single row containing ≥~716 MiB of mostly invalid UTF-8 still panics inside Arrow's `append_value` before any block exists to split. Fixing this requires checked appends across top-level, nested, and dictionary builders, so the author tracked it separately in **#7803** (later solved in PR **#7809**), which `@sunchao` agreed with.
- **Conservative 3× string weighting**: Valid UTF-8 batches cut at ~341 MiB instead of 1 GiB, trading slightly smaller batches on huge-string workloads for zero per-byte scanning overhead and guaranteed safety (with #7803 noting the option to benchmark and remove 3× once checked appends exist).
- **CI note**: Red fork CI runs were confirmed by `@sunchao` to be transient Maven Central HTTP 429 failures fetching the parent POM before tests ran.

---

##### 5. Reviewer Comments & Discussion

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

##### 6. Test Coverage & Verification

###### 6.1 Unit & Integration Tests in `native/shuffle/src/spark_unsafe/row.rs`

1. **`sorted_row_partition_ends_batches_at_the_byte_budget`**: Table-driven test over 6 `(batch_size, budget, expected_blocks)` combinations on 10 binary rows, covering row limit, inclusive byte limit (`3 * row_bytes` and `3 * row_bytes + 1`), combined limits, and sub-row budget (`row_bytes - 1` yielding 10 single-row blocks). Verifies exact block counts and round-tripped values.
2. **`row_weight_triples_rows_whose_schema_holds_a_string`**: Verifies `row_weight` returns `1` for `Int64`/`Binary`/`List<Struct<Binary>>` and `3` for `Utf8`, `List<Struct<Utf8>>`, and `Map<entries: Struct<Utf8>>`.
3. **`string_columns_budget_for_invalid_utf8_tripling`**: With a `3 * row_bytes` budget over 10 rows, verifies `Binary` produces 4 blocks while `Utf8` produces 10 blocks, all values intact.
4. **`oversized_blocks_are_split_before_the_checksum_and_the_file`**: Injects `whole.len() - 1` (splits into 2 blocks) and `1` (splits down to 10 single-row blocks), verifying round-tripped strings and exact `Checksum` equality against the written file bytes.
5. **`sorted_partitions_end_batches_at_the_byte_budget`**: Constructs Spark-sorter-formatted page records across partitions 0 (5 rows), 1 (empty), and 2 (3 rows) with a `2 * row_bytes` budget; verifies `lengths[1] == 0`, total length matches file size, block counts `(3, 2)`, and round-tripped values.

###### 6.2 Full-Size `#[ignore]` Regression Tests (`--ignored`)

6. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`**: 8,192 distinct 96 KiB `0xff` strings with 8-digit IDs; proves rows-only cut fails while `BatchLimits::new(8192)` writes ≥3 valid blocks preserving all 8,192 decoded `U+FFFD` strings.
7. **`blocks_past_i32_max_from_null_structs_are_split`**: 8,192 rows × 10,000 null 4-`BIGINT` structs (665,845,760 bytes) with `CompressionCodec::None`; proves unsplittable path fails with `exceeds maximum size` while `BatchLimits::new(8192)` splits into 2 valid blocks preserving all 8,192 rows and every null element.

###### 6.3 Existing Suite Verification

- `CometShuffleSuite`, `DisableAQECometShuffleSuite`, `CometShuffleChecksumDisabledSuite` all passed; `@sunchao` verified all 216 native shuffle tests locally.

---

### 10. Comet PR #7809 — Return Error Instead of Panicking When Shuffle Strings Pass 2 GiB

> Source file: [`comet-pr-7809-shuffle-string-2gib-error.md`](./comet-pr-7809-shuffle-string-2gib-error.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

本 PR 是 **PR #7787** 的直接后续，用于关闭 **#7803**（`JVM columnar shuffle panics on a single row whose string decodes past 2 GiB`），同时也是 Epic **#7267**（Native 算子 Arrow 2 GiB 偏移溢出治理）中“消除 JNI 边界 panic”防线的关键一环。

###### 1.1 #7787 之后的最后一块盲区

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

##### 2. 核心改动总览

本 PR 堆叠在 #7787 之上，**新增 commit `0e36d13b`** 仅改动 2 个核心 Rust 文件：

| 文件路径 | 改动摘要 |
| :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | 新增 `append_string`、`offset_overflow_bytes`、`SortedRowEncoder::capacity` 字段及 `reset_builders`；扩展 `append_field_to_builder!`、`process_field!`、`append_column_to_builder!` 宏以支持可选 `?` 错误传播；为顶层普通字符串、字典字符串及嵌套 struct（行主序与列主序）全面接入溢出检查；在 `SortedRowEncoder::encode_batch` 中统一处理 `OffsetOverflowError`（单行报错、多行重置 builder 后二分重试）；新增与扩展全尺寸回归测试 |
| `native/shuffle/src/spark_unsafe/list.rs` | 扩展 `add_values!` 宏支持可选 `?`；在 `DataType::Utf8` 分支中将 `builder.append_value(values.get_string(idx))` 替换为 `append_string(builder, &values.get_string(idx))`（同时覆盖 List 与 Map 嵌套字符串元素） |

---

##### 3. 解决方案与实现细节

###### 3.1 `append_string`：零 panic 的受检字符串追加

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

###### 3.2 字典字符串构造器的保守边界追踪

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

###### 3.3 零侵入的宏扩展设计（覆盖全部 5 条字符串写入路径）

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

###### 3.4 `SortedRowEncoder` 溢出识别、Builder 重置与错误分级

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

##### 4. 遇到的问题、权衡与演进过程

###### 4.1 关键设计权衡

1. **保留 #7787 的 ×3 字符串行权重**：
   - 虽然现在有了精确的 `append_string` 溢出检查 + 二分重试，作者刻意**保留了 #7787 的 3× 行权重**。
   - 原因：如果在此 PR 中顺带移除 ×3 权重，会改变所有字符串工作负载的 Shuffle 批次大小，影响面超出 #7803 的 bug fix 范围；同时保留 ×3 权重使受检追加的慢路径（重置 builder + 二分重编码）在正常数据上几乎永不触发。移除 ×3 权重留待后续独立 PR 评估。
2. **为何不改用 `LargeUtf8`**：
   - 改用 `LargeUtf8` 会改变 Shuffle IPC Schema，影响所有下游 Shuffle Reader 与算子契约，代价过大；对于单值解码后即超 2 GiB 的极端单行，返回明确错误是最务实的方案。
3. **堆叠开发策略**：
   - 本 PR 堆叠在 #7787 分支之上（包含其 3 个提交），PR 描述明确声明待 #7787 合入 `main` 后再 rebase 并解除 Draft 状态。
   - CI 状态显示 `CI (fork)` 失败，与 #7787 同期属于 Fork CI 环境/Maven 429 问题。

---

##### 5. Review 评论与社区讨论

本 PR 目前处于堆叠等待状态（等待 #7787 合入），尚无直接行内 Review 评论。但在 Epic **#7267** 的架构讨论中，核心维护者 `@andygrove`（2026-12-03）明确肯定了本 PR 的方向：
- 将本 PR 的 checked appends 列为规划中 `native/common` 共享组件的标准模式之一（`"checked appends for our own builders, like the ones in #7809"`）；
- 强调“全库底线：任何偏移溢出都必须是 `CometNativeException` 而绝不能是 panic 或 abort，因为逃逸 JNI 的 panic 属于未定义行为”。

---

##### 6. 测试覆盖与性能验证

###### 6.1 新增与扩展的回归测试（`native/shuffle/src/spark_unsafe/row.rs`）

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

###### 6.2 基准性能验证（`benches/row_columnar.rs`）

针对热路径中每次字符串追加新增的长度检查，作者在 `sorted_spill` 基准测试（包含字符串列）上对比了 #7787 头部提交：
- 结论：**无超出噪声范围的性能回归**。
- 测试机上基准代码自身 A/A 对比波动为 **±4% ~ 10%**；对首次运行中出现波动的单个用例进行了两次交替重测（interleaved reruns），结果分别为 **−3.9%** 与 **+4.3%**，均不具统计显著性。

---

#### English Report

##### 1. Background & Problem Statement

This PR is a direct follow-up to **PR #7787** and closes **#7803** (`JVM columnar shuffle panics on a single row whose string decodes past 2 GiB`) under tracking epic **#7267**.

###### 1.1 The Remaining Edge Case After #7787

PR #7787 prevented multi-row offset overflows in the JVM columnar shuffle by weighting string schemas 3× against the 1 GiB row byte budget and splitting encoded IPC blocks past `i32::MAX`. However, a batch must always take its first row (`rows == 0`). Consequently, a **single `UnsafeRow`** containing ≥~716 MiB of mostly invalid UTF-8 bytes (e.g., `0xff`):
1. Is a valid `UnsafeRow` (< `i32::MAX` bytes);
2. Expands past 2 GiB when `get_string` replaces each invalid byte with the 3-byte `U+FFFD` sequence;
3. Triggers Arrow's `byte array offset overflow` **panic** inside `append_value` before any block exists to split; and
4. Causes **undefined behavior** if the panic unwinds across the JNI boundary.

Because a >2 GiB string cannot be represented in Arrow `Utf8` at all (and switching to `LargeUtf8` would break every shuffle reader's schema), the proper fix is to check bounds before appending, halve multi-row batches on overflow, and return a clear `CometError` for an unsplittable single row.

---

##### 2. Overview of Key Changes

Stacked on #7787 (3 commits from #7787 + **1 new commit `0e36d13b`** touching 2 files):

| File Path | Summary of PR #7809 Unique Changes |
| :--- | :--- |
| `native/shuffle/src/spark_unsafe/row.rs` | Added `append_string`, `offset_overflow_bytes`, `SortedRowEncoder::capacity`, and `reset_builders`; extended `append_field_to_builder!`, `process_field!`, and `append_column_to_builder!` with optional `?` propagation; wired checked appends for plain, dictionary, and nested struct strings (both row-major and field-major); updated `SortedRowEncoder::encode_batch` to return a clear error on single-row overflow and reset+halve on multi-row overflow; added and expanded full-size regression tests |
| `native/shuffle/src/spark_unsafe/list.rs` | Extended `add_values!` with optional `?` and routed `DataType::Utf8` through `append_string` (covering both List and Map elements) |

---

##### 3. Solution Design & Implementation Details

###### 3.1 Checked String Append (`append_string`)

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

###### 3.2 Conservative Upper-Bound Tracking for Dictionary Builders

In `append_columns` (`DataType::Utf8` with `prefer_dictionary_ratio > 1.0`), `StringDictionaryBuilder<Int32Type>` does not expose its internal deduplicated values buffer length. The code tracks `let mut appended = 0_usize;` across appended values (duplicates included):
- Guarantees an upper bound on dictionary value bytes;
- Returns `ArrowError::OffsetOverflowError(appended)` before `builder.append_value(value)` can panic;
- On multi-row batches, lets `encode_batch` safely halve the batch.

###### 3.3 Optional `?` Macro Extensions (Covering All 5 String Paths)

To avoid altering non-string closures or codegen:
- `append_column_to_builder!` (`row.rs`): accepts optional `, ?` for top-level plain and dictionary `Utf8` columns.
- `append_field_to_builder!` (`row.rs` → `append_field`): accepts optional `, ?` for row-major struct fields (e.g., structs nested inside lists/maps).
- `process_field!` (`row.rs` → `append_nested_struct_fields_field_major`): adds an `@append` helper rule; only `DataType::Utf8` passes `; append_string`, calling `append_string(field_builder, &value)?`.
- `add_values!` (`list.rs` → `append_to_builder`): accepts optional `, ?` for `DataType::Utf8` list elements and map keys/values.

###### 3.4 Builder Reset and Overflow Handling in `SortedRowEncoder`

- **`offset_overflow_bytes`**: matches `Err(CometError::Arrow { source: ArrowError::OffsetOverflowError(bytes) })`, unifying overflows from `append_string`, dictionary tracking, and dictionary-to-plain `cast`.
- **`reset_builders`**: when an append fails mid-batch, earlier columns already hold rows and nested builders can have mismatched child lengths. Storing `capacity` on `SortedRowEncoder` allows `reset_builders()` to rebuild clean builders via `make_builders` before retrying halved slices.
- **`encode_batch` flow**:
  - **Single row (`row_end - row_start == 1`) with `Some(bytes)`**: truncates `self.buffer` to `start` and returns `CometError::Internal` stating the decoded byte count, `i32::MAX`, and that invalid UTF-8 triples when decoded.
  - **Multi-row (`row_end - row_start > 1`) with `overflow.is_some()`**: calls `self.reset_builders()?`, then shares the existing truncate + `shrink_to` + recursive halving path with oversized IPC blocks.

---

##### 4. Challenges, Trade-offs & Evolution

- **Retaining #7787's 3× row weight**: Kept intentionally so valid string workloads do not change batch sizes in a bug-fix PR, and so the slow reset+split retry path rarely triggers. Removing the 3× weight is deferred to a separate change.
- **No `LargeUtf8` promotion**: Changing the shuffle schema would affect every reader; returning a clean error for an unrepresentable single >2 GiB string is the realistic boundary.
- **Stacked PR workflow**: Stacked atop #7787's 3 commits, to be rebased onto `main` and marked ready once #7787 merges.

---

##### 5. Reviewer Comments & Discussion

No inline review comments have been posted yet while the PR awaits #7787's merge. However, in the epic **#7267** design discussion (2026-12-03), `@andygrove` explicitly highlighted #7809's checked appends as a core building block to standardize in `native/common` and reinforced that preventing panics from escaping JNI is a top-priority floor across all operators.

---

##### 6. Test Coverage & Verification

###### 6.1 Tests in `native/shuffle/src/spark_unsafe/row.rs`

1. **`a_single_row_whose_string_decodes_past_2_gib_fails_cleanly`** (`#[ignore]`, verified locally with `--ignored`):
   - Builds a single row with **800 MiB of `0xff`** (~2.4 GiB decoded as `U+FFFD`).
   - Asserts clean failure containing `"more than one Arrow array holds"` (no panic) across **5 schema placements**: plain top-level `Utf8`, dictionary top-level `Utf8` (`ratio = 2.0`), field-major `Struct<s: Utf8>`, `List<Utf8>`, and row-major `List<Struct<s: Utf8>>`.
2. **`invalid_utf8_strings_tripled_past_2_gib_do_not_overflow`** (`#[ignore]`, expanded from #7787):
   - Verifies 8,192 distinct 96 KiB `0xff` strings succeed under **3 configurations**: default `BatchLimits::new(8192)` (≥3 blocks via 3× weight), unweighted plain `Utf8` (`ratio = 1.0`, ≥2 blocks via checked append + reset + split), and unweighted dictionary `Utf8` (`ratio = 2.0`, ≥2 blocks via dictionary bound + reset + split).
3. **`blocks_past_i32_max_from_null_structs_are_split`** (`#[ignore]`) and all regular `spark_unsafe` tests plus `CometShuffleSuite`, `DisableAQECometShuffleSuite`, and `CometShuffleChecksumDisabledSuite` pass.

###### 6.2 Benchmark Verification (`benches/row_columnar.rs`)

- Ran `sorted_spill` (includes a string column) against #7787's head: **no regression beyond noise**.
- An A/A baseline run on the test machine varied by **±4% to 10%**; two interleaved reruns of the single initially flagged case measured **−3.9%** and **+4.3%**, neither statistically significant.

---

### 11. Comet PR #7817 — Run Native Sort Aggregates Without the Sort on Grouping Keys

> Source file: [`comet-pr-7817-native-sort-aggregate-without-sort.md`](./comet-pr-7817-native-sort-aggregate-without-sort.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

本 PR 用于解决 **#7146**（`Run SortAggregateExec as a native hash aggregate without its input sort`）。

###### 1.1 问题根因

在 Spark 中，当聚合缓冲区无法在定长/可变的 `UnsafeRow` 中就地存储状态（最典型的是字符串/二进制 `min`/`max`）时，Spark 无法规划 `HashAggregateExec`，只能规划 **`SortAggregateExec`**，并由 `EnsureRequirements` 在其下方插入一个按分组键排序的 **`SortExec`**。

当 Comet 将该物理计划转换为原生算子时，虽然底层 DataFusion 聚合算子本身就能按哈希表完成分组聚合，但 Comet 此前**原样保留了底部的 `CometSortExec`**。这导致两个严重问题：
1. **极高的排序开销**：对整个输入数据先进行全量外部排序，尤其在字符串键或多列分组键上代价高昂；
2. **内存压力下的严重可靠性缺陷（#7146 生产事故）**：
   - `ExternalSorter` 为每个缓冲批次预留约 2 倍内存，且在 DataFusion 55 中 spill 释放内存后必须重新竞争配额（`apache/datafusion#24739`，DataFusion 56 修复）；
   - 更致命的是，当输入按全部自分组键排序时，DataFusion 运行 `OrderedPartialAggregateStream`，该流式聚合**无法 spill**，一旦内存预留被拒便直接任务失败；而哈希模式的 Partial 聚合则可以提前 emit 并 spill。
   - 在 #7146 报告的真实作业中（87 列 `GROUP BY` + 字符串 `min`/`max`），**40 个 Map Task 中有 39 个因 `Additional allocation failed for OrderedPartialAggregateStream[0]` 失败**，重试又在 `ExternalSorterMerge[0]` 中失败。

###### 1.2 为什么默认关闭（以及与上下游 Issue/PR 的关联）

本 PR 新增开关 `spark.comet.exec.sortAggregate.dropInputSort.enabled`（**默认 `false`**），原因有二：
1. **DataFusion 55 哈希聚合内存低报问题（#6936）**：在 DataFusion 55.2 中，分组字符串 `min`/`max` 的 `MinMaxBytesAccumulator` 保留历史最大 `Vec<u8>` 容量却只按当前值长度上报 `size()`（4 组 64 个分组实测占用 16.78 MB 仅上报 6.4 KB）。上游修复 `apache/datafusion#26154` 合入 DataFusion 56.0.0，将在 Comet 的 **#7249**（`deps: upgrade to DataFusion 56.0.0`）升级后引入。在此之前默认启用存在原生内存超出预留的风险。
2. **高基数（低聚合率）场景存在性能权衡**：在每组仅几行、总计百万分组的场景下，哈希聚合随机更新分组的缓存未命中及 DataFusion 分组字符串 `min`/`max` 累加器开销可能慢于先排序再流式聚合（慢约 15%–20%）。作者同步在 DataFusion 上游发起了 **`apache/datafusion#27914`** 与优化 PR **`apache/datafusion#27920`**（使分组字符串 `min`/`max` 累加器在微基准测试中提速 8%–27%）。未来默认开启需要同时具备 DataFusion 56 以及上述上游优化或运行期自适应选择。

---

##### 2. 核心改动总览

共修改 **5 个 Scala 文件**（+431 / -3），**无需任何 Rust 侧改动**：

| 文件路径 | 改动行数 | 核心职责 |
| :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +13 / -0 | 新增布尔配置 `COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED`（`spark.comet.exec.sortAggregate.dropInputSort.enabled`，默认 `false`），遵循文档规范 Rule T3 |
| `spark/src/main/scala/org/apache/comet/rules/CometExecRule.scala` | +91 / -2 | 新增 `ORDER_SENSITIVE_AGGREGATES`、`withoutAggregateInputSort`（Protobuf 计划改写）、`dropSortAggregateInputSorts` 与 `withoutInputSort`；在转换阶段之后调用该 Pass；将 3 处聚合回退点统一改为调用 `agg.sparkFallback(...)` |
| `spark/src/main/scala/org/apache/spark/sql/comet/operators.scala` | +24 / -1 | 在 `CometBaseAggregateExec` 中新增 `droppedInputSort` 及其 `equals`/`hashCode` 参与；在 `CometSortAggregateExec` 中重写 `outputOrdering`（丢弃排序时返回 `Nil`）与 `sparkFallback`（回退 Spark 时重新套回 `SortExec`） |
| `spark/src/test/scala/org/apache/comet/exec/CometAggregateSuite.scala` | +198 / -0 | 新增 9 个端到端/计划测试（覆盖 AQE 开/关、投影重排、`nativeOp` Protobuf 校验、顺序敏感聚合、Sort-Merge Join、无 Shuffle 直连、多列/Null/NaN/±0.0、Distinct 多阶段、Transition Revert、Spark Final 混合） |
| `spark/src/test/scala/org/apache/spark/sql/benchmark/CometSortAggregateBenchmark.scala` | +105 / -0 | 新增专用基准测试类，覆盖 800 万行下 1K/10K/100K/1M 整型键、10K 字符串键及三列复合键的 Spark vs Comet（带排序 / 去排序）对比 |

---

##### 3. 解决方案与实现细节

###### 3.1 `CometExecRule` 中的后置改写 Pass（`dropSortAggregateInputSorts`）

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

###### 3.2 安全校验与 Protobuf 计划拼接（`withoutInputSort` / `withoutAggregateInputSort`）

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

###### 3.3 `CometSortAggregateExec` 的输出顺序与 Spark 回退修复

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

##### 4. 遇到的问题、权衡与演进过程

###### 4.1 三个 Commit 的关键演进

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

###### 4.2 构建环境插曲（#7664）

PR 提交时 `main` 刚通过 **#7664** 升级至 Arrow Java 20.0.0，作者本地环境暂无法拉取该依赖，因此在 #7664 前一个 commit 上 cherry-pick 本 PR 代码完成本地构建与全量验证（零冲突且不涉及任何 Arrow Java 代码），由 GitHub CI 覆盖最新 `main`。

---

##### 5. Review 评论与社区讨论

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

##### 6. 测试覆盖与性能验证

###### 6.1 新增测试（`CometAggregateSuite.scala`，共 9 个测试方法）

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

###### 6.2 性能基准与内存抗压验证（`CometSortAggregateBenchmark`）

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

#### English Report

##### 1. Background & Problem Statement

This PR closes **#7146** (`Run SortAggregateExec as a native hash aggregate without its input sort`).

###### 1.1 Root Cause

Spark plans a `SortAggregateExec` whenever an aggregation buffer cannot hold a value in an `UnsafeRow` (e.g., string/binary `min`/`max`), and `EnsureRequirements` places a `SortExec` on the grouping keys underneath it. Previously, Comet preserved that `CometSortExec` even though DataFusion's aggregate hashes its groups regardless of input order. This caused:
1. **Unnecessary full-input sorting overhead**, especially expensive for string and multi-column keys.
2. **Severe OOM/spill failures under memory pressure (#7146)**:
   - `ExternalSorter` reserves ~2× per buffered batch and suffers from spill-memory re-acquisition contention in DataFusion 55 (`apache/datafusion#24739`, fixed in 56).
   - On input sorted by all grouping keys, DataFusion runs `OrderedPartialAggregateStream`, which **cannot spill** and fails immediately when an allocation is denied—whereas hash partial aggregation emits early and spills.
   - In #7146 (87 grouping columns with string `min`/`max`), **39 of 40 map tasks failed** with `Additional allocation failed for OrderedPartialAggregateStream[0]`, and retries failed in `ExternalSorterMerge[0]`.

###### 1.2 Why Off by Default & Cross-Repo Context

The new config `spark.comet.exec.sortAggregate.dropInputSort.enabled` defaults to **`false`** for two reasons:
1. **DataFusion 55 memory under-reporting (#6936)**: `MinMaxBytesAccumulator` retains peak `Vec<u8>` capacity while reporting only current string length in `size()`. Fixed upstream in `apache/datafusion#26154` (DataFusion 56.0.0), arriving in Comet via **#7249**.
2. **High-cardinality regression**: With very few rows per group across millions of groups, hash aggregation is 15%–20% slower than sorting + streaming due to random cache misses and grouped string `min`/`max` accumulator overhead. The author opened **`apache/datafusion#27914`** and **`apache/datafusion#27920`** upstream (speeding up the accumulator by 8%–27% in micro-benchmarks).

---

##### 2. Overview of Key Changes

**5 Scala files modified** (+431 / -3), **zero Rust changes**:

| File Path | Diff | Summary |
| :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/CometConf.scala` | +13 / -0 | Added `COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED` (`spark.comet.exec.sortAggregate.dropInputSort.enabled`, default `false`), compliant with documentation Rule T3 |
| `spark/src/main/scala/org/apache/comet/rules/CometExecRule.scala` | +91 / -2 | Added `ORDER_SENSITIVE_AGGREGATES`, `withoutAggregateInputSort`, `dropSortAggregateInputSorts`, and `withoutInputSort`; wired pass after conversion; unified 3 aggregate fallback sites onto `agg.sparkFallback(...)` |
| `spark/src/main/scala/org/apache/spark/sql/comet/operators.scala` | +24 / -1 | Added `droppedInputSort` to `CometBaseAggregateExec` (including `equals`/`hashCode`); overrode `outputOrdering` and `sparkFallback` on `CometSortAggregateExec` |
| `spark/src/test/scala/org/apache/comet/exec/CometAggregateSuite.scala` | +198 / -0 | Added 9 test suites covering AQE on/off, projections, protobuf `nativeOp` inspection, order-sensitive aggregates, SMJ, repartitioned partial, null/NaN/±0.0/multi-col keys, distinct aggregates, transition revert, and Spark final |
| `spark/src/test/scala/org/apache/spark/sql/benchmark/CometSortAggregateBenchmark.scala` | +105 / -0 | New benchmark comparing Spark vs Comet (with/without input sort) across 6 cardinalities/key shapes on 8M rows |

---

##### 3. Solution Design & Implementation Details

###### 3.1 Post-Conversion Pass (`dropSortAggregateInputSorts`)

Runs in `CometExecRule` after conversion and `revertRedundantColumnarShuffle`, ensuring only a `CometSortExec` converted alongside its `CometSortAggregateExec` is touched (never a sort under a Spark aggregate).

Matches only `ShuffleExchangeLike` whose direct child is a `Partial` or `PartialMerge` `CometSortAggregateExec`:
- The shuffle discards input ordering anyway and Spark re-sorts below the final aggregate;
- Because the shuffle ends the native execution block, the partial aggregate has **no native ancestor** whose embedded `nativeOp` protobuf could become stale;
- Benchmarks show all performance gains (and high-cardinality slowdowns) come from the partial stage.

###### 3.2 Safety Checks & Protobuf Splicing (`withoutInputSort` / `withoutAggregateInputSort`)

`withoutInputSort` returns `None` unless:
1. `agg.child` is a `CometSortExec`;
2. `sort.sortOrder` matches `agg.originalPlan.requiredChildOrdering.headOption` in length and `SortOrder.orderingSatisfies`;
3. None of `agg.aggregateExpressions` is in `ORDER_SENSITIVE_AGGREGATES = Set("First", "Last", "CollectList", "ListAgg")`;
4. `agg.serializedPlanOpt.isEmpty`.

`withoutAggregateInputSort(op: Operator)` splices out the `Sort` under `HashAgg` (handling an optional enclosing `Projection` node), rewires `HashAgg`'s child to `sort.getChildren(0)`, and sets `ordered_by_grouping_keys = false`.

###### 3.3 Ordering, Equality & Fallback Safety (`operators.scala`)

- `CometBaseAggregateExec` adds `def droppedInputSort: Option[Seq[SortOrder]] = None` and includes it in `equals` and `hashCode` (fixing `CometPlanEqualitySuite`).
- `CometSortAggregateExec` overrides:
  - `outputOrdering`: returns `Nil` when `droppedInputSort.isDefined`.
  - `sparkFallback(newChildren)`: re-wraps each child in `SortExec(order, global = false, _)` before delegating to `super.sparkFallback`.
- All three fallback sites in `CometExecRule` (`restoreSparkPartial`, ancestor fallback propagation, and `revertChain`) now call `agg.sparkFallback(...)`, and external rules (`RevertNativeForTransitionHeavyStages`, `MakeDateEvaluation`) automatically get the restored `SortExec` as well.

---

##### 4. Challenges, Trade-offs & Evolution

- **Commit 1 (`ff176c8f`)**: Initial implementation dropped input sorts on both `Partial`/`PartialMerge` and `Final`/`Complete` aggregates (keeping `orderedOutput = true` for Final) and introduced a separate `restoreSparkPlan` method.
- **Commit 2 (`0e5de7f4`)**: Simplified to partial-under-shuffle only (eliminating stale ancestor `nativeOp` bugs), replaced `restoreSparkPlan` with `CometExec.sparkFallback`, added `droppedInputSort` to `equals`/`hashCode` (fixing CI's `CometPlanEqualitySuite` failure), updated `CometConf` docs for Rule T3, and strengthened tests with `hasSortBelowHashAgg(partial.nativeOp)` and `transitionRevert` coverage.
- **Commit 3 (`1009c6d3`)**: Removed the unused `Complete` import in `CometExecRule.scala`.
- **Build note**: Local testing was cherry-picked onto the commit right before #7664 (Arrow Java 20.0.0) due to local artifact fetch restrictions; GitHub CI verified current `main`.

---

##### 5. Reviewer Comments & Discussion

Received **6 reviews** and **10 inline comments**, led by `@comphead`:

1. **Stale `nativeOp` on Final aggregates with native parents (`#4762657204`)**: `@comphead` caught that rewriting a `Final` aggregate's `nativeOp` does not reach the serialized native block when a native parent (e.g., `CometSortMergeJoinExec`, `CometProjectExec`, `CometFilterExec`) already embedded the old child `nativeOp`. Recommended dropping only the partial's sort under a shuffle and removing `Final`/`Complete`/`orderedOutput`. Author adopted this in `0e5de7f4a`.
2. **`sparkFallback` vs `restoreSparkPlan` correctness bug (`#4762657211`)**: `@comphead` pointed out that `RevertNativeForTransitionHeavyStages` and `MakeDateEvaluation` invoke `CometExec.sparkFallback`, not `restoreSparkPlan`, which would cause duplicate groups under `spark.comet.exec.transitionRevert.enabled=true`. Author overrode `sparkFallback`, unified the 3 `CometExecRule` call sites, and added a `transitionRevert` test.
3. **Asserting on serialized `nativeOp` (`#4762657220`)**: `@comphead` noted the SMJ and multi-key tests could pass even if the native `Sort` remained; author added `hasSortBelowHashAgg(partial.nativeOp)` assertions.
4. **Non-empty assertion before `foreach` (`#4762657223`)**: `@comphead` flagged a vacuous `foreach` in the repartitioned partial test; author added `assert(partials.nonEmpty, plan)`.
5. **Docs Style Guide Rule T3 (`#4762657227`)**: `@comphead` asked to replace standalone `"native"` in `CometConf.scala` with `"running in Comet"` / `"Rust-implemented"` and shorten the doc; author updated it.
6. **CI `Spark 4.1, JDK 17 [exec]` failure**: `@comphead` asked to check the failure; author traced it to `CometPlanEqualitySuite` flagging `droppedInputSort` missing from `equals`/`hashCode`, fixed it, and verified `CometPlanEqualitySuite` + 18/18 `SortAggregate` tests pass.

---

##### 6. Test Coverage & Verification

###### 6.1 Unit & Integration Tests (`CometAggregateSuite.scala`)

9 new tests covering: basic & projected aggregates (AQE on/off, `nativeOp` protobuf check, `sparkFallback` check, config off), order-sensitive `first`/`last`/`collect_list`, Sort-Merge Join input ordering, repartitioned partial without shuffle, null/NaN/±0.0/infinity/null-string multi-column keys + join, multi-stage `count(DISTINCT)` aggregates, `transitionRevert.enabled=true`, and Spark Final hybrid execution. Also verified `CometAggregateSuite`, `CometExecRuleSuite`, and `CometInMemoryCacheSuite` with the flag forced on (**386 passed, 0 failed**).

###### 6.2 Benchmarks & Memory-Pressure Reliability (`CometSortAggregateBenchmark`)

**Throughput (8M rows, string `min`/`max`, `local[1]`)**:
- `int key, 1,000 groups` (~8,400 rows/group): 1,701 ms → 576 ms (**3.0× faster**)
- `int key, 10,000 groups` (~840 rows/group): 1,896 ms → 677 ms (**2.8× faster**)
- `int key, 100,000 groups` (~84 rows/group): 2,085 ms → 2,392 ms (15% slower)
- `int key, 1,000,000 groups` (~8 rows/group): 3,424 ms → 4,105 ms (20% slower)
- `string key, 10,000 groups` (~840 rows/group): 4,272 ms → 751 ms (**5.7× faster**)
- `three keys, 11,100 groups` (~760 rows/group): 4,920 ms → 823 ms (**6.0× faster**)

**Reliability under memory pressure (12-column `GROUP BY`, string `min`/`max`, 4.2M rows, ~1 row/group, `local[1]`)**:
- Off-heap pool 64 / 128 / 256 MB: **input sort fails at all three sizes** (`Additional allocation failed for OrderedPartialAggregateStream[0]`); **no input sort succeeds at all three** (22.6 s / 18.3 s / 19.0 s, spilling cleanly).

---

## Part 4: Apache DataFusion Comet — 本地/Fork 已准备待提交 / Prepared Unsubmitted Drafts

### 12. Comet Draft (#7501) — Grouped Accumulator Offset Overflow & O(emitted) EmitTo::First

> Source file: [`comet-draft-7501-collect-list-offset-overflow.md`](./comet-draft-7501-collect-list-offset-overflow.md)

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

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

本分支对应 Epic **#7267** 中的子问题 **#7501**（`Offset overflow - Comet's grouped accumulators build one array for all emitted groups`），是 **#7278**（聚合分块输出）在累加器侧的前置基础工作。

###### 1.1 问题一：多组累加器在 2 GiB 溢出时直接 panic

Comet 自研的多个 `GroupsAccumulator` 在 `evaluate` 和 `state`（含 spill 时）都会将所有待输出分组拼成一个单一的 Arrow 数组。在 `EmitTo::All` 下，一旦单个任务内所有分组的变长数据总和超过 Arrow `i32` 偏移上限（2 GiB），即使每个分组自身的数据很小也会溢出：
- `collect_list` 使用 `arrow::compute::concat` / `interleave`，本就能返回 `OffsetOverflowError`（但总元素个数 `num_rows > i32::MAX` 未显式检查）；
- **`collect_set`**（`collect.rs`）、**`max_by`/`min_by`**（`max_min_by.rs`）以及 **`min_max_struct`**（`min_max_struct.rs`）调用 `arrow-row` 的 `RowConverter::convert_rows`，在 `arrow-row 59.3.2`（`src/variable.rs:294`）内部会直接 **panic: `offset overflow`**；
- **`listagg`**（`list_agg.rs`）通过 `StringArray::from` / `BinaryArray::collect` 构造数组，**`approx_percentile`**（`approx_percentile.rs`）通过 `BinaryBuilder::append_value` 构造状态数组，两者在超过 2 GiB 时均直接 **panic: `byte array offset overflow`**。

在 Comet 中，从 Rust 逃逸到 JNI 的 panic 属于未定义行为，且无法让上层算子捕获并优雅处理。

###### 1.2 问题二：`collect_list` 与 `collect_set` 的 `EmitTo::First(n)` 呈 $O(N^2)$ 二次复杂度

要彻底解决 #7278，聚合算子需要反复调用 `EmitTo::First(n)` 按字节预算分块输出。但此前两个累加器的实现使得每次 `EmitTo::First(n)` 的开销都与**全部剩余数据量成正比**：
- **`CollectListGroupsAccumulator`**：按批次存储 `ranges: Vec<Vec<RowRange>>`；每次 `evaluate(EmitTo::First(n))` 都要遍历全部批次的 `ranges` 做计数排序，随后 `compact(n)` 对每个部分保留的批次立刻执行 `arrow::compute::take` 重建并重编号所有剩余分组。如果以小块分批输出 $G$ 个分组，总时间退化为 $O(G^2 / n)$。
- **`CollectSetGroupsAccumulator`**：所有分组的去重条目混存于单一扁平 `entries: Vec<SetEntry>`；每次 `evaluate(EmitTo::First(n))` 扫描全部 `entries` 计数排序，随后 `compact(n)` 将所有剩余条目重新插入新哈希表并重编号 `entry.group -= emit_groups`。同样导致分块输出呈二次时间复杂度。

---

##### 2. 核心改动总览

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

##### 3. 解决方案与实现细节

###### 3.1 Commit 1：全量分组累加器防 panic 溢出检查

###### A. 分块安全解码 `convert_rows_checked`（`agg_funcs/mod.rs`）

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

###### B. 精确总字节前置校验 `check_byte_array_len`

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

###### 3.2 Commit 2：`collect_list` 与 `collect_set` 的 $O(\text{emitted})$ `EmitTo::First` 重构

###### 公共数据结构（`collect.rs`）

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

###### A. `CollectListGroupsAccumulator` 架构重构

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

###### B. `CollectSetGroupsAccumulator` 架构重构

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

##### 4. 遇到的问题、权衡与演进过程

1. **两阶段 Commit 划分**：严格遵循作者在 #7501 认领评论中规划的两步走策略——Commit 1 专注消除所有分组累加器的 panic（覆盖 5 个文件，零行为回退），Commit 2 专注优化 `collect_list`/`collect_set` 的 `EmitTo::First` 复杂度，便于独立 Review 和 bisect。
2. **`SetEntry` 布局与内存效率权衡**：将链表指针放入平行 `next: Vec<u32>` 而非塞进 `SetEntry`，既保证了 `SetEntry` 紧凑的 3 字（24 字节）缓存行对齐（避免结构体尾部 4 字节填充浪费），又只在遍历单组链表时才访问 `next`。
3. **压缩阈值权衡**：选择 2× 倍率（50% 死亡率）配合最小下限（`COMPACT_MIN_NODES = 64`、`COMPACT_MIN_ARENA_BYTES = 1024`），在“内存及时回收（至多 2× 峰值）”与“严格 $O(N)$ 均摊时间（每个元素最多被压缩 $O(\log)$ / 常数次）”之间取得经典平衡；同时对 `CollectList` 中 100% 存活的批次采用 `BatchAction::Keep` 避免无谓的 `take` 拷贝。
4. **未提交状态说明**：本分支已在本地完成全部代码实现与单元测试编写，尚未向上游 `apache/datafusion-comet` 开启 PR（结合 #7267 中 `@andygrove` 2026-12-03 提出的统一 `native/common` 共享 helper 讨论，后续提交前可评估是否将 `convert_rows_checked` / `check_byte_array_len` 上提至共享模块）。

---

##### 5. Review 评论与社区讨论

由于本分支尚未提交为上游 PR，暂无 PR Review 评论。相关社区背景记录在 **#7501** 与 **#7267** 中：
- **#7501 认领计划（2026-12-01）**：作者在认领时完整阐述了分两步解决的方案（1. 分块 `convert_rows` + 前置字节检查消除 panic；2. 优化 `collect_list`/`collect_set` 的 `EmitTo::First(n)` 消除二次复杂度），本分支的两个 Commit 与该计划严丝合缝。
- **#7267 架构讨论（2026-12-03）**：`@andygrove` 将 #7501 归类为“Mergers”与“panic-to-error”双类问题，并指出消除 panic 应优先落地。

---

##### 6. 测试覆盖与性能验证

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

#### English Report

##### 1. Background & Problem Statement

This local/fork branch addresses **#7501** (`Offset overflow - Comet's grouped accumulators build one array for all emitted groups`) under epic **#7267**, serving as the accumulator-side prerequisite for chunked emit (**#7278**).

###### 1.1 Problem 1: Panics on 2 GiB Offset Overflow in Grouped Accumulators

Comet's custom `GroupsAccumulator` implementations materialize one Arrow array across all emitted groups in `evaluate` and `state` (including during spill). Under `EmitTo::All`, once variable-length values across all groups exceed Arrow's `i32::MAX` (~2 GiB) offset limit:
- `collect_list` already uses `concat`/`interleave` (which return `OffsetOverflowError`), though `num_rows > i32::MAX` was not explicitly checked;
- **`collect_set`**, **`max_by`/`min_by`**, and **`min_max_struct`** call `arrow-row`'s `RowConverter::convert_rows`, which **panics** with `offset overflow` (`arrow-row 59.3.2`, `src/variable.rs:294`);
- **`listagg`** (`StringArray::from` / `BinaryArray::collect`) and **`approx_percentile`** (`BinaryBuilder::append_value`) **panic** with `byte array offset overflow`.

A Rust panic escaping across JNI is undefined behavior and prevents upper operators from recovering cleanly.

###### 1.2 Problem 2: Quadratic $O(N^2)$ Cost of Repeated `EmitTo::First(n)`

Chunked emit (#7278) calls `EmitTo::First(n)` repeatedly. Previously:
- `CollectListGroupsAccumulator` scanned all retained batches' `ranges` via counting sort on every `evaluate`, then ran `compact(n)` which immediately re-`take`d every partially retained batch and renumbered all remaining groups.
- `CollectSetGroupsAccumulator` scanned all `entries` via counting sort on every `evaluate`, then `compact(n)` re-inserted every remaining entry into a fresh hash table and renumbered `entry.group`.

Both made chunked emission quadratic in the number of groups.

---

##### 2. Overview of Key Changes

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

##### 3. Solution Design & Implementation Details

###### 3.1 Commit 1: Returning `OffsetOverflowError` Instead of Panicking

- **`convert_rows_checked` / `convert_rows_checked_with_limit` (`agg_funcs/mod.rs`)**:
  - Relies on the invariant that a decoded variable-length value is never longer than its `arrow-row` encoded bytes.
  - Accumulates rows into chunks of at most `max_chunk_bytes` (`i32::MAX`), keeping every `converter.convert_rows` call safely in bounds.
  - **Zero-overhead fast path**: when all rows fit in one chunk (`chunks.is_empty()`), decodes directly with no `concat`.
  - **Multi-chunk path**: concatenates decoded chunks with `arrow::compute::concat(&refs)?`, which returns `ArrowError::OffsetOverflowError` on true overflow while still succeeding if encoding overhead alone crossed `i32::MAX`.
  - Adopted by `collect_set`, `max_min_by`, and `min_max_struct`.
- **`check_byte_array_len` (`agg_funcs/mod.rs`)**:
  - Used by `ApproxPercentileGroupsAccumulator::state_with_limit` (incremental `checked_add` per compressed summary) and `ListAggGroupsAccumulator::{evaluate_with_limit, state_with_limit}` (reusing `emitted_bytes` already computed in `take_emitted`).

###### 3.2 Commit 2: $O(\text{emitted})$ `EmitTo::First` in `collect_list` & `collect_set`

###### A. `CollectListGroupsAccumulator`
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

###### B. `CollectSetGroupsAccumulator`
- **Preserves 3-word `SetEntry` size**: Stores linked-list `next` indices in a parallel `next: Vec<u32>` so `size_of::<SetEntry>()` remains 24 bytes (verified by `set_entry_stays_three_words`).
- **$O(1)$ logical group renumbering via `group_offset: u32`**:
  - Stores `internal_group = self.group_offset + group` in `SetEntry::group` and `RowIndex` hash keys.
  - On `EmitTo::First(n)`: drains `groups.drain(..emit_groups)`, updates `live_entries` / `live_arena_bytes`, and advances `group_offset += emit_groups` without touching `entries` or rebuilding `RowIndex`, while preventing false hash collisions between emitted and remaining groups.
  - Guards `u32` overflow in `ensure_groups` (`group_offset + total_num_groups > u32::MAX`) and `needs_compact` (`group_offset > u32::MAX / 2`).
- **Amortized compaction**: Rebuilds `arena`, `entries`, `next`, `index` and resets `group_offset = 0` once dead entries ≥ 50% (min 64), dead arena bytes ≥ 50% (min 1024), or `group_offset > u32::MAX / 2`.
- **Memory accounting**: `size()` updated to include `next`, `groups`, `nodes`, and `batches` capacities.

---

##### 4. Challenges, Trade-offs & Evolution

- **Clean two-commit separation**: Commit 1 strictly eliminates panics across all 5 grouped accumulator files with zero regression on normal paths; Commit 2 cleanly isolates the algorithmic overhaul of `collect_list` and `collect_set`.
- **Parallel `next: Vec<u32>` vs embedding in `SetEntry`**: Kept `SetEntry` at 24 bytes (3 words) without struct padding bloat.
- **Compaction threshold**: 2× dead-ratio threshold (with minimum floors of 64 nodes / 1024 arena bytes) bounds retained dead memory to ≤2× while guaranteeing $O(N)$ amortized total work.
- **Unsubmitted status**: Prepared locally on `collect-list-offset-overflow` and ready for upstream PR submission (can optionally align helpers with `native/common` per `@andygrove`'s 2026-12-03 proposal on #7267).

---

##### 5. Reviewer Comments & Discussion

No upstream PR reviews yet. In **#7501** (2026-12-01), the author claimed the issue with this exact two-part design; in **#7267** (2026-12-03), `@andygrove` categorized #7501 under both "Mergers" and the high-priority "panic-to-error" floor.

---

##### 6. Test Coverage & Verification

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

---

### 13. Comet Draft — Native Delta Scans on Single-Container ADLS Gen2 Tables

> Source file: [`comet-draft-delta-abfs-single-container.md`](./comet-draft-delta-abfs-single-container.md)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `delta-abfs-single-container` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | None |
| **Commits** | 1 commit: `833734e0e35a95e79f6489821183e9b2fefe57eb` — `fix(delta): allow native Delta scans on single-container ADLS Gen2 tables` |
| **Changed Files & Diff Stats** | 6 files changed, 215 insertions(+), 59 deletions(-) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

在 Azure Data Lake Storage Gen2（ADLS Gen2）中，路径 URI 使用 `abfs://` 或 `abfss://` 协议，格式为：

```text
abfss://<container>@<account>.dfs.core.windows.net/<path>
```

按照 RFC 3986 URI 语法，`<container>` 位于 authority 的 `userinfo` 段中。

此前在 `contrib/delta-spark` 的原生 Delta 扫描准入检查（`DeltaScanSupport.declineReason`）中，`userInfoBearingAuthorityReason` 会一刀切地拒绝所有包含 `userinfo` 的 URI。当时的理由是：在 Native 侧，对象存储缓存、`ObjectStoreUrl` 和 DataFusion 注册表仅按 `(scheme, host, port)` 作为 key，会丢弃 `userinfo`；如果同一个存储账号下存在两个不同 container（例如表数据和 Deletion Vector 跨 container），二者就会碰撞到同一个 store handle 上。

这一防御性检查虽然避免了多 container 冲突，却也误伤了最常见的 ADLS Gen2 场景——**单 container、单存储账号的 Delta 表**。事实上：
1. 对于 ABFS，Native 侧会将 container 保留在 store key 中（而非像其他 scheme 那样丢弃 `userinfo`）。
2. `NativeConfig.extractScanObjectStoreOptions` 已经具备单 container / 单账号的 ABFS 认证解析能力（通过 `AbfsAuthResolver.resolve` 和 `AbfsAuthResolver.nativeFallbackReason`）。

因此，用户即使所有数据文件、Deletion Vector（DV）以及表根目录都在同一个 ADLS Gen2 container 中，原生 Delta 扫描也会被提前拒绝并回退到 Spark。本改动旨在精准放行单 container ADLS Gen2 表的原生 Delta 扫描，同时继续严格拦截跨 container、跨存储账号、混合文件系统以及非 ABFS 的 `userinfo` 路径。

##### 2. 核心改动总览

| 文件路径 | 变更类型 | 变更行数 | 核心职责 |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/objectstore/NativeConfig.scala` | 修改 | +26 / -10 | 抽取 `private[comet] def abfsStoreReason`，开放 `private[comet] def isAbfs`，让 `extractScanObjectStoreOptions` 复用同一校验逻辑 |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/DeltaScanSupport.scala` | 修改 | +22 / -13 | 在 `userInfoBearingAuthorityReason` 中豁免 ABFS；在 `declineReason` 中新增 `NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)` 校验 |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/CometDeltaNativeScan.scala` | 修改 | +12 / -11 | 合并额外对象存储配置（DV / 表根目录）时过滤掉 ABFS URI，避免覆盖或重复解析已由 `extractScanObjectStoreOptions` 确定的 ABFS 全局配置 |
| `native/core/src/execution/planner/delta_spark_scan.rs` | 修改 | +5 / -4 | 更新 `ObjectStoreAuthority` 的文档注释，使之与更新后的 JVM 侧准入不变量保持一致 |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/CometDeltaAbfsSuite.scala` | 新增 | +102 / -0 | 新增端到端规划测试套件，使用 `FakeAbfsFileSystem` 验证单 container Delta 表、带 DV 的表以及不支持的 `Custom` auth 回退行为 |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/DeltaScanContribSuite.scala` | 修改 | +48 / -21 | 更新原有 `userInfoBearingAuthorityReason` 单元测试并新增 `abfsStoreReason` 边界场景测试 |

##### 3. 解决方案与实现细节

###### 3.1 抽取可复用的 ABFS 单 Store 校验（`NativeConfig.scala`）

原先 `NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris)` 内部直接内联了一段遍历循环，用于检查 URI 集合是否混合了 ABFS 与其他文件系统，或者包含多个不同的 ABFS container / account。

改动后：
- 将 `isAbfs(uri: URI)` 的可见性从 `private` 提升为 `private[comet]`，以便 `contrib/delta-spark` 模块复用对 `abfs` / `abfss`（大小写不敏感）的判断。
- 将校验循环抽取为独立方法 `private[comet] def abfsStoreReason(uris: Iterable[URI]): Option[String]`：
  - 空集合直接返回 `None`。
  - 以首个 URI 的 `isAbfs(first)` 为基准，遍历其余 URI：
    - 若 `isAbfs(uri) != firstIsAbfs`，返回错误原因：`"Native scan does not support a scan that mixes ABFS and other file systems (${first.getScheme} and ${uri.getScheme})"`。
    - 若均为 ABFS 但原始 authority/container/account 不一致（保留 `displayAuthority` 比较逻辑；当 `displayAuthority` 相同但原始 userinfo 不同（例如含密码段）时标注 `"with different user info"`），返回错误原因：`"Native scan does not support ABFS files from more than one container or account ($stores)"`。
  - 全部通过则返回 `None`。
- `extractScanObjectStoreOptions` 先调用 `abfsStoreReason(uris).foreach(reason => return Left(reason))`，校验通过后若 `isAbfs(first)` 为真，再走 `AbfsAuthResolver.resolve(hadoopConf, first)` 和 `AbfsAuthResolver.nativeFallbackReason(first, outcome)` 生成 `schemeListOptions(hadoopConf) ++ AbfsAuthResolver.toOptions(outcome)`。

###### 3.2 放行单 Container ABFS，拦截跨 Container 与非 ABFS Userinfo（`DeltaScanSupport.scala`）

1. **`userInfoBearingAuthorityReason(uris: Seq[URI])`**：
   - **改动前**：`uris.filter(uri => uriUserInfo(uri).nonEmpty)` 拒绝所有含 `userinfo` 的 URI。
   - **改动后**：`uris.filter(uri => !NativeConfig.isAbfs(uri) && uriUserInfo(uri).nonEmpty)`。ABFS 因 Native 保留 container 在 store key 中而获得豁免；非 ABFS 协议（如 `s3a://user@bucket`、`gs://user@bucket`、`wasbs://container@account...`）仍被拒绝，提示信息更新为 `"userinfo outside ABFS"`。
2. **`declineReason` 检查顺序**：
   - 第一步：`userInfoBearingAuthorityReason(dataFileUris ++ dvUris)`，过滤所有非 ABFS 的 `userinfo` 路径。
   - 第二步（新增）：`NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)`。**关键点在于将 `rootUris` 一并纳入校验**：因为相对路径的 Deletion Vector 是在表根目录（table root）下解析的，且 ABFS 认证配置是通过全局 key（`fs.azure.*`、`comet.azure.*`）下发给 Native 的，因此数据文件、DV 文件和表根目录三者必须全部位于同一个 ABFS container 和存储账号下。
   - 第三步：`multiStoreReason(dataFileUris)`。

###### 3.3 避免重复合并 ABFS 对象存储配置（`CometDeltaNativeScan.scala`）

在 `CometDeltaNativeScan` 构建 protobuf `commonBuilder` 时：
- 首先通过 `NativeConfig.extractScanObjectStoreOptions(hadoopConf, dataFileUris)` 解析主扫描路径的对象存储选项（若为 ABFS，则此处已完成认证解析并生成全局配置）。
- 随后原本会无条件对 `storeUris(dvDescriptors, tableRootPath, firstFileUri)` 调用 `mergedObjectStoreOptions(hadoopConf, ...)` 并 `putAllObjectStoreOptions`。
- **改动后**：先过滤掉 ABFS URI：
  ```scala
  val extraUris =
    storeUris(dvDescriptors, tableRootPath, firstFileUri).filterNot(NativeConfig.isAbfs)
  if (extraUris.nonEmpty) {
    commonBuilder.putAllObjectStoreOptions(
      mergedObjectStoreOptions(hadoopConf, extraUris).asJava)
  }
  ```
  因为 `declineReason` 已保证整个扫描的所有 URI 同属一个 ABFS container，该 container 的选项已由 `extractScanObjectStoreOptions` 完整提取，跳过 ABFS 可避免通过 `mergedObjectStoreOptions` 走普通路径重复提取或覆盖 `AbfsAuthResolver` 生成的标记与配置。

###### 3.4 同步 Native 侧文档注释（`delta_spark_scan.rs`）

`native/core/src/execution/planner/delta_spark_scan.rs` 中 `type ObjectStoreAuthority = (String, String, String, Option<u16>)` 的注释同步更新，说明 JVM 侧在 `multiStoreReason` 之前已分别通过 `userInfoBearingAuthorityReason`（非 ABFS）和 `NativeConfig.abfsStoreReason`（ABFS 原始 authority 精确匹配）把关，从而保证 JVM 侧的优雅回退（decline）始终先于 Native 侧的报错（error）触发。

##### 4. 遇到的问题、权衡与演进过程

- **为什么不能仅在 `userInfoBearingAuthorityReason` 中简单豁免 ABFS？**
  仅仅豁免 ABFS 会导致两种遗漏：（1）Delta 表的 `dataFileUris` 和 `dvUris` / `rootUris` 分属不同 container 或不同存储账号（例如浅克隆 shallow clone 场景），而 `extractScanObjectStoreOptions` 只接收 `dataFileUris`，看不到 `dvUris` 和 `rootUris`；（2）`CometDeltaNativeScan` 后续合并 `storeUris(dvDescriptors, tableRootPath, firstFileUri)` 时会对 ABFS URI 再次调用 `mergedObjectStoreOptions`，破坏 `AbfsAuthResolver` 解析出的全局 Azure 选项。本改动通过将 `abfsStoreReason` 抽取到 `NativeConfig` 并在 `DeltaScanSupport.declineReason` 中覆盖 `dataFileUris ++ dvUris ++ rootUris`，同时在 `CometDeltaNativeScan` 中过滤 `extraUris`，完整闭合了这两处缺口。
- **为什么只放行单 container 而不支持多 container ABFS？**
  Azure 配置在 Comet/Hadoop 中不是按账号/container 隔离前缀的（WASB 拷贝 `fs.azure.*`，ABFS 转发 `comet.azure.*` 标记及全局 `fs.azure.*` 键），单次扫描只能安全携带一套 ABFS 认证上下文。因此将范围限制在“数据文件、DV 与表根目录同属一个 container 和账号”是最稳妥、无歧义的边界。
- **离线测试权衡**：
  由于 CI 无法连接真实 Azure 存储，新增的 `CometDeltaAbfsSuite` 使用 `FakeAbfsFileSystem` 配合测试 classpath 上的 `hadoop-azure` 离线解析 SharedKey / Custom auth，并仅执行到 `df.queryExecution.executedPlan` 验证扫描被 Native 接管（不真正触发向 Azure 发请求的 Native 执行），在自定义认证回退用例中则完整验证了 Spark 执行结果和回退原因。

##### 5. Review 评论与社区讨论

- 当前分支 `delta-abfs-single-container` 处于本地已准备状态，尚未向上游 `apache/datafusion-comet` 提交 PR，暂无社区 Review 评论。

##### 6. 测试覆盖与性能验证

###### 新增测试：`CometDeltaAbfsSuite.scala`
基于 `CometDeltaTestBase`，配置 `spark.hadoop.fs.abfss.impl = FakeAbfsFileSystem` 及 `fs.azure.account.key.accta.dfs.core.windows.net = a2V5LWE=`：
1. **`native Delta scan claims a table in one ABFS container`**：在单 container 路径 `abfss://data@accta.dfs.core.windows.net/...` 上规划普通 Delta 表扫描，断言 `deltaNativeScans(df).size == 1` 且 `ExtendedExplainInfo` 中不含 `"userinfo"` 或 `"ABFS"` 回退原因。
2. **`native Delta scan claims a table with deletion vectors in one ABFS container`**：开启 `delta.enableDeletionVectors=true` 并执行 `DELETE` 生成 Deletion Vector，验证同一 container 下带 DV 的 Delta 表同样被原生扫描接管，无 `"userinfo"` / `"ABFS"` 回退原因。
3. **`native Delta scan with a Custom ABFS auth type falls back to Spark`**：配置 `fs.azure.account.auth.type.accta.dfs.core.windows.net = Custom`，通过 `checkSparkAnswerAndFallbackReason(df, "auth type Custom")` 验证正确回退到 Spark 且 `deltaNativeScans(df).isEmpty`。

###### 更新与新增单元测试：`DeltaScanContribSuite.scala`
1. 更新既有 `multiStoreReason` 同 container 用例：断言 `DeltaScanSupport.userInfoBearingAuthorityReason(sameContainer).isEmpty`。
2. **`userInfoBearingAuthorityReason passes ABFS paths, whose userinfo is the container`**：验证 `abfss`、`abfs`、`ABFSS` 三种大小写 scheme 均通过检查。
3. **`userInfoBearingAuthorityReason still declines userinfo outside ABFS`**：验证 `s3a://user@bucket/...`、`gs://user@bucket/...`、`wasbs://container@account.blob.core.windows.net/...` 仍被拒绝，报错包含 `"userinfo outside ABFS"` 且不误报同批次中的合法 `abfss://data@...`。
4. **`abfsStoreReason passes data files, deletion vectors and table root in one container`**：验证数据文件、DV 和表根目录在同一 container 时返回 `None`。
5. **`abfsStoreReason declines a deletion vector or table root in another container, or beside another scheme`**：覆盖 4 种非法组合——跨 container 的 DV、跨 container 的表根目录、跨 storage account 的表根目录（均匹配 `"more than one container or account"`），以及表根目录在 `s3a://` 上（匹配 `"mixes ABFS and other file systems"`）。

---

#### English Report

##### 1. Background & Problem Statement

In Azure Data Lake Storage Gen2 (ADLS Gen2), paths use `abfs://` or `abfss://` URIs formatted as:

```text
abfss://<container>@<account>.dfs.core.windows.net/<path>
```

Under RFC 3986 URI syntax, `<container>` sits in the `userinfo` component of the URI authority.

Previously, `DeltaScanSupport.userInfoBearingAuthorityReason` in `contrib/delta-spark` rejected *all* URIs carrying `userinfo` in their authority. This blanket rejection existed because outside ABFS, the native object-store cache, `ObjectStoreUrl`, and DataFusion's object-store registry key strictly on `(scheme, host, port)` and drop `userinfo`, causing two authorities differing only in `userinfo` to collide onto one store handle.

However, this also blocked the standard single-container ADLS Gen2 Delta table layout, even though:
1. For ABFS, the native layer retains the container in its store key.
2. `NativeConfig.extractScanObjectStoreOptions` already resolves ABFS authentication for a single container and storage account via `AbfsAuthResolver.resolve` and `AbfsAuthResolver.nativeFallbackReason`.

This change enables native Delta scans on single-container ADLS Gen2 tables while continuing to decline multi-container/multi-account ABFS scans, mixed-filesystem scans, and any non-ABFS URI carrying `userinfo`.

##### 2. Overview of Key Changes

| File Path | Change Type | Diff Stats | Summary |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/objectstore/NativeConfig.scala` | Modified | +26 / -10 | Extracted `private[comet] def abfsStoreReason`, widened `isAbfs` to `private[comet]`, and reused `abfsStoreReason` in `extractScanObjectStoreOptions` |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/DeltaScanSupport.scala` | Modified | +22 / -13 | Exempted ABFS in `userInfoBearingAuthorityReason`; added `NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)` gate in `declineReason` |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/CometDeltaNativeScan.scala` | Modified | +12 / -11 | Filtered out ABFS URIs before calling `mergedObjectStoreOptions` on extra store URIs (DVs and table root) |
| `native/core/src/execution/planner/delta_spark_scan.rs` | Modified | +5 / -4 | Updated `ObjectStoreAuthority` doc comment to reflect the new JVM-side ABFS invariant |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/CometDeltaAbfsSuite.scala` | Added | +102 / -0 | Added planning test suite using `FakeAbfsFileSystem` for single-container tables, tables with deletion vectors, and `Custom` ABFS auth fallback |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/DeltaScanContribSuite.scala` | Modified | +48 / -21 | Updated existing userinfo tests and added unit tests for `userInfoBearingAuthorityReason` and `abfsStoreReason` |

##### 3. Solution Design & Implementation Details

###### 3.1 Reusable ABFS Single-Store Validation (`NativeConfig.scala`)

The ABFS consistency check previously inlined inside `NativeConfig.extractScanObjectStoreOptions` is extracted into `private[comet] def abfsStoreReason(uris: Iterable[URI]): Option[String]`, and `isAbfs(uri: URI)` is widened from `private` to `private[comet]`:
- Returns `None` for empty inputs.
- Compares every subsequent URI against the first URI:
  - Rejects mixed filesystems (`isAbfs(uri) != firstIsAbfs`) with `"Native scan does not support a scan that mixes ABFS and other file systems (...)"`.
  - Rejects ABFS URIs whose container or storage account differs (checking raw userinfo/authority via `displayAuthority`, accounting for Hadoop treating the entire userinfo including password as the container) with `"Native scan does not support ABFS files from more than one container or account (...)"`.
- `extractScanObjectStoreOptions` now calls `abfsStoreReason(uris)` first, and if `isAbfs(first)` holds, resolves credentials via `AbfsAuthResolver.resolve(hadoopConf, first)` and `AbfsAuthResolver.nativeFallbackReason(first, outcome)`.

###### 3.2 Gating in `DeltaScanSupport.scala`

1. **`userInfoBearingAuthorityReason`**: Updated filter from `uri => uriUserInfo(uri).nonEmpty` to `uri => !NativeConfig.isAbfs(uri) && uriUserInfo(uri).nonEmpty`, and updated the decline message to specify `"userinfo outside ABFS"`.
2. **`declineReason` ordering**:
   - Runs `userInfoBearingAuthorityReason(dataFileUris ++ dvUris)` first.
   - Immediately runs `NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)` before `multiStoreReason(dataFileUris)`. Including `rootUris` is essential because relative deletion vectors resolve against the table root, and ABFS credentials are forwarded under global keys (`fs.azure.*`, `comet.azure.*`) for a single container/account.

###### 3.3 Skipping Redundant ABFS Option Merging (`CometDeltaNativeScan.scala`)

After `extractScanObjectStoreOptions(hadoopConf, dataFileUris)` populates the primary store options, `CometDeltaNativeScan` previously merged options from `storeUris(dvDescriptors, tableRootPath, firstFileUri)` unconditionally. It now filters out ABFS URIs (`filterNot(NativeConfig.isAbfs)`) and only calls `mergedObjectStoreOptions` when `extraUris.nonEmpty`. Because `declineReason` guarantees that data files, DVs, and table root share one ABFS container, all required Azure options are already resolved and must not be overwritten.

###### 3.4 Native Documentation Alignment (`delta_spark_scan.rs`)

Updated the doc comment on `type ObjectStoreAuthority = (String, String, String, Option<u16>)` to note that before `multiStoreReason`, the JVM side declines non-ABFS userinfo-bearing URIs (`userInfoBearingAuthorityReason`) and ABFS scans whose raw authorities differ (`NativeConfig.abfsStoreReason`), preserving the invariant that the JVM decline gate fires before the native error check.

##### 4. Challenges, Trade-offs & Evolution

- **Covering all three URI sources (`dataFileUris`, `dvUris`, `rootUris`)**: Exempting ABFS in `userInfoBearingAuthorityReason` alone would have missed shallow-clone or cross-container setups where data files sit in one container while DVs or the table root sit in another, because `extractScanObjectStoreOptions` only inspects `dataFileUris`. Sharing `NativeConfig.abfsStoreReason` across both `DeltaScanSupport` (over all three URI sets) and `NativeConfig` closes that gap cleanly.
- **Global Azure option keys**: Unlike S3/GCS options that are scoped by scheme prefix and idempotent to merge, Azure options are forwarded under global `fs.azure.*` and `comet.azure.*` keys. Restricting native Delta ABFS scans to a single container and account avoids any credential cross-contamination while unblocking the vast majority of ADLS Gen2 Delta workloads.
- **Offline testability**: `CometDeltaAbfsSuite` uses `FakeAbfsFileSystem` and offline `hadoop-azure` auth resolution, verifying physical planning (`df.queryExecution.executedPlan`) for claimed scans without issuing network requests to Azure, while running full query verification for the `Custom` auth fallback case.

##### 5. Reviewer Comments & Discussion

- This branch (`delta-abfs-single-container`) is prepared locally and has not yet been submitted as an upstream PR to `apache/datafusion-comet`, so there are no upstream review comments yet.

##### 6. Test Coverage & Verification

###### New Test Suite: `CometDeltaAbfsSuite.scala`
Extends `CometDeltaTestBase` with `spark.hadoop.fs.abfss.impl = FakeAbfsFileSystem` and SharedKey config `fs.azure.account.key.accta.dfs.core.windows.net`:
1. **`native Delta scan claims a table in one ABFS container`**: Plans a Delta scan on `abfss://data@accta.dfs.core.windows.net/...`, asserting `deltaNativeScans(df).size == 1` and no `"userinfo"` or `"ABFS"` fallback reasons in `ExtendedExplainInfo`.
2. **`native Delta scan claims a table with deletion vectors in one ABFS container`**: Enables `delta.enableDeletionVectors = true`, deletes rows to materialize a DV in the same container, and asserts the scan is claimed natively without `"userinfo"` or `"ABFS"` fallback reasons.
3. **`native Delta scan with a Custom ABFS auth type falls back to Spark`**: Sets `fs.azure.account.auth.type.accta.dfs.core.windows.net = Custom` and verifies via `checkSparkAnswerAndFallbackReason(df, "auth type Custom")` and `deltaNativeScans(df).isEmpty`.

###### Updated & Added Unit Tests: `DeltaScanContribSuite.scala`
1. Updated the same-container `multiStoreReason` test to assert `DeltaScanSupport.userInfoBearingAuthorityReason(sameContainer).isEmpty`.
2. **`userInfoBearingAuthorityReason passes ABFS paths, whose userinfo is the container`**: Checks `abfss`, `abfs`, and `ABFSS`.
3. **`userInfoBearingAuthorityReason still declines userinfo outside ABFS`**: Checks `s3a://user@bucket/...`, `gs://user@bucket/...`, and `wasbs://container@account.blob.core.windows.net/...` paired with an `abfss://` URI, verifying `"userinfo outside ABFS"` is reported and the valid `abfss://` container is not flagged.
4. **`abfsStoreReason passes data files, deletion vectors and table root in one container`**: Verifies all three URI kinds in one container return `None`.
5. **`abfsStoreReason declines a deletion vector or table root in another container, or beside another scheme`**: Tests 4 invalid shapes—DV in another container, table root in another container, table root on another storage account (expecting `"more than one container or account"`), and table root on `s3a` (expecting `"mixes ABFS and other file systems"`).

---

### 14. Comet Draft — Report Split Classloader Instead of Version Mismatch on NoClassDefFoundError

> Source file: [`comet-draft-delta-classloader-warning.md`](./comet-draft-delta-classloader-warning.md)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `delta-classloader-warning` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | None |
| **Commits** | 1 commit: `b1c2b7a47d5148651e124a7b53451a2c1d8825ef` — `fix(delta): report split classloader instead of version mismatch on NoClassDefFoundError` |
| **Changed Files & Diff Stats** | 4 files changed, 89 insertions(+), 10 deletions(-) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

在 Spark 中使用 Comet 的实验性原生 Delta 扫描（`comet-contrib-delta-spark`）时，一种非常常见的误配置是：
- 将 `comet-spark` 和 `comet-contrib-delta-spark` 放在 `spark.driver.extraClassPath` / `spark.executor.extraClassPath`（由系统/父 ClassLoader 加载）；
- 同时通过 `--packages` 或 `--jars` 添加 `delta-spark`（由 Spark 的子 ClassLoader 加载）。

由于 Java ClassLoader 的双亲委派与单向可见性，加载了 Comet 和 contrib jar 的父 ClassLoader **无法看到**子 ClassLoader 中加载的 `delta-spark` 类（例如 `org/apache/spark/sql/delta/DeltaParquetFileFormat`）。

在运行时，这会在两个位置抛出异常：
1. **`ContribServices`**：通过 `ServiceLoader` 加载 contrib provider 时抛出 `NoClassDefFoundError`。
2. **`CometScanContrib.offer`**：调用 contrib scan handler 的 `tryTransformV1` / `tryTransformV2` 钩子时抛出 `NoClassDefFoundError`（类链接失败）或 `ClassNotFoundException`（反射查找失败）。

**改动前的问题**：
- `ContribServices` 将 `NoClassDefFoundError` 归入通用的 `case e: LinkageError` 分支，直接提示 contrib jar 版本不匹配（version-skewed jar）。
- `CometScanContrib.offer` 中，`NoClassDefFoundError` 落入 `case e: LinkageError`（同样误报“built against a different version”），而 `ClassNotFoundException` 属于 `NonFatal`，落入泛化的 `case NonFatal(e)` 分支，既没有指明缺失的类名，也没有提示 Split ClassLoader 这一根因。
- 用户文档 `docs/source/user-guide/latest/delta.md` 仅说明需要把 `comet-contrib-delta-spark` 和 `delta-spark` 放到 classpath 上，未强调二者必须与 `comet-spark` 处于同一个 ClassLoader。

用户在遇到原生 Delta 扫描静默回退时，看到“版本不匹配”的误导性日志，很难定位真正的部署配置问题。

##### 2. 核心改动总览

| 文件路径 | 变更类型 | 变更行数 | 核心职责 |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/ContribServices.scala` | 修改 | +10 / -3 | 在 `LinkageError` 分支前新增 `case e: NoClassDefFoundError`，输出缺失类名并提示 Split ClassLoader 或版本不匹配 |
| `spark/src/main/scala/org/apache/comet/rules/CometScanContrib.scala` | 修改 | +11 / -1 | 在 `offer` 中优先捕获 `NoClassDefFoundError` 与 `ClassNotFoundException`，输出缺失类名与 `--packages`/`--jars` vs `extraClassPath` 提示 |
| `docs/source/user-guide/latest/delta.md` | 修改 | +9 / -3 | 明确文档要求三个 jar 必须位于同一 ClassLoader，并给出 `extraClassPath` 示例与 `--packages`/`--jars` 避坑说明 |
| `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` | 修改 | +59 / -3 | 更新现有日志断言并新增 `MissingClassScanContrib` / `ClassNotFoundScanContrib` 单元测试覆盖 V1/V2 钩子 |

##### 3. 解决方案与实现细节

###### 3.1 `ContribServices.scala` 中的 `NoClassDefFoundError` 细分处理

在 `ServiceLoader` 加载 provider 的异常处理中，在 `case e: LinkageError` 之前插入专用分支：
```scala
case e: NoClassDefFoundError =>
  val missing = Option(e.getMessage).filter(_.nonEmpty).getOrElse("<unknown>")
  logWarning(
    s"Skipping a ${service.getSimpleName} provider that failed with " +
      s"${e.getClass.getName} ($missing); the remaining providers are unaffected. " +
      "The class is not visible from the classloader that loaded Comet (for example " +
      "when a dependency is supplied via --packages or --jars while Comet is on " +
      "extraClassPath), or the contrib jar was built against a different Comet or Spark " +
      "version.",
    e)
```
关键细节：
- 安全提取缺失类名 `Option(e.getMessage).filter(_.nonEmpty).getOrElse("<unknown>")`，避免 `null` 或空消息。
- 既保留对 `ServiceLoader` 场景下“版本不匹配导致父类/接口缺失”的说明，又将最常见的 Split ClassLoader（`--packages`/`--jars` 与 `extraClassPath` 混用）放在首位提示。
- 依然保持隔离语义：仅跳过当前失败的 provider，其余 provider 和正常查询不受影响。

###### 3.2 `CometScanContrib.scala` 中 `offer` 的异常捕获顺序调整

在 `CometScanContrib.offer(contrib: CometScanContrib): Option[SparkPlan]` 中，新增捕获分支并**置于 `case NonFatal(e)` 和 `case e: LinkageError` 之前**：
```scala
case e @ (_: NoClassDefFoundError | _: ClassNotFoundException) =>
  val missing = Option(e.getMessage).filter(_.nonEmpty).getOrElse("<unknown>")
  logWarning(
    s"Contrib scan handler ${contrib.getClass.getName} failed with " +
      s"${e.getClass.getName} ($missing): the class is not visible from the " +
      "classloader that loaded Comet (this commonly happens when a dependency is " +
      "supplied via --packages or --jars while Comet is on extraClassPath); declining " +
      "it and continuing with Comet's built-in handling",
    e)
  None
```
- **捕获顺序至关重要**：
  - `ClassNotFoundException` 是 `Exception` 子类，会被 `NonFatal(e)` 匹配，必须放在 `NonFatal(e)` 之前；
  - `NoClassDefFoundError` 是 `LinkageError` 子类，必须放在 `LinkageError` 之前。
- 其他真正的二进制不兼容错误（如 `NoSuchMethodError`、`AbstractMethodError`）仍落入 `case e: LinkageError` 分支，继续报告“built against a different version”。原注释中的 `NoClassDefFoundError` 相应更新为 `AbstractMethodError`。

###### 3.3 用户文档更新（`docs/source/user-guide/latest/delta.md`）

更新启用原生 Delta 扫描的第 1 条前提条件：
- 明确要求 `comet-contrib-delta-spark` 必须与 `comet-spark` 和 `delta-spark` 位于**同一个 ClassLoader** 上（例如三者全部配置在 `spark.driver.extraClassPath` 和 `spark.executor.extraClassPath`）。
- 明确说明若将 `comet-spark` 与 contrib jar 放在 `extraClassPath` 而通过 `--packages` 或 `--jars` 引入 `delta-spark`，Delta 会被加载到子 ClassLoader 中，导致 Comet 不可见并以 `NoClassDefFoundError` 回退。

##### 4. 遇到的问题、权衡与演进过程

- **为什么在 `ContribServices` 中仍保留“或版本不匹配”的措辞，而在 `CometScanContrib.offer` 中不提版本不匹配？**
  - 在 `ServiceLoader` 加载 provider 类本身时，若 contrib jar 针对旧版/新版 Comet 或 Spark 编译且父接口被重命名或移除，确实会抛出 `NoClassDefFoundError`，因此 `ContribServices` 同时列出 Split ClassLoader 与版本不匹配两种可能。
  - 在 `CometScanContrib.offer` 阶段，provider 本身已经成功加载并实现了 `CometScanContrib` 接口，此时在检查扫描计划时触发 `NoClassDefFoundError` 或 `ClassNotFoundException`，几乎总是因为外部依赖（如 `delta-spark`）位于子 ClassLoader 中不可见；若继续提示“built against a different version”，反而会误导用户去重新编译 contrib jar。
- **兼容性与容错边界**：
  本改动完全不改变回退控制流——出现异常时仍然返回 `None` 并让后续 contrib handler 或 Comet 内置扫描接管，不会导致查询失败，也不吞掉 `OutOfMemoryError` / `StackOverflowError` 等致命 JVM 错误。

##### 5. Review 评论与社区讨论

- 当前分支 `delta-classloader-warning` 为本地已准备的草稿分支，尚未提交上游 PR，暂无社区 Review 评论。

##### 6. 测试覆盖与性能验证

所有测试均在 `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` 中完成（通过自定义 Log4j2 appender `withCapturedLogEvents` 精确校验日志内容）：

1. **更新 `ContribServices` 既有测试**：验证加载缺失父接口的 provider 时，捕获到的告警同时包含 `NoClassDefFoundError`、缺失类名 `"org/apache/comet/rules/MissingContribInterface"` 以及 `"classloader"`。
2. **加强 `VersionSkewedScanContrib` 既有测试**：针对抛出 `NoSuchMethodError` 的场景，额外断言日志包含 `"built against a different version"`，确认真正的二进制版本不匹配告警未受回归影响。
3. **新增测试：`NoClassDefFoundError and ClassNotFoundException log a classloader warning naming the missing class instead of claiming a version mismatch`**：
   - 新增测试桩 `MissingClassScanContrib(missingClass)`（V1/V2 均抛出 `NoClassDefFoundError`）和 `ClassNotFoundScanContrib(missingClass)`（V1/V2 均抛出 `ClassNotFoundException`），以 `"org/apache/spark/sql/delta/DeltaParquetFileFormat"` 作为缺失类名。
   - 验证在 `Seq(contrib, new ClaimingScanContrib)` 链中，`offerV1` 和 `offerV2` 均能跳过异常 handler 并由 `ClaimingScanContrib` 成功接管（返回 `ClaimedByV1` / `ClaimedByV2`）。
   - 验证两种异常在 V1/V2 共产生 2 条告警，每条均包含：contrib 类名、异常类名、缺失类名、`"classloader"`、`" --packages"`，且**不包含** `"built against a different version"`。

---

#### English Report

##### 1. Background & Problem Statement

When deploying Comet's experimental native Delta scan (`comet-contrib-delta-spark`), a common classpath pitfall occurs when users place `comet-spark` and `comet-contrib-delta-spark` on `spark.driver.extraClassPath` / `spark.executor.extraClassPath` while supplying `delta-spark` via `--packages` or `--jars`. Spark loads `--packages`/`--jars` in a child classloader that is invisible to the parent classloader that loaded Comet.

At runtime, this causes `NoClassDefFoundError` (during class linking) or `ClassNotFoundException` (during reflective lookup) when referencing Delta classes such as `org/apache/spark/sql/delta/DeltaParquetFileFormat`:
1. In `ContribServices`, `NoClassDefFoundError` fell into the generic `LinkageError` handler, logging a misleading version-mismatch warning.
2. In `CometScanContrib.offer`, `NoClassDefFoundError` likewise fell into `LinkageError` (claiming the jar was "built against a different version"), while `ClassNotFoundException` fell into `NonFatal` with a generic error message that neither named the missing class nor pointed to the split classloader.
3. `docs/source/user-guide/latest/delta.md` only mentioned putting the contrib jar on the classpath alongside `delta-spark`, without warning about classloader isolation.

##### 2. Overview of Key Changes

| File Path | Change Type | Diff Stats | Summary |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/ContribServices.scala` | Modified | +10 / -3 | Added dedicated `NoClassDefFoundError` case before `LinkageError`, naming the missing class and explaining split classloader / version skew |
| `spark/src/main/scala/org/apache/comet/rules/CometScanContrib.scala` | Modified | +11 / -1 | Added dedicated `NoClassDefFoundError | ClassNotFoundException` case before `NonFatal` and `LinkageError` in `offer` |
| `docs/source/user-guide/latest/delta.md` | Modified | +9 / -3 | Documented the same-classloader requirement (`extraClassPath`) and warned against mixing `extraClassPath` with `--packages`/`--jars` |
| `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` | Modified | +59 / -3 | Updated existing log assertions and added `MissingClassScanContrib` / `ClassNotFoundScanContrib` tests covering both V1 and V2 hooks |

##### 3. Solution Design & Implementation Details

###### 3.1 `ContribServices.scala`

Added a `case e: NoClassDefFoundError =>` handler ahead of `case e: LinkageError =>`:
- Extracts `val missing = Option(e.getMessage).filter(_.nonEmpty).getOrElse("<unknown>")`.
- Logs a warning naming the service (`${service.getSimpleName}`), error class, and missing class, explaining that the class is not visible from Comet's classloader (e.g., dependency via `--packages`/`--jars` while Comet is on `extraClassPath`), or the contrib jar was built against a different Comet/Spark version.
- Continues skipping only the failing provider so other providers and scans remain unaffected.

###### 3.2 `CometScanContrib.scala`

In `CometScanContrib.offer(contrib: CometScanContrib): Option[SparkPlan]`, added a dedicated catch arm **before both `NonFatal(e)` and `LinkageError`**:
- Matches `case e @ (_: NoClassDefFoundError | _: ClassNotFoundException) =>`.
- Ordering is critical because `ClassNotFoundException` matches `NonFatal` and `NoClassDefFoundError` is a subclass of `LinkageError`.
- Logs a warning naming the contrib handler class, exception class, and missing class, explicitly pointing out the `--packages`/`--jars` vs. `extraClassPath` split-classloader scenario, and returns `None` so Comet falls through to subsequent contribs or built-in handling.
- Updated the `LinkageError` comment to cite `NoSuchMethodError`, `AbstractMethodError`, or sibling linkage errors for true version-skewed contrib jars.

###### 3.3 Documentation (`docs/source/user-guide/latest/delta.md`)

Updated requirement #1 to state that `comet-contrib-delta-spark`, `comet-spark`, and `delta-spark` must be on the **same classloader** (for example, all three on `spark.driver.extraClassPath` and `spark.executor.extraClassPath`), and explicitly noted that adding `delta-spark` via `--packages` or `--jars` loads it in a child classloader that Comet cannot see, causing fallback with `NoClassDefFoundError`.

##### 4. Challenges, Trade-offs & Evolution

- **Distinguishing provider loading vs. scan-time invocation**: At `ServiceLoader` load time (`ContribServices`), a `NoClassDefFoundError` can legitimately stem from either a split classloader or a missing superclass/interface due to Comet/Spark version skew, so both causes are mentioned. Once a `CometScanContrib` provider is already instantiated and running `tryTransformV1`/`tryTransformV2`, a `NoClassDefFoundError` or `ClassNotFoundException` for a third-party class (like Delta) almost certainly indicates a split classloader; suppressing the misleading `"built against a different version"` claim prevents users from wasting time rebuilding jars.
- **Unchanged fault-containment semantics**: Queries never fail because of a misconfigured contrib jar; the failing contrib simply declines (`None`), while fatal JVM errors (`OutOfMemoryError`, `StackOverflowError`) remain uncaught.

##### 5. Reviewer Comments & Discussion

- This branch (`delta-classloader-warning`) is prepared locally and has not yet been submitted as an upstream PR to `apache/datafusion-comet`, so there are no upstream review comments yet.

##### 6. Test Coverage & Verification

All verification lives in `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` using `withCapturedLogEvents`:

1. **Updated `ContribServices` provider-loading test**: Asserts the logged warning includes `NoClassDefFoundError`, `"org/apache/comet/rules/MissingContribInterface"`, and `"classloader"`.
2. **Tightened `VersionSkewedScanContrib` test**: Asserts that `NoSuchMethodError` still logs `"built against a different version"` for both V1 and V2 hooks.
3. **New test: `NoClassDefFoundError and ClassNotFoundException log a classloader warning naming the missing class instead of claiming a version mismatch`**:
   - Introduces test stubs `MissingClassScanContrib` (throws `NoClassDefFoundError`) and `ClassNotFoundScanContrib` (throws `ClassNotFoundException`) with `"org/apache/spark/sql/delta/DeltaParquetFileFormat"`.
   - Verifies both `offerV1` and `offerV2` gracefully decline and allow a trailing `ClaimingScanContrib` to claim the scan (`ClaimedByV1` / `ClaimedByV2`).
   - Asserts both warnings contain the contrib class name, error class name, missing class name, `"classloader"`, and `"--packages"`, and do **not** contain `"built against a different version"`.

---

### 15. Comet Draft (#7074) — Optimize JVM Columnar Shuffle Insert Loop (4 Commits)

> Source file: [`comet-draft-7074-jvm-shuffle-insert-loop.md`](./comet-draft-7074-jvm-shuffle-insert-loop.md)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `jvm-shuffle-insert-loop` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | [apache/datafusion-comet#7074](https://github.com/apache/datafusion-comet/issues/7074) (related: `#5905` Finding J4, `#5198` items 3 & 4, `#7058`, `#7061`, `#7065`, `#7787`) |
| **Commits** | 4 commits (see breakdown below):<br>1. `3e99ec8c2938a34c11d8e5293709327482ff785c` — `perf: compute the partition once per row in the bypass shuffle writer`<br>2. `2be8e5f134e53821ab23c726cdf4d5a685e5e140` — `perf: back RowPartition with primitive arrays to avoid per-row boxing`<br>3. `4958654d0bac2f6b7e6536d1becba19a99936b11` — `perf: remove per-row synchronization in CometDiskBlockWriter`<br>4. `ffec7d73e0c4baebf0017eec01abfc7d519834e8` — `perf: copy UnsafeRow directly into shuffle pages without serializer round trip` |
| **Changed Files & Diff Stats** | 8 files changed across 4 commits (aggregate: ~217 insertions, ~204 deletions across commit history; net diff removes serializer infrastructure and adds direct copy + primitive arrays) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

在上游 Issue [apache/datafusion-comet#7074](https://github.com/apache/datafusion-comet/issues/7074) 中指出，Comet 的 JVM 列式 Shuffle（包括 Bypass 路径的 `CometBypassMergeSortShuffleWriter` / `CometDiskBlockWriter` 和 Sort 路径的 `CometUnsafeShuffleWriter` / `CometShuffleExternalSorter` / `SpillSorter`）在**每行插入循环（per-row insert loop）**中存在 4 类显著且完全可避免的性能开销：

1. **重复计算分区 ID（Bypass 路径）**：
   `CometBypassMergeSortShuffleWriter.write` 对每一条记录调用了两次 `partitioner.getPartition(key)`：
   ```java
   int partition_id = partitioner.getPartition(key);
   partitionWriters[partitioner.getPartition(key)].insertRow((UnsafeRow) record._2(), partition_id);
   ```
2. **每行装箱与拆箱（`RowPartition`）**：
   `RowPartition` 使用 `scala.collection.mutable.ArrayBuffer[Long]` 和 `ArrayBuffer[Int]` 存储行地址与行长度。由于 Scala 的 `ArrayBuffer` 未做 `@specialized` 特化，每次 `addRow(addr, size)` 都会分配 `java.lang.Long` 和 `java.lang.Integer` 对象；在刷出批次传给 JNI 时，`getRowAddresses` / `getRowSizes` 又会调用 `.toArray` 逐个拆箱，且 `reset()` 每次都会重新分配新的 `ArrayBuffer`。
3. **每行加锁（`CometDiskBlockWriter`）**：
   尽管一个 Shuffle Map Task 只有单个任务线程向其所有分区的 `CometDiskBlockWriter` 写入数据，内存压力触发的 spill 回调也完全在同一任务线程内同步执行，但 `CometDiskBlockWriter` 在 `insertRow` 中每行都会获取 `synchronized (CometDiskBlockWriter.this)`，并在构造、`close`、`doSpill`、`doSpilling` 和 `spill` 中分别对 `currentWriters`、`this`、`file` 加锁。
4. **多余的序列化往返与二次内存拷贝（两条路径均存在）**：
   输入记录的值已经是内存中的 `UnsafeRow`，但两条写入路径都通过 `SerializerInstance` -> `SerializationStream` -> `ExposedByteArrayOutputStream`（默认 1 MiB 缓冲区 `serBuffer`）执行 `writeKey` + `writeValue` + `flush`，再将 `serBuffer` 中的字节通过 `Platform.copyMemory` 拷贝到 shuffle 内存页中。更糟的是，在 Bypass 路径中，`ArrowIPCWriter.insertRecord` 写完 `uaoSize` 和序列化后的 4 字节长度前缀后，紧接着在 `rowPartition.addRow(offset + uaoSize + 4, length - 4)` 中又把这 `uaoSize + 4` 字节跳过，完全浪费了 CPU 拷贝和页内存。

##### 2. 核心改动总览

本分支按“小步、独立可度量”的策略拆分为 4 个递进提交：

| 提交 | 修改文件 | 核心改动 |
| :--- | :--- | :--- |
| **Commit 1** (`3e99ec8c`) | `CometBypassMergeSortShuffleWriter.java` (+1/-2) | 复用首次 `partitioner.getPartition(key)` 返回的 `partition_id` 索引 `partitionWriters` |
| **Commit 2** (`2be8e5f1`) | `RowPartition.scala` (+33/-18)<br>`CometDiskBlockWriter.java` (+2/-1)<br>`RowPartitionSuite.scala` (+62, 新增) | 用原始类型 `Array[Long]` / `Array[Int]` + `numRows` 替代 `ArrayBuffer`，消除装箱/拆箱与 `reset()` 重分配；满批时零拷贝返回底层数组 |
| **Commit 3** (`4958654d`) | `CometDiskBlockWriter.java` (+68/-88) | 移除 `insertRow`、`doSpill`、`doSpilling`、`spill`、构造函数和 `close` 中的全部冗余 `synchronized` 锁 |
| **Commit 4** (`ffec7d73`) | `CometShuffleExternalSorter.java` (+25)<br>`SpillSorter.java` (+19)<br>`CometBypassMergeSortShuffleWriter.java` (-4)<br>`CometDiskBlockWriter.java` (+11/-53)<br>`CometUnsafeShuffleWriter.java` (+2/-26)<br>`CometDiskBlockWriterSuite.scala` (-6) | 两条 Shuffle 写入路径全部移除 `SerializerInstance` / `ExposedByteArrayOutputStream`，直接将 `UnsafeRow` 字节拷贝到托管内存页 |

##### 3. 解决方案与实现细节

###### 3.1 Commit 1：消除 Bypass 写入器的重复分区计算
- **文件**：`spark/src/main/java/org/apache/spark/sql/comet/execution/shuffle/CometBypassMergeSortShuffleWriter.java`
- 将 `partitionWriters[partitioner.getPartition(key)].insertRow((UnsafeRow) record._2(), partition_id)` 改为 `partitionWriters[partition_id].insertRow((UnsafeRow) record._2(), partition_id)`，每行减少一次哈希/分区计算。

###### 3.2 Commit 2：原始数组版 `RowPartition` 与零拷贝满批优化
- **文件**：`spark/src/main/scala/org/apache/spark/shuffle/sort/RowPartition.scala`
  - 数据结构替换为：
    ```scala
    private var rowAddresses: Array[Long] = new Array[Long](math.max(0, initialSize))
    private var rowSizes: Array[Int] = new Array[Int](math.max(0, initialSize))
    private var numRows: Int = 0
    ```
  - `addRow(addr: Long, size: Int)`：当 `numRows == rowAddresses.length` 时调用 `grow()`；直接按原始类型写入，零装箱分配。
  - `grow()`：容量倍增并防止溢出：`math.max(1, math.min(capacity.toLong * 2, Int.MaxValue.toLong).toInt)`；若 `capacity == Int.MaxValue` 抛出 `IllegalStateException`。使用 `Arrays.copyOf` 扩容。
  - `getRowAddresses` / `getRowSizes`：**当 `numRows == rowAddresses.length` 时直接返回内部数组本身（零拷贝）**；仅当未写满（例如最后一批或因内存压力提前 spill）时调用 `Arrays.copyOf(..., numRows)` 截断返回。类注释明确约定：返回的数组在下一次 `addRow` 之前有效。
  - `reset()`：仅将 `numRows = 0`，跨批次复用底层数组，避免反复 GC。
- **文件**：`spark/src/main/java/org/apache/spark/sql/comet/execution/shuffle/CometDiskBlockWriter.java`
  - `ArrowIPCWriter` 构造函数中将 `new RowPartition(columnarBatchSize)` 改为：
    ```java
    rowPartition = new RowPartition(Math.min(numElementsForSpillThreshold, columnarBatchSize));
    ```
    这样当正常批次达到刷出阈值（`Math.min(numElementsForSpillThreshold, columnarBatchSize)`）时，`numRows` 恰好等于数组长度，稳定命中 `RowPartition` 的零拷贝快速路径。

###### 3.3 Commit 3：移除 `CometDiskBlockWriter` 中的单线程冗余锁
- **文件**：`spark/src/main/java/org/apache/spark/sql/comet/execution/shuffle/CometDiskBlockWriter.java`
- 经核查，同一 Shuffle Task 下的所有 `CometDiskBlockWriter` 实例及其 `currentWriters` 链表仅由当前 Task 线程访问；当分配页触发 `spill(int required)` 时也是在当前线程栈上同步回调其他 sibling writer 的 `doSpill(true)`。
- 移除的 6 处同步块：
  1. 构造函数中的 `synchronized (currentWriters)`
  2. `doSpill(boolean underMemoryPressure)` 中的 `synchronized (CometDiskBlockWriter.this)`
  3. `insertRow(UnsafeRow row, int partitionId)` 中的每行 `synchronized (CometDiskBlockWriter.this)`
  4. `close()` 中的 `synchronized (currentWriters)`
  5. `ArrowIPCWriter.doSpilling()` 中的 `synchronized (file)`
  6. `ArrowIPCWriter.spill(int required)` 中的 `synchronized (currentWriters)`
- 同时更新 `currentWriters` 字段注释，明确其单任务线程封闭性（thread-confined to the task thread）。

###### 3.4 Commit 4：绕过 Serializer，直接将 `UnsafeRow` 拷贝入 Shuffle 内存页

###### Bypass 路径（`CometBypassMergeSortShuffleWriter` + `CometDiskBlockWriter`）
- **移除字段与依赖**：从 `CometBypassMergeSortShuffleWriter` 和 `CometDiskBlockWriter` 中彻底移除 `SerializerInstance`、`SerializationStream`、`ExposedByteArrayOutputStream`（`serBuffer`）、`DEFAULT_INITIAL_SER_BUFFER_SIZE`、`OBJECT_CLASS_TAG`、`initialized` 标志及 `uaoSize`。
- **直接写入与紧凑页布局**：
  - `CometDiskBlockWriter.insertRow` 直接读取 `final int rowSize = row.getSizeInBytes()`，仅申请 `rowSize` 字节页空间，调用 `activeWriter.insertRecord(row.getBaseObject(), row.getBaseOffset(), rowSize)`。
  - `ArrowIPCWriter.insertRecord` 不再向页中写入 `UnsafeAlignedOffset.putSize` 头部，直接执行 `Platform.copyMemory(recordBase, recordOffset, base, pageCursor, length)`，并将 `rowPartition.addRow(allocator.getOffsetInPage(recordAddress), length)` 直接指向行起始位置。
  - **额外收益**：不仅省去了序列化流和一次 `copyMemory`，每个行记录在内存中还省去了 `uaoSize + 4`（8 或 12 字节）的无效前缀，提升了单页可容纳的行数。

###### Sort 路径（`CometUnsafeShuffleWriter` + `CometShuffleExternalSorter` + `SpillSorter`）
- **移除字段与依赖**：从 `CometUnsafeShuffleWriter` 中移除 `serializer`、`serBuffer`、`serOutputStream`、`OBJECT_CLASS_TAG` 和 `DEFAULT_INITIAL_SER_BUFFER_SIZE`。
- `CometUnsafeShuffleWriter.insertRecordIntoSorter` 简化为直接调用 `sorter.insertUnsafeRow((UnsafeRow) record._2(), partitionId)`。
- **`CometShuffleExternalSorter.insertUnsafeRow(UnsafeRow row, int partitionId)`**：
  - 检查 `activeSpillSorter.numRecords() >= numElementsForSpillThreshold` 并在需要时 `spill()`；
  - 调用 `growPointerArrayIfNecessary()`；
  - 计算精确所需字节数：`final int required = row.getSizeInBytes() + 4 + uaoSize;`；
  - 申请/初始化内存页后委派给 `activeSpillSorter.insertUnsafeRow(row, partitionId)`。
- **`SpillSorter.insertUnsafeRow(UnsafeRow row, int partitionId)`**：
  直接按 Native 读取端期望的二进制布局一次性写入当前页：
  ```java
  final int rowSize = row.getSizeInBytes();
  final Object base = currentPage.getBaseObject();
  final long recordAddress = allocator.encodePageNumberAndOffset(currentPage, pageCursor);
  UnsafeAlignedOffset.putSize(base, pageCursor, rowSize + 4);
  pageCursor += uaoSize;
  Platform.putInt(base, pageCursor, rowSize);
  pageCursor += 4;
  Platform.copyMemory(row.getBaseObject(), row.getBaseOffset(), base, pageCursor, rowSize);
  pageCursor += rowSize;
  inMemSorter.insertRecord(recordAddress, partitionId);
  ```
  同时保留了原有的 `insertRecord(Object, long, int, int)` 方法以保持兼容性。

##### 4. 遇到的问题、权衡与演进过程

- **为什么 Bypass 路径可以省略 `uaoSize + 4` 前缀，而 Sort 路径必须保留？**
  - 在 Bypass 路径（`CometDiskBlockWriter`）中，页内存只会被同一个 `ArrowIPCWriter` 通过 `RowPartition` 记录的 `(offset, length)` 交给 JNI，不需要事后按顺序扫描页内记录，因此无需任何长度前缀。
  - 在 Sort 路径（`SpillSorter`）中，排序后的指针指向记录起始地址，spill 读取和 Native 解码约定每条记录前有 `uaoSize` 总长度 + 4 字节 `UnsafeRow` 长度前缀（与原 `UnsafeRowSerializer` 输出格式一致），因此 `SpillSorter.insertUnsafeRow` 精确写入 `uaoSize` 和 4 字节 `rowSize` 后直接拷贝 `UnsafeRow` 载荷，保证与 Native 端和 spill 读回路径 100% 二进制兼容。
- **关于 `RowPartition` 零拷贝返回的生命周期契约**：
  当 `numRows == rowAddresses.length` 时直接返回内部数组省去了一次数组拷贝，前提是调用方（JNI 转换）必须在下一次 `addRow` 之前消费完毕。在 `CometDiskBlockWriter` 和 `SpillSorter` 中，调用 `getRowAddresses` / `getRowSizes` 后紧接着就是同步的 JNI 调用和 `reset()`，满足该不变量，并已在 Scaladoc 中显式记录。
- **演进拆分的考量**：
  作者在 `#7074` 评论中明确提出按 4 个独立提交推进（并在必要时可将第 3、4 步拆为 follow-up PR），便于针对每个优化点单独使用 `CometColumnarShuffleWriteBenchmark` / JVM Shuffle 微基准进行前后对比和回归定位。

##### 5. Review 评论与社区讨论

- **上游 Issue `#7074` 讨论**：
  - Issue 详细列出了 4 项热点问题（来自 `#5905` Finding J4 与 `#5198` 条目 3、4），并提示注意与 `#7065`（修改 `SpillSorter.writeSortedFileNative`）的 rebase，以及用 `CometColumnarShuffleWriteBenchmark` 或宽表 `repartition(n)` 度量每一步收益。
  - 作者 `warrenzhu25` 在 `#7074` 下留言认领（基于此前 `#7787` 的改动经验），列出了与本分支 4 个提交一一对应的实施计划。
- **PR 状态**：当前分支 `jvm-shuffle-insert-loop` 尚未正式提交上游 PR，暂无 Reviewer 评论。

##### 6. 测试覆盖与性能验证

###### 新增与修改的测试
1. **新增 `spark/src/test/scala/org/apache/spark/shuffle/sort/RowPartitionSuite.scala`**：
   - `returns exactly the rows added, below, at and beyond the initial size`：以 `initialSize = 4`，分别测试写入 3（小于初始容量，走 `Arrays.copyOf`）、4（等于初始容量，走零拷贝快速路径）、9（超过初始容量，触发多次 `grow()`）行时的 `getNumRows`、`getRowAddresses` 和 `getRowSizes`。
   - `grows from an initial size of zero`：验证 `new RowPartition(0)` 初始为空且写入 5 行后能正常从 0 扩容到 1 -> 2 -> 4 -> 8。
   - `reset drops the buffered rows and the partition can be refilled`：验证写入 6 行后 `reset()` 清零计数，再写入新数据 `[10, 11]` 时返回精确的新数据且不残留旧元素。
2. **更新 `spark/src/test/scala/org/apache/spark/sql/comet/execution/shuffle/CometDiskBlockWriterSuite.scala`**：
   - 更新全部 5 处 `new CometDiskBlockWriter(...)` 构造调用，移除已删除的 `SerializerInstance` 参数，验证无序列化器直拷路径下所有既有的多线程/多任务隔离、内存压力 spill 与页增长测试。

###### 性能验证说明
- 4 个提交均严格隔离，分别消除了：重复 `getPartition` 计算、每行 `Long`/`Int` 装箱与 `ArrayBuffer` 重分配、每行 `synchronized` 锁开销、以及每行 1 次序列化流 + 1 次 `serBuffer` 拷贝（同时 Bypass 路径每行节省 `uaoSize + 4` 字节页内存）。提交上游 PR 前可按 Issue `#7074` 建议运行 `CometColumnarShuffleWriteBenchmark` 补充各步骤实测数据。

---

#### English Report

##### 1. Background & Problem Statement

Upstream issue [apache/datafusion-comet#7074](https://github.com/apache/datafusion-comet/issues/7074) identifies four sources of avoidable per-row overhead in Comet's JVM columnar shuffle insert loop (across both the bypass writer `CometBypassMergeSortShuffleWriter` / `CometDiskBlockWriter` and the sort-based writer `CometUnsafeShuffleWriter` / `CometShuffleExternalSorter` / `SpillSorter`):

1. **Double partition computation (bypass writer)**: `CometBypassMergeSortShuffleWriter.write` invoked `partitioner.getPartition(key)` twice per record—once to bind `partition_id` and a second time to index `partitionWriters[...]`.
2. **Per-row boxing and unboxing (`RowPartition`)**: `RowPartition` backed row addresses and sizes with `scala.collection.mutable.ArrayBuffer[Long]` and `ArrayBuffer[Int]`. Because `ArrayBuffer` is not specialized, every `addRow` boxed a `java.lang.Long` and `java.lang.Integer`, `getRowAddresses`/`getRowSizes` unboxed every element via `.toArray`, and `reset()` allocated fresh buffers every batch.
3. **Per-row locking (`CometDiskBlockWriter`)**: `CometDiskBlockWriter.insertRow` acquired `synchronized (CometDiskBlockWriter.this)` on every single row (plus additional locks on `currentWriters` and `file` in lifecycle/spill methods), even though all writers and memory-pressure spill callbacks for a task execute strictly on the single task thread.
4. **Serializer round trip and double copy (both writers)**: Every `UnsafeRow` was serialized through `SerializationStream.writeKey`/`writeValue` into a 1 MiB `ExposedByteArrayOutputStream` (`serBuffer`), then copied again via `Platform.copyMemory` into shuffle pages. In the bypass path, `ArrowIPCWriter.insertRecord` also wrote an `uaoSize` header and then immediately skipped `uaoSize + 4` bytes when registering the row in `RowPartition`.

##### 2. Overview of Key Changes

The branch is structured as 4 clean, incremental performance commits:

| Commit | Files Changed | Summary |
| :--- | :--- | :--- |
| **Commit 1** (`3e99ec8c`) | `CometBypassMergeSortShuffleWriter.java` (+1/-2) | Reuse `partition_id` instead of calling `partitioner.getPartition(key)` a second time per row |
| **Commit 2** (`2be8e5f1`) | `RowPartition.scala` (+33/-18)<br>`CometDiskBlockWriter.java` (+2/-1)<br>`RowPartitionSuite.scala` (+62, new) | Replace `ArrayBuffer[Long]`/`ArrayBuffer[Int]` with primitive `Array[Long]`/`Array[Int]` + `numRows`; zero-copy return on full batches; reuse arrays on `reset()` |
| **Commit 3** (`4958654d`) | `CometDiskBlockWriter.java` (+68/-88) | Remove all redundant `synchronized` blocks on `this`, `currentWriters`, and `file` |
| **Commit 4** (`ffec7d73`) | `CometShuffleExternalSorter.java` (+25)<br>`SpillSorter.java` (+19)<br>`CometBypassMergeSortShuffleWriter.java` (-4)<br>`CometDiskBlockWriter.java` (+11/-53)<br>`CometUnsafeShuffleWriter.java` (+2/-26)<br>`CometDiskBlockWriterSuite.scala` (-6) | Remove `SerializerInstance` / `ExposedByteArrayOutputStream` from both shuffle writers and copy `UnsafeRow` bytes directly into managed pages |

##### 3. Solution Design & Implementation Details

###### 3.1 Commit 1: Single Partition Computation (`CometBypassMergeSortShuffleWriter.java`)
- Replaced `partitionWriters[partitioner.getPartition(key)].insertRow(...)` with `partitionWriters[partition_id].insertRow(...)`.

###### 3.2 Commit 2: Primitive-Array `RowPartition` (`RowPartition.scala`, `CometDiskBlockWriter.java`)
- Replaced `ArrayBuffer[Long]` / `ArrayBuffer[Int]` with `Array[Long](math.max(0, initialSize))`, `Array[Int](math.max(0, initialSize))`, and `numRows: Int = 0`.
- `addRow` writes primitives directly and grows via `grow()` (doubling capacity capped at `Int.MaxValue`, throwing `IllegalStateException` if already at `Int.MaxValue`).
- `getRowAddresses` / `getRowSizes` return the backing array directly without copying when `numRows == array.length`, falling back to `Arrays.copyOf(..., numRows)` for partial batches.
- `reset()` sets `numRows = 0` without reallocating.
- In `CometDiskBlockWriter.ArrowIPCWriter`, initialized `new RowPartition(Math.min(numElementsForSpillThreshold, columnarBatchSize))` so full batches match the exact buffer capacity and hit the zero-copy path.

###### 3.3 Commit 3: Lock Removal (`CometDiskBlockWriter.java`)
- Removed all 6 `synchronized` blocks across the constructor (`currentWriters`), `doSpill` (`this`), `insertRow` (`this`), `close` (`currentWriters`), `ArrowIPCWriter.doSpilling` (`file`), and `ArrowIPCWriter.spill` (`currentWriters`).
- Updated the `currentWriters` Javadoc to state that access is confined to the task thread.

###### 3.4 Commit 4: Direct `UnsafeRow` Page Copy (Bypass & Sort Writers)
- **Bypass path (`CometBypassMergeSortShuffleWriter`, `CometDiskBlockWriter`)**:
  - Removed `SerializerInstance`, `SerializationStream`, `ExposedByteArrayOutputStream`, `DEFAULT_INITIAL_SER_BUFFER_SIZE`, `OBJECT_CLASS_TAG`, `initialized`, and `uaoSize`.
  - `CometDiskBlockWriter.insertRow` computes `rowSize = row.getSizeInBytes()`, acquires `rowSize` bytes of page space, and calls `activeWriter.insertRecord(row.getBaseObject(), row.getBaseOffset(), rowSize)`.
  - `ArrowIPCWriter.insertRecord` copies raw `UnsafeRow` bytes directly into `currentPage` and records `rowPartition.addRow(allocator.getOffsetInPage(recordAddress), length)`—eliminating the serializer, the extra copy, and `uaoSize + 4` wasted bytes per row.
- **Sort path (`CometUnsafeShuffleWriter`, `CometShuffleExternalSorter`, `SpillSorter`)**:
  - Removed `serializer`, `serBuffer`, `serOutputStream`, `OBJECT_CLASS_TAG`, and `DEFAULT_INITIAL_SER_BUFFER_SIZE` from `CometUnsafeShuffleWriter`.
  - `CometUnsafeShuffleWriter.insertRecordIntoSorter` delegates directly to `sorter.insertUnsafeRow((UnsafeRow) record._2(), partitionId)`.
  - `CometShuffleExternalSorter.insertUnsafeRow` handles spill-threshold checks, `growPointerArrayIfNecessary()`, and acquires `row.getSizeInBytes() + 4 + uaoSize` bytes before calling `activeSpillSorter.insertUnsafeRow(row, partitionId)`.
  - `SpillSorter.insertUnsafeRow` writes the exact binary layout expected by native directly into `currentPage`: `uaoSize` total length (`rowSize + 4`), 4-byte `rowSize` prefix (`Platform.putInt`), raw `UnsafeRow` bytes (`Platform.copyMemory`), and inserts `(recordAddress, partitionId)` into `inMemSorter`.

##### 4. Challenges, Trade-offs & Evolution

- **Bypass vs. Sort page layout**: Bypass pages are only consumed via `RowPartition`'s explicit `(offset, length)` pairs, so dropping the `uaoSize + 4` prefix is both safe and saves memory per row. Sort pages are read back via record pointers expecting `uaoSize` + 4-byte `rowSize` + raw `UnsafeRow` bytes, so `SpillSorter.insertUnsafeRow` preserves that exact wire/page format without touching native readers.
- **Zero-copy `RowPartition` aliasing contract**: Returning the internal array when `numRows == length` avoids an allocation on every full batch, with the documented invariant that callers must consume the returned array before the next `addRow` (guaranteed because JNI conversion and `reset()` run synchronously on the same thread).
- **Incremental commit design**: Splitting into 4 focused commits matches the author's plan on `#7074`, allowing each optimization to be benchmarked independently or split into follow-up PRs if desired during review.

##### 5. Reviewer Comments & Discussion

- **Upstream issue `#7074`**: Outlined the four bottlenecks (referencing `#5905` Finding J4 and `#5198` items 3 & 4), recommended benchmarking with `CometColumnarShuffleWriteBenchmark` or a wide-table `repartition(n)`, and noted potential interaction with `#7065`.
- **`warrenzhu25` comment on `#7074`**: Claimed the issue (building on `#7787`) and proposed the exact 4-step breakdown implemented in this branch.
- **PR status**: Not yet submitted upstream; no PR review comments yet.

##### 6. Test Coverage & Verification

1. **New unit test suite `spark/src/test/scala/org/apache/spark/shuffle/sort/RowPartitionSuite.scala`**:
   - `returns exactly the rows added, below, at and beyond the initial size`: Exercises partial (`3`), exact-capacity zero-copy (`4`), and grown (`9`) batches against `initialSize = 4`.
   - `grows from an initial size of zero`: Verifies empty `RowPartition(0)` behavior and subsequent growth when adding 5 rows.
   - `reset drops the buffered rows and the partition can be refilled`: Verifies `reset()` clears `numRows` and subsequent inserts overwrite cleanly without stale entries.
2. **Updated `spark/src/test/scala/org/apache/spark/sql/comet/execution/shuffle/CometDiskBlockWriterSuite.scala`**:
   - Updated all 5 `CometDiskBlockWriter` instantiations to drop the removed `SerializerInstance` parameter, verifying existing spill, multi-partition, and memory-pressure tests with direct `UnsafeRow` copying.
3. **Performance verification**: Each of the 4 commits isolates one hotspot so before/after measurements can be captured cleanly with `CometColumnarShuffleWriteBenchmark` prior to upstream submission.

---

### 16. Comet Draft (#7269) — Native Shuffle Writer Offset Overflow Retry & Oversized Block Splitting

> Source file: [`comet-draft-7269-native-shuffle-offset-overflow.md`](./comet-draft-7269-native-shuffle-offset-overflow.md)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `native-shuffle-offset-overflow` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | [apache/datafusion-comet#7269](https://github.com/apache/datafusion-comet/issues/7269) (part of `#7267`; continues JVM shuffle work in `#7787` / `#7809`) |
| **Commits** | 1 commit: `a7acb4fba27322632f7e12d51877eae5878646cf` — `fix(shuffle): retry with fewer rows on offset overflow and split oversized blocks` |
| **Changed Files & Diff Stats** | 3 files changed, 513 insertions(+), 75 deletions(-) |

---

#### 中文报告 (Chinese Report)

##### 1. 背景与要解决的问题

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

##### 2. 核心改动总览

| 文件路径 | 变更类型 | 变更行数 | 核心职责 |
| :--- | :--- | :--- | :--- |
| `native/shuffle/src/partitioners/partitioned_batch_iterator.rs` | 修改 | +144 / -30 | 新增通用 `retry_on_offset_overflow` 折半重试辅助函数；接入 `RowIterator` 与 `RunIterator`（抽取无副作用的 `collect_run_slices`）；新增 2 个单元测试 |
| `native/shuffle/src/writers/buf_batch_writer.rs` | 修改 | +306 / -25 | 为 `BatchCoalescer` 增加 i32-offset 字节预算（`DEFAULT_MAX_COALESCE_BYTES`、`batch_i32_offset_bytes`、`array_i32_offset_bytes`）与大 batch 直通；在 `write_batch_to_buffer` 中遇 `TooLarge` 时回滚 `scratch` 并二分拆批写出；新增 2 个单元测试 |
| `native/shuffle/src/writers/shuffle_block_writer.rs` | 修改 | +63 / -20 | 新增 `WriteBlockOutcome` 枚举、`block_too_large_error` 与 `try_write_batch(..., max_block_size)`，支持向调用方返回 `TooLarge(ipc_length)` 而非直接报错 |

##### 3. 解决方案与实现细节

###### 3.1 分区收集阶段的 Offset Overflow 折半重试（`partitioned_batch_iterator.rs`）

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

###### 3.2 Coalescer 字节预算保护（`buf_batch_writer.rs`）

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

###### 3.3 超大 Shuffle Block 自动二分拆块（`shuffle_block_writer.rs` + `buf_batch_writer.rs`）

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

##### 4. 遇到的问题、权衡与演进过程

- **行顺序保证（空字符串边界情况）**：
  如果 `BatchCoalescer` 中先缓存了一批全为空字符串的 batch（`get_buffered_rows() == 2` 但 `coalesced_bytes == 0`），紧接着来了一个自身超过 `max_coalesce_bytes` 的大 batch：如果绕过 `coalescer` 直接写大 batch，就会导致行顺序颠倒。代码显式先判断 `coalescer.get_buffered_rows() > 0` 并强制 flush，再决定是否 `bypass_for_bytes`，并在测试中专门构造了该用例。
- **`scratch` 缓冲区的内存回收**：
  编码超大 block 失败并 `truncate(prev_len)` 后，若不调用 `shrink_to(prev_len.max(self.buffer_max_size))`，`scratch` 的堆容量会永久停留在 >2 GiB 级别，容易引发后续 OOM。`shrink_to` 在不破坏正常 `buffer_max_size` 复用能力的前提下释放了尖峰内存。
- **端到端 Spark 测试尚未包含在本提交中**：
  Issue `#7269` 的测试计划中除了 3 类 Rust 单元测试外，还提到了 Spark 侧大 binary 列 `repartition` 的端到端对比测试；当前草稿提交已完整实现全部 3 处 Rust 修复与 4 个高覆盖度 Rust 单元测试，Spark E2E 测试可在提交 PR 前补充。

##### 5. Review 评论与社区讨论

- **上游 Issue `#7269` 讨论**：
  - Issue 清晰拆解了 3 个触发点（`partitioned_batch_iterator.rs`、`buf_batch_writer.rs`、`shuffle_block_writer.rs`），指出 Celeborn 和 JVM Shuffle 不在本 Issue 范围内，Reader 端无需改动，并建议抽取可注入故障的辅助函数进行单元测试。
  - 作者 `warrenzhu25` 在 `#7269` 下留言认领（延续此前 JVM Shuffle 的 `#7787` / `#7809`），列出的 4 步实施计划与本分支改动高度一致。
- **PR 状态**：当前分支 `native-shuffle-offset-overflow` 尚未提交上游 PR，暂无社区 Review 评论。

##### 6. 测试覆盖与性能验证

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

#### English Report

##### 1. Background & Problem Statement

Upstream issue [apache/datafusion-comet#7269](https://github.com/apache/datafusion-comet/issues/7269) (part of `#7267`) describes three places where Comet's native shuffle writer bounds output batches only by row count (`batch_size`) rather than byte size, causing task failures on wide/large string or binary columns (especially under skew):

1. **Partition gather/concat (`partitioned_batch_iterator.rs`)**: Both `RowIterator` (`interleave_record_batch` / `interleave_shuffle_batches` / `concat_slices`) and `RunIterator` (`concat_slices` for `PartitionIndices::Runs`) can assemble a batch whose 32-bit offset buffer overflows `i32::MAX` (2 GiB), raising `ArrowError::OffsetOverflowError` without retrying. (DataFusion's `retry_interleave` is private.)
2. **Coalescing (`buf_batch_writer.rs`)**: `BufBatchWriter` coalesces small batches via Arrow's `BatchCoalescer` up to `batch_size` rows without tracking variable-length byte accumulation, risking `OffsetOverflowError` inside the coalescer.
3. **Oversized shuffle blocks (`shuffle_block_writer.rs` & `buf_batch_writer.rs`)**: `ShuffleBlockWriter` rejects any encoded block exceeding `i32::MAX` bytes—even if no single column overflowed i32 offsets (and including single-partition passthrough batches).

Because the shuffle reader already supports an arbitrary number of blocks per partition, all three limits can be solved purely on the writer side without protocol or reader changes.

##### 2. Overview of Key Changes

| File Path | Change Type | Diff Stats | Summary |
| :--- | :--- | :--- | :--- |
| `native/shuffle/src/partitioners/partitioned_batch_iterator.rs` | Modified | +144 / -30 | Added `retry_on_offset_overflow` halving helper; wired into `RowIterator` and `RunIterator` (with side-effect-free `collect_run_slices`); added 2 unit tests |
| `native/shuffle/src/writers/buf_batch_writer.rs` | Modified | +306 / -25 | Added i32-offset byte-budget tracking/flushing (`DEFAULT_MAX_COALESCE_BYTES`, `batch_i32_offset_bytes`, `array_i32_offset_bytes`) and large-batch bypass; added recursive halving on `WriteBlockOutcome::TooLarge` with scratch rollback/shrink; added 2 unit tests |
| `native/shuffle/src/writers/shuffle_block_writer.rs` | Modified | +63 / -20 | Added `WriteBlockOutcome`, `block_too_large_error`, and `try_write_batch(..., max_block_size)` to return `TooLarge(ipc_length)` cleanly |

##### 3. Solution Design & Implementation Details

###### 3.1 Halving Retry on Offset Overflow (`partitioned_batch_iterator.rs`)
- **`retry_on_offset_overflow<F>(mut len: usize, mut build: F) -> Result<(RecordBatch, usize), ArrowError>`**: Calls `build(len)`; on `Err(ArrowError::OffsetOverflowError(_)) if len > 1`, halves `len /= 2` and retries. Propagates single-row overflow (`len == 1`) and all non-overflow errors immediately.
- **`RowIterator::next`**: Wraps both the `has_long_runs` (`concat_slices`) path and the `interleave_shuffle_batches`/`interleave_record_batch` gather path inside `retry_on_offset_overflow`. Advances `self.pos += consumed` instead of `self.pos = indices_end`, leaving unconsumed rows for subsequent `next()` calls in order.
- **`RunIterator::next`**: Extracted `collect_run_slices(&mut self, max_rows: usize) -> (usize, usize, u32)`, which populates `self.chunk_scratch` without mutating `self.pos`/`self.consumed`. On retry (`len < available_rows`), re-collects slices for `len` rows; commits `self.pos = end_pos; self.consumed = end_consumed;` only once `concat_slices` succeeds.

###### 3.2 Coalescer Byte-Budget Enforcement (`buf_batch_writer.rs`)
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

###### 3.3 Oversized Shuffle Block Splitting (`shuffle_block_writer.rs`, `buf_batch_writer.rs`)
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

##### 4. Challenges, Trade-offs & Evolution

- **Preserving row order on 0-byte buffered batches**: Checking `coalescer.get_buffered_rows() > 0` (rather than `coalesced_bytes > 0`) guarantees that buffered empty-string batches flush before a subsequent oversized batch bypasses the coalescer, preventing out-of-order rows.
- **Reclaiming scratch memory after oversized encode**: Calling `scratch.shrink_to(prev_len.max(self.buffer_max_size))` after `truncate(prev_len)` ensures a >2 GiB temporary allocation from a rejected block does not stay pinned for the rest of the task while still keeping normal `buffer_max_size` capacity warm.
- **Remaining follow-up before upstream PR**: Issue `#7269` also suggested an end-to-end Spark repartition test with large binary values; the current draft commit implements all three Rust fixes and four unit tests, with the Spark E2E test still to be added if desired before submission.

##### 5. Reviewer Comments & Discussion

- **Upstream issue `#7269`**: Detailed all three failure points, confirmed Celeborn and JVM shuffle are out of scope, noted no reader changes are required, and recommended injectable unit tests for `OffsetOverflowError` and byte-budget flushing.
- **`warrenzhu25` comment on `#7269`**: Claimed the issue (continuing from `#7787` / `#7809`) with a 4-point plan matching this branch's implementation.
- **PR status**: Not yet submitted upstream; no PR review comments yet.

##### 6. Test Coverage & Verification

Four targeted Rust unit tests were added:

1. **`partitioned_batch_iterator.rs::tests::retry_on_offset_overflow_halves_and_preserves_order`**: Injects `OffsetOverflowError` for any `len > 3` over 17 rows processed in 8-row chunks; asserts all 17 values are emitted in exact order across `> 3` batches.
2. **`partitioned_batch_iterator.rs::tests::retry_on_offset_overflow_propagates_single_row_and_other_errors`**: Verifies persistent `OffsetOverflowError` terminates at `OffsetOverflowError(1)` and non-overflow errors (`InvalidArgumentError`) are never retried (`calls == 1`).
3. **`buf_batch_writer.rs::tests::coalescer_flushes_before_exceeding_byte_budget`**: Sets `max_coalesce_bytes = 30`, writes an empty-string batch followed by an oversized batch and two 20-byte batches; decodes all written blocks and verifies 4 separate blocks with all 8 rows in exact order.
4. **`buf_batch_writer.rs::tests::oversized_block_splits_into_multiple_blocks_and_single_row_errors`**: Measures a 2-row binary block as `max_block_size`, writes an 8-row batch and verifies `>= 4` valid blocks each `<= max_block_size` decoding back to the exact original 8 rows; then verifies a single row exceeding `max_block_size = 16` errors with `"exceeds maximum size"` and leaves `scratch` empty.

---
