# Comet Draft PR Report: Optimize JVM Columnar Shuffle Insert Loop (#7074)

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `jvm-shuffle-insert-loop` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | [apache/datafusion-comet#7074](https://github.com/apache/datafusion-comet/issues/7074) (related: `#5905` Finding J4, `#5198` items 3 & 4, `#7058`, `#7061`, `#7065`, `#7787`) |
| **Commits** | 4 commits (see breakdown below):<br>1. `3e99ec8c2938a34c11d8e5293709327482ff785c` — `perf: compute the partition once per row in the bypass shuffle writer`<br>2. `2be8e5f134e53821ab23c726cdf4d5a685e5e140` — `perf: back RowPartition with primitive arrays to avoid per-row boxing`<br>3. `4958654d0bac2f6b7e6536d1becba19a99936b11` — `perf: remove per-row synchronization in CometDiskBlockWriter`<br>4. `ffec7d73e0c4baebf0017eec01abfc7d519834e8` — `perf: copy UnsafeRow directly into shuffle pages without serializer round trip` |
| **Changed Files & Diff Stats** | 8 files changed across 4 commits (aggregate: ~217 insertions, ~204 deletions across commit history; net diff removes serializer infrastructure and adds direct copy + primitive arrays) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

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

## 2. 核心改动总览

本分支按“小步、独立可度量”的策略拆分为 4 个递进提交：

| 提交 | 修改文件 | 核心改动 |
| :--- | :--- | :--- |
| **Commit 1** (`3e99ec8c`) | `CometBypassMergeSortShuffleWriter.java` (+1/-2) | 复用首次 `partitioner.getPartition(key)` 返回的 `partition_id` 索引 `partitionWriters` |
| **Commit 2** (`2be8e5f1`) | `RowPartition.scala` (+33/-18)<br>`CometDiskBlockWriter.java` (+2/-1)<br>`RowPartitionSuite.scala` (+62, 新增) | 用原始类型 `Array[Long]` / `Array[Int]` + `numRows` 替代 `ArrayBuffer`，消除装箱/拆箱与 `reset()` 重分配；满批时零拷贝返回底层数组 |
| **Commit 3** (`4958654d`) | `CometDiskBlockWriter.java` (+68/-88) | 移除 `insertRow`、`doSpill`、`doSpilling`、`spill`、构造函数和 `close` 中的全部冗余 `synchronized` 锁 |
| **Commit 4** (`ffec7d73`) | `CometShuffleExternalSorter.java` (+25)<br>`SpillSorter.java` (+19)<br>`CometBypassMergeSortShuffleWriter.java` (-4)<br>`CometDiskBlockWriter.java` (+11/-53)<br>`CometUnsafeShuffleWriter.java` (+2/-26)<br>`CometDiskBlockWriterSuite.scala` (-6) | 两条 Shuffle 写入路径全部移除 `SerializerInstance` / `ExposedByteArrayOutputStream`，直接将 `UnsafeRow` 字节拷贝到托管内存页 |

## 3. 解决方案与实现细节

### 3.1 Commit 1：消除 Bypass 写入器的重复分区计算
- **文件**：`spark/src/main/java/org/apache/spark/sql/comet/execution/shuffle/CometBypassMergeSortShuffleWriter.java`
- 将 `partitionWriters[partitioner.getPartition(key)].insertRow((UnsafeRow) record._2(), partition_id)` 改为 `partitionWriters[partition_id].insertRow((UnsafeRow) record._2(), partition_id)`，每行减少一次哈希/分区计算。

### 3.2 Commit 2：原始数组版 `RowPartition` 与零拷贝满批优化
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

### 3.3 Commit 3：移除 `CometDiskBlockWriter` 中的单线程冗余锁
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

### 3.4 Commit 4：绕过 Serializer，直接将 `UnsafeRow` 拷贝入 Shuffle 内存页

#### Bypass 路径（`CometBypassMergeSortShuffleWriter` + `CometDiskBlockWriter`）
- **移除字段与依赖**：从 `CometBypassMergeSortShuffleWriter` 和 `CometDiskBlockWriter` 中彻底移除 `SerializerInstance`、`SerializationStream`、`ExposedByteArrayOutputStream`（`serBuffer`）、`DEFAULT_INITIAL_SER_BUFFER_SIZE`、`OBJECT_CLASS_TAG`、`initialized` 标志及 `uaoSize`。
- **直接写入与紧凑页布局**：
  - `CometDiskBlockWriter.insertRow` 直接读取 `final int rowSize = row.getSizeInBytes()`，仅申请 `rowSize` 字节页空间，调用 `activeWriter.insertRecord(row.getBaseObject(), row.getBaseOffset(), rowSize)`。
  - `ArrowIPCWriter.insertRecord` 不再向页中写入 `UnsafeAlignedOffset.putSize` 头部，直接执行 `Platform.copyMemory(recordBase, recordOffset, base, pageCursor, length)`，并将 `rowPartition.addRow(allocator.getOffsetInPage(recordAddress), length)` 直接指向行起始位置。
  - **额外收益**：不仅省去了序列化流和一次 `copyMemory`，每个行记录在内存中还省去了 `uaoSize + 4`（8 或 12 字节）的无效前缀，提升了单页可容纳的行数。

#### Sort 路径（`CometUnsafeShuffleWriter` + `CometShuffleExternalSorter` + `SpillSorter`）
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

## 4. 遇到的问题、权衡与演进过程

- **为什么 Bypass 路径可以省略 `uaoSize + 4` 前缀，而 Sort 路径必须保留？**
  - 在 Bypass 路径（`CometDiskBlockWriter`）中，页内存只会被同一个 `ArrowIPCWriter` 通过 `RowPartition` 记录的 `(offset, length)` 交给 JNI，不需要事后按顺序扫描页内记录，因此无需任何长度前缀。
  - 在 Sort 路径（`SpillSorter`）中，排序后的指针指向记录起始地址，spill 读取和 Native 解码约定每条记录前有 `uaoSize` 总长度 + 4 字节 `UnsafeRow` 长度前缀（与原 `UnsafeRowSerializer` 输出格式一致），因此 `SpillSorter.insertUnsafeRow` 精确写入 `uaoSize` 和 4 字节 `rowSize` 后直接拷贝 `UnsafeRow` 载荷，保证与 Native 端和 spill 读回路径 100% 二进制兼容。
- **关于 `RowPartition` 零拷贝返回的生命周期契约**：
  当 `numRows == rowAddresses.length` 时直接返回内部数组省去了一次数组拷贝，前提是调用方（JNI 转换）必须在下一次 `addRow` 之前消费完毕。在 `CometDiskBlockWriter` 和 `SpillSorter` 中，调用 `getRowAddresses` / `getRowSizes` 后紧接着就是同步的 JNI 调用和 `reset()`，满足该不变量，并已在 Scaladoc 中显式记录。
- **演进拆分的考量**：
  作者在 `#7074` 评论中明确提出按 4 个独立提交推进（并在必要时可将第 3、4 步拆为 follow-up PR），便于针对每个优化点单独使用 `CometColumnarShuffleWriteBenchmark` / JVM Shuffle 微基准进行前后对比和回归定位。

## 5. Review 评论与社区讨论

- **上游 Issue `#7074` 讨论**：
  - Issue 详细列出了 4 项热点问题（来自 `#5905` Finding J4 与 `#5198` 条目 3、4），并提示注意与 `#7065`（修改 `SpillSorter.writeSortedFileNative`）的 rebase，以及用 `CometColumnarShuffleWriteBenchmark` 或宽表 `repartition(n)` 度量每一步收益。
  - 作者 `warrenzhu25` 在 `#7074` 下留言认领（基于此前 `#7787` 的改动经验），列出了与本分支 4 个提交一一对应的实施计划。
- **PR 状态**：当前分支 `jvm-shuffle-insert-loop` 尚未正式提交上游 PR，暂无 Reviewer 评论。

## 6. 测试覆盖与性能验证

### 新增与修改的测试
1. **新增 `spark/src/test/scala/org/apache/spark/shuffle/sort/RowPartitionSuite.scala`**：
   - `returns exactly the rows added, below, at and beyond the initial size`：以 `initialSize = 4`，分别测试写入 3（小于初始容量，走 `Arrays.copyOf`）、4（等于初始容量，走零拷贝快速路径）、9（超过初始容量，触发多次 `grow()`）行时的 `getNumRows`、`getRowAddresses` 和 `getRowSizes`。
   - `grows from an initial size of zero`：验证 `new RowPartition(0)` 初始为空且写入 5 行后能正常从 0 扩容到 1 -> 2 -> 4 -> 8。
   - `reset drops the buffered rows and the partition can be refilled`：验证写入 6 行后 `reset()` 清零计数，再写入新数据 `[10, 11]` 时返回精确的新数据且不残留旧元素。
2. **更新 `spark/src/test/scala/org/apache/spark/sql/comet/execution/shuffle/CometDiskBlockWriterSuite.scala`**：
   - 更新全部 5 处 `new CometDiskBlockWriter(...)` 构造调用，移除已删除的 `SerializerInstance` 参数，验证无序列化器直拷路径下所有既有的多线程/多任务隔离、内存压力 spill 与页增长测试。

### 性能验证说明
- 4 个提交均严格隔离，分别消除了：重复 `getPartition` 计算、每行 `Long`/`Int` 装箱与 `ArrayBuffer` 重分配、每行 `synchronized` 锁开销、以及每行 1 次序列化流 + 1 次 `serBuffer` 拷贝（同时 Bypass 路径每行节省 `uaoSize + 4` 字节页内存）。提交上游 PR 前可按 Issue `#7074` 建议运行 `CometColumnarShuffleWriteBenchmark` 补充各步骤实测数据。

---

# English Report

## 1. Background & Problem Statement

Upstream issue [apache/datafusion-comet#7074](https://github.com/apache/datafusion-comet/issues/7074) identifies four sources of avoidable per-row overhead in Comet's JVM columnar shuffle insert loop (across both the bypass writer `CometBypassMergeSortShuffleWriter` / `CometDiskBlockWriter` and the sort-based writer `CometUnsafeShuffleWriter` / `CometShuffleExternalSorter` / `SpillSorter`):

1. **Double partition computation (bypass writer)**: `CometBypassMergeSortShuffleWriter.write` invoked `partitioner.getPartition(key)` twice per record—once to bind `partition_id` and a second time to index `partitionWriters[...]`.
2. **Per-row boxing and unboxing (`RowPartition`)**: `RowPartition` backed row addresses and sizes with `scala.collection.mutable.ArrayBuffer[Long]` and `ArrayBuffer[Int]`. Because `ArrayBuffer` is not specialized, every `addRow` boxed a `java.lang.Long` and `java.lang.Integer`, `getRowAddresses`/`getRowSizes` unboxed every element via `.toArray`, and `reset()` allocated fresh buffers every batch.
3. **Per-row locking (`CometDiskBlockWriter`)**: `CometDiskBlockWriter.insertRow` acquired `synchronized (CometDiskBlockWriter.this)` on every single row (plus additional locks on `currentWriters` and `file` in lifecycle/spill methods), even though all writers and memory-pressure spill callbacks for a task execute strictly on the single task thread.
4. **Serializer round trip and double copy (both writers)**: Every `UnsafeRow` was serialized through `SerializationStream.writeKey`/`writeValue` into a 1 MiB `ExposedByteArrayOutputStream` (`serBuffer`), then copied again via `Platform.copyMemory` into shuffle pages. In the bypass path, `ArrowIPCWriter.insertRecord` also wrote an `uaoSize` header and then immediately skipped `uaoSize + 4` bytes when registering the row in `RowPartition`.

## 2. Overview of Key Changes

The branch is structured as 4 clean, incremental performance commits:

| Commit | Files Changed | Summary |
| :--- | :--- | :--- |
| **Commit 1** (`3e99ec8c`) | `CometBypassMergeSortShuffleWriter.java` (+1/-2) | Reuse `partition_id` instead of calling `partitioner.getPartition(key)` a second time per row |
| **Commit 2** (`2be8e5f1`) | `RowPartition.scala` (+33/-18)<br>`CometDiskBlockWriter.java` (+2/-1)<br>`RowPartitionSuite.scala` (+62, new) | Replace `ArrayBuffer[Long]`/`ArrayBuffer[Int]` with primitive `Array[Long]`/`Array[Int]` + `numRows`; zero-copy return on full batches; reuse arrays on `reset()` |
| **Commit 3** (`4958654d`) | `CometDiskBlockWriter.java` (+68/-88) | Remove all redundant `synchronized` blocks on `this`, `currentWriters`, and `file` |
| **Commit 4** (`ffec7d73`) | `CometShuffleExternalSorter.java` (+25)<br>`SpillSorter.java` (+19)<br>`CometBypassMergeSortShuffleWriter.java` (-4)<br>`CometDiskBlockWriter.java` (+11/-53)<br>`CometUnsafeShuffleWriter.java` (+2/-26)<br>`CometDiskBlockWriterSuite.scala` (-6) | Remove `SerializerInstance` / `ExposedByteArrayOutputStream` from both shuffle writers and copy `UnsafeRow` bytes directly into managed pages |

## 3. Solution Design & Implementation Details

### 3.1 Commit 1: Single Partition Computation (`CometBypassMergeSortShuffleWriter.java`)
- Replaced `partitionWriters[partitioner.getPartition(key)].insertRow(...)` with `partitionWriters[partition_id].insertRow(...)`.

### 3.2 Commit 2: Primitive-Array `RowPartition` (`RowPartition.scala`, `CometDiskBlockWriter.java`)
- Replaced `ArrayBuffer[Long]` / `ArrayBuffer[Int]` with `Array[Long](math.max(0, initialSize))`, `Array[Int](math.max(0, initialSize))`, and `numRows: Int = 0`.
- `addRow` writes primitives directly and grows via `grow()` (doubling capacity capped at `Int.MaxValue`, throwing `IllegalStateException` if already at `Int.MaxValue`).
- `getRowAddresses` / `getRowSizes` return the backing array directly without copying when `numRows == array.length`, falling back to `Arrays.copyOf(..., numRows)` for partial batches.
- `reset()` sets `numRows = 0` without reallocating.
- In `CometDiskBlockWriter.ArrowIPCWriter`, initialized `new RowPartition(Math.min(numElementsForSpillThreshold, columnarBatchSize))` so full batches match the exact buffer capacity and hit the zero-copy path.

### 3.3 Commit 3: Lock Removal (`CometDiskBlockWriter.java`)
- Removed all 6 `synchronized` blocks across the constructor (`currentWriters`), `doSpill` (`this`), `insertRow` (`this`), `close` (`currentWriters`), `ArrowIPCWriter.doSpilling` (`file`), and `ArrowIPCWriter.spill` (`currentWriters`).
- Updated the `currentWriters` Javadoc to state that access is confined to the task thread.

### 3.4 Commit 4: Direct `UnsafeRow` Page Copy (Bypass & Sort Writers)
- **Bypass path (`CometBypassMergeSortShuffleWriter`, `CometDiskBlockWriter`)**:
  - Removed `SerializerInstance`, `SerializationStream`, `ExposedByteArrayOutputStream`, `DEFAULT_INITIAL_SER_BUFFER_SIZE`, `OBJECT_CLASS_TAG`, `initialized`, and `uaoSize`.
  - `CometDiskBlockWriter.insertRow` computes `rowSize = row.getSizeInBytes()`, acquires `rowSize` bytes of page space, and calls `activeWriter.insertRecord(row.getBaseObject(), row.getBaseOffset(), rowSize)`.
  - `ArrowIPCWriter.insertRecord` copies raw `UnsafeRow` bytes directly into `currentPage` and records `rowPartition.addRow(allocator.getOffsetInPage(recordAddress), length)`—eliminating the serializer, the extra copy, and `uaoSize + 4` wasted bytes per row.
- **Sort path (`CometUnsafeShuffleWriter`, `CometShuffleExternalSorter`, `SpillSorter`)**:
  - Removed `serializer`, `serBuffer`, `serOutputStream`, `OBJECT_CLASS_TAG`, and `DEFAULT_INITIAL_SER_BUFFER_SIZE` from `CometUnsafeShuffleWriter`.
  - `CometUnsafeShuffleWriter.insertRecordIntoSorter` delegates directly to `sorter.insertUnsafeRow((UnsafeRow) record._2(), partitionId)`.
  - `CometShuffleExternalSorter.insertUnsafeRow` handles spill-threshold checks, `growPointerArrayIfNecessary()`, and acquires `row.getSizeInBytes() + 4 + uaoSize` bytes before calling `activeSpillSorter.insertUnsafeRow(row, partitionId)`.
  - `SpillSorter.insertUnsafeRow` writes the exact binary layout expected by native directly into `currentPage`: `uaoSize` total length (`rowSize + 4`), 4-byte `rowSize` prefix (`Platform.putInt`), raw `UnsafeRow` bytes (`Platform.copyMemory`), and inserts `(recordAddress, partitionId)` into `inMemSorter`.

## 4. Challenges, Trade-offs & Evolution

- **Bypass vs. Sort page layout**: Bypass pages are only consumed via `RowPartition`'s explicit `(offset, length)` pairs, so dropping the `uaoSize + 4` prefix is both safe and saves memory per row. Sort pages are read back via record pointers expecting `uaoSize` + 4-byte `rowSize` + raw `UnsafeRow` bytes, so `SpillSorter.insertUnsafeRow` preserves that exact wire/page format without touching native readers.
- **Zero-copy `RowPartition` aliasing contract**: Returning the internal array when `numRows == length` avoids an allocation on every full batch, with the documented invariant that callers must consume the returned array before the next `addRow` (guaranteed because JNI conversion and `reset()` run synchronously on the same thread).
- **Incremental commit design**: Splitting into 4 focused commits matches the author's plan on `#7074`, allowing each optimization to be benchmarked independently or split into follow-up PRs if desired during review.

## 5. Reviewer Comments & Discussion

- **Upstream issue `#7074`**: Outlined the four bottlenecks (referencing `#5905` Finding J4 and `#5198` items 3 & 4), recommended benchmarking with `CometColumnarShuffleWriteBenchmark` or a wide-table `repartition(n)`, and noted potential interaction with `#7065`.
- **`warrenzhu25` comment on `#7074`**: Claimed the issue (building on `#7787`) and proposed the exact 4-step breakdown implemented in this branch.
- **PR status**: Not yet submitted upstream; no PR review comments yet.

## 6. Test Coverage & Verification

1. **New unit test suite `spark/src/test/scala/org/apache/spark/shuffle/sort/RowPartitionSuite.scala`**:
   - `returns exactly the rows added, below, at and beyond the initial size`: Exercises partial (`3`), exact-capacity zero-copy (`4`), and grown (`9`) batches against `initialSize = 4`.
   - `grows from an initial size of zero`: Verifies empty `RowPartition(0)` behavior and subsequent growth when adding 5 rows.
   - `reset drops the buffered rows and the partition can be refilled`: Verifies `reset()` clears `numRows` and subsequent inserts overwrite cleanly without stale entries.
2. **Updated `spark/src/test/scala/org/apache/spark/sql/comet/execution/shuffle/CometDiskBlockWriterSuite.scala`**:
   - Updated all 5 `CometDiskBlockWriter` instantiations to drop the removed `SerializerInstance` parameter, verifying existing spill, multi-partition, and memory-pressure tests with direct `UnsafeRow` copying.
3. **Performance verification**: Each of the 4 commits isolates one hotspot so before/after measurements can be captured cleanly with `CometColumnarShuffleWriteBenchmark` prior to upstream submission.
