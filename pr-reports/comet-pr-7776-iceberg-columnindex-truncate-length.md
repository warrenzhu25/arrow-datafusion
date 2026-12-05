# [PR #7776] feat: translate `parquet.columnindex.truncate.length` for native Iceberg writes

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

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

Issue `apache/datafusion-comet#6954`（由 Andy Grove 提出，隶属 Native Iceberg Writes Epic `#5649`）列举了一批当前会导致 Comet 原生 Iceberg Parquet 写入器回退（fallback）到 JVM `iceberg-java` 的 Parquet 配置项，这些配置项在 `parquet-rs` 中都有直接等价能力。

其中之一便是 `parquet.columnindex.truncate.length`：
- 在 `iceberg-java` 中，`Parquet.WriteBuilder` 会把 Iceberg 表属性（table properties）和写入属性（write properties）复制到其 Parquet writer 的 Hadoop `Configuration` 中；随后 `ParquetWriter` 通过 `conf.getInt("parquet.columnindex.truncate.length", 64)` 读取该值（默认 64 字节），用于截断 Parquet Page Column Index 的 min/max 边界。
- 此前 Comet 原生写入器忽略了该配置，因此准入守门器（gate：`CometIcebergNativeWrite`）将 `parquet.columnindex.truncate.length` 列入 `UnsupportedParquetMrKeys`，只要表属性、写入属性或 Hadoop 配置中设置了它，就会直接回退到 JVM 写入路径。
- 事实上 `parquet-rs` 直接支持 `WriterPropertiesBuilder::set_column_index_truncate_length(Some(len))`（且默认也为 `Some(64)`）。

本 PR 旨在从 Proto、JVM 准入与翻译层、Rust 原生写入层、文档与双写对比测试全链路支持表属性/写入属性中的 `parquet.columnindex.truncate.length`。

## 2. 核心改动总览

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

## 3. 解决方案与实现细节

### 3.1 Protobuf 定义（`operator.proto`）
在 `IcebergParquetWriteSettings` 中新增字段：
```protobuf
// `parquet.columnindex.truncate.length` from the table or write properties (default 64, as in
// iceberg-java's ParquetWriter). Always positive: parquet-rs has no zero length.
uint32 column_index_truncate_length = 8;
```

### 3.2 JVM 解析与校验（`IcebergWriteProtoTranslation.scala`）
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

### 3.3 准入守门器（`CometIcebergNativeWrite.scala`）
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

### 3.4 Rust 原生写入层（`iceberg_write.rs`）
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

### 3.5 Manifest Metrics 无影响说明
Iceberg 的 manifest metrics 是由 JVM 端从 Parquet footer statistics 重新计算的，而 `parquet.columnindex.truncate.length` 仅影响 page 级 column index，不触及 footer statistics（代码中显式保留 `.set_statistics_truncate_length(None)`），因此 manifest metrics 天然保持 100% 一致。

## 4. 遇到的问题、权衡与演进过程

### 4.1 两阶段 Commit 演进
1. **Commit 1 (`5a98920090`)**：实现核心功能（Proto + JVM gate/translation + Rust `build_writer_properties` + ASCII 双写对比测试 + 文档）。
2. **Commit 2 (`7a0c5a1f32`)**：深入调研并验证了 `parquet-mr`（`BinaryTruncator`）与 `parquet-rs` 在**非 ASCII 多字节 UTF-8 字符串**和**无逻辑类型 `binary`/`fixed` 列**上的截断算法差异，补充了专门的双写边界有效性测试，并将该差异正式记录到用户指南的 Accepted Divergences 中。

### 4.2 记录的 Accepted Divergence（截断算法差异）
当 column index 边界超过 `parquet.columnindex.truncate.length` 时：
- **`string` 列**：两者都在 UTF-8 字符边界截断；但在**向上抬升截断后的上界（upper bound）**时，`parquet-mr` 递增能保持合法 UTF-8 的最后一个字节，而 `parquet-rs` 递增最后一个 Unicode 码点（code point）。因此纯 ASCII 字符串两者字节完全一致，非 ASCII 字符串的上界字节可能不同。
- **`binary` / `fixed` 列**（无逻辑类型）：`parquet-mr` 若发现字节恰好是合法 UTF-8，仍按字符边界截断；`parquet-rs` 则一律按字节边界截断。
- **正确性结论**：无论哪种实现，截断后的 `[min, max]` 区间都严格包含页面内的所有原始值（`min <= v <= max` 按无符号字节序），因此 Parquet page pruning 始终保持正确。该差异在默认 64 字节时就已经存在，设置更小的截断长度只是让它在更短的值上更容易触发。

### 4.3 与并行 PR `#7775` 的合并冲突权衡
社区贡献者 `@samarkumar4355` 同期在 `#7775` 中实现 `#6954` 的另一项设置 `parquet.enable.dictionary`，两个 PR 同时使用了 `IcebergParquetWriteSettings` 的 proto 字段编号 `8`，并同时修改了 7 个重叠文件。Reviewer `comphead` 确认无需为了避免字段冲突而把 proto 退化为通用 `map<string, string>`（因为强类型字段更契合现有消息结构，且 JVM gate 仍需逐项校验），只需两位作者协商合入顺序并由后合入者将字段重编号为 `9` 即可。

## 5. Review 评论与社区讨论

### 5.1 Issue `#6954` 分工讨论
- **2026-11-27 12:51 (`samarkumar4355`)**：认领 `parquet.enable.dictionary`，确认可以按“每个配置一个 PR”的粒度拆分提交。
- **2026-11-27 21:22 (`warrenzhu25`)**：表示既然 `@samarkumar4355` 负责 `parquet.enable.dictionary`，自己认领 `parquet.columnindex.truncate.length` 和 zstd `compression-level=0`（各一个 PR），并计划后续跟进 `write.parquet.stats-enabled.column.<col>`。

### 5.2 PR `#7776` Review 与逐行评论
1. **`comphead` — `COMMENTED` (2026-11-30 18:57 UTC)**：
   - **总评**：验证了翻译逻辑与 `iceberg-java` 1.5.2、1.10.0、1.11.0 完全匹配（`ParquetWriter` 使用 `conf.getInt(..., 64)`，`Parquet.WriteBuilder` 将 table/write properties `conf.set` 覆盖在 `HadoopOutputFile` conf 之上）；验证了 `parquet-rs` 59.3.2 会在 `Some(0)` 时 assert panic，而 PR 的 gate 和 native 防护都阻止了这一点，且默认值为 `Some(64)`。**未发现任何正确性问题**，唯一需要敲定的是与 `#7775` 的重叠冲突。
   - **行内评论（`native/proto/src/proto/operator.proto:840`）**：
     指出 `#7775` 也在同一个 message 中新增了编号 `8`（`dictionary_enabled`），`git merge-tree` 显示两者在 `operator.proto`、`iceberg_write.rs`、`CometIcebergNativeWrite.scala`、`IcebergWriteProtoTranslation.scala`、`iceberg.md` 以及两个测试套件存在冲突；且两者都编辑了 `CometIcebergWriteActionSuite` 中 parquet-mr key 分类测试的 `gated` 集合（本 PR 将 `parquet.enable.dictionary` 保留在 `gated`，`#7775` 将其移入新的 `translated` 集合）。建议与 `#7775` 作者商定合并顺序，后合并的 PR 负责重编号字段与合并分类测试。
2. **`comphead` — `APPROVED` (2026-11-30 19:10 UTC)**：
   - `"thanks @warrenzhu25, the PR goes into right direction, please check some nits!"`（正式批准）。
3. **`warrenzhu25` — 回复行内评论 (2026-11-30 21:00 UTC)**：
   - 感谢 `@comphead`，并向 `@samarkumar4355` 提议：既然 `#7776` 已获批准，可否让 `#7776` 先合入，随后 `#7775` 使用字段号 `9` 并调整 `translated` 集合；同时表示如果对方更希望 `#7775` 先合入也完全没问题，告知后自己会 rebase `#7776`、重编号为 `9` 并对齐分类测试。

## 6. 测试覆盖与性能验证

### 6.1 完整测试矩阵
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

### 6.2 本地检查与 CI 状态
- **本地验证**（Spark 4.1 默认 profile, JDK 17）：通过上述 3 个 Scala 测试套件（Action suite 过滤 parquet 相关用例含 key 分类测试）、`iceberg_write` Rust 测试、`cargo clippy --all-targets --workspace -D warnings`、`cargo fmt`、Spotless 以及 semantic scalafix 检查。
- **GitHub CI**：元数据中记录的 `CI (fork)`（`Label pull requests trigger` workflow）为 `FAILURE`（fork PR 常见的打标签 workflow 权限问题，非代码测试失败）。

---

# English Report

## 1. Background & Problem Statement

Issue `apache/datafusion-comet#6954` (filed by Andy Grove under the Native Iceberg Writes epic `#5649`) tracks Parquet settings that currently force Comet's native Iceberg writer to fall back to `iceberg-java` despite having direct equivalents in `parquet-rs`.

One of those settings is `parquet.columnindex.truncate.length`:
- In `iceberg-java`, `Parquet.WriteBuilder` copies table and write properties into its Parquet writer's Hadoop `Configuration`, where `ParquetWriter` reads `parquet.columnindex.truncate.length` via `conf.getInt(..., 64)` to truncate Parquet page column index min/max bounds.
- Previously, Comet's native writer ignored this key and `CometIcebergNativeWrite` listed it in `UnsupportedParquetMrKeys`, rejecting any write that configured it.
- `parquet-rs` provides a direct equivalent: `WriterPropertiesBuilder::set_column_index_truncate_length(Some(len))` (also defaulting to `Some(64)`).

This PR wires `parquet.columnindex.truncate.length` end-to-end across Protobuf, JVM gating and translation, Rust `WriterProperties`, documentation, and dual-writer parity tests.

## 2. Overview of Key Changes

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

## 3. Solution Design & Implementation Details

### 3.1 Protobuf (`operator.proto`)
Added field `uint32 column_index_truncate_length = 8;` to `IcebergParquetWriteSettings`, documented as always positive (default 64, matching `iceberg-java`'s `ParquetWriter`).

### 3.2 JVM Parsing & Validation (`IcebergWriteProtoTranslation.scala`)
- `Keys.ColumnIndexTruncateLength = "parquet.columnindex.truncate.length"` and `Defaults.ColumnIndexTruncateLength = 64` (`ParquetWriter.DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH` is private across all supported Iceberg versions).
- `parseHadoopDecimalInt(raw)` implements the plain decimal subset of Hadoop's `Configuration.getInt`: `raw.trim` matched against `[+-]?[0-9]+` and parsed via `java.lang.Integer.parseInt`.
- `columnIndexTruncateLengthRejection(props)` accepts only `Some(length)` where `length > 0`. It falls back on `0` (`parquet-rs` rejects zero), negative numbers (`iceberg-java` fails), overflow (`2147483648`), hex (`0x20`), `${var}` substitutions, empty strings, and non-numeric strings.
- `resolveColumnIndexTruncateLength(props)` defaults to `64` when absent and throws `IllegalArgumentException` as a translation-bug tripwire if an unvetted value reaches translation.

### 3.3 Native Write Gate (`CometIcebergNativeWrite.scala`)
- Renamed `UnsupportedParquetMrKeys` to `ParquetMrKeysReadByWriter`.
- Replaced `requireNoUnsupportedParquetMrProperties` with `requireNativeColumnIndexTruncateLength` (delegating to `columnIndexTruncateLengthRejection`).
- Updated `requireNoParquetMrKeyOnlyInHadoopConf` with `.filterNot(ctx.properties.contains)`: because `iceberg-java`'s `Parquet.WriteBuilder` overlays table and write properties onto the writer's Hadoop `Configuration`, a table/write property overrides any session or `FileIO` Hadoop setting and is `Compatible`, whereas a key set **only** in Hadoop configuration still falls back.

### 3.4 Rust Native Writer (`iceberg_write.rs`)
`build_writer_properties` checks `if settings.column_index_truncate_length == 0` and returns `Err(DataFusionError::Internal("column index truncate length must be positive".to_string()))` before calling `.set_column_index_truncate_length(Some(settings.column_index_truncate_length as usize))`, preventing `parquet-rs`'s `assert!` from panicking across JNI. Footer statistics remain untouched (`.set_statistics_truncate_length(None)`), so JVM-derived Iceberg manifest metrics are unaffected.

## 4. Challenges, Trade-offs & Evolution

### 4.1 Commit-by-Commit Evolution
1. **Commit 1 (`5a98920090`)**: Full end-to-end feature implementation (proto, gate, translation, native `WriterProperties`, ASCII parity test, and docs).
2. **Commit 2 (`7a0c5a1f32`)**: Added targeted non-ASCII UTF-8 and binary column index bound validity testing and documented the `parquet-mr` vs. `parquet-rs` truncation divergence.

### 4.2 Documented Accepted Divergence
- **`string` columns**: Both writers truncate on UTF-8 character boundaries, but when incrementing a truncated upper bound, `parquet-mr`'s `BinaryTruncator` increments the last byte that keeps valid UTF-8 whereas `parquet-rs` increments the last Unicode code point. ASCII upper bounds match byte-for-byte; non-ASCII upper bounds may differ.
- **`binary` and `fixed` columns** (no logical type): `parquet-mr` truncates valid UTF-8 values on a character boundary, while `parquet-rs` always truncates on a byte boundary.
- **Correctness**: Both writers produce valid bounds containing every value in the page, preserving sound page pruning. The difference already exists at the default length of 64; smaller lengths merely make it observable on shorter strings.

### 4.3 Coordination with Parallel PR `#7775`
Both `#7775` (`parquet.enable.dictionary`) and `#7776` claimed field number `8` in `IcebergParquetWriteSettings` and touched 7 overlapping files. Reviewer `comphead` confirmed typed proto fields remain preferable to a generic map (since the JVM gate must vet each setting individually anyway), leaving merge-order coordination and renumbering to `9` for whichever PR lands second.

## 5. Reviewer Comments & Discussion

### 5.1 Issue `#6954` Coordination
- **`samarkumar4355` (2026-11-27 12:51 UTC)**: Claimed `parquet.enable.dictionary` as a standalone PR.
- **`warrenzhu25` (2026-11-27 21:22 UTC)**: Claimed `parquet.columnindex.truncate.length` and zstd `write.parquet.compression-level=0` (one PR each), with `write.parquet.stats-enabled.column.<col>` as a potential follow-up.

### 5.2 PR `#7776` Reviews & Inline Thread
1. **`comphead` — `COMMENTED` (2026-11-30 18:57 UTC)**:
   - Confirmed exact parity with `iceberg-java` 1.5.2, 1.10.0, and 1.11.0 (`ParquetWriter` uses `conf.getInt(..., 64)`; `Parquet.WriteBuilder` overlays table/write properties via `conf.set` over `HadoopOutputFile` conf), and confirmed `parquet-rs` 59.3.2 asserts on `Some(0)` and defaults to `Some(64)`. Found **no correctness issues**; flagged only the overlap with `#7775`.
   - **Inline comment on `native/proto/src/proto/operator.proto:840`**: Noted `git merge-tree` conflicts with `#7775` in `operator.proto`, `iceberg_write.rs`, `CometIcebergNativeWrite.scala`, `IcebergWriteProtoTranslation.scala`, `iceberg.md`, and two test suites, including the `gated` vs. `translated` set in `CometIcebergWriteActionSuite`'s parquet-mr key classification test. Asked the authors to agree on landing order.
2. **`comphead` — `APPROVED` (2026-11-30 19:10 UTC)**:
   - `"thanks @warrenzhu25, the PR goes into right direction, please check some nits!"`
3. **`warrenzhu25` — Inline reply (2026-11-30 21:00 UTC)**:
   - Thanked `@comphead` and asked `@samarkumar4355` whether `#7776` can land first (leaving field `9` for `#7775`), while offering to rebase `#7776` onto `#7775`, renumber to `9`, and reconcile the classification test if `#7775` lands first instead.

## 6. Test Coverage & Verification

### 6.1 Test Suite Coverage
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

### 6.2 Local Verification & CI
- **Local verification** (Spark 4.1 default profile, JDK 17): passed all three Scala suites (Action suite filtered to `parquet` tests including key classification), `iceberg_write` Rust tests, `cargo clippy --all-targets --workspace -D warnings`, `cargo fmt`, Spotless, and semantic scalafix.
- **GitHub CI**: `CI (fork)` (`Label pull requests trigger` workflow) reported `FAILURE` (fork labeler workflow failure unrelated to test execution).
