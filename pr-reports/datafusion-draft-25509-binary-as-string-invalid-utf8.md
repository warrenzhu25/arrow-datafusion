# [Draft / WIP] fix(parquet): read `binary_as_string` columns as binary and cast to validate UTF-8 (#25509)

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion` |
| **Branch** | `fix-25509-binary-as-string-invalid-utf8` (Local / Fork WIP draft, not yet submitted upstream) |
| **Status** | WIP Draft (1 local commit, unsubmitted) |
| **Linked Issues** | `apache/datafusion#25509` (OPEN); upstream root cause `apache/arrow-rs#11140`; discovered while reviewing `apache/datafusion#25342` |
| **Changed Files & Diff Stats** | 2 files changed, +85 / -10 lines |
| **Commits** | 1. `a14d2ee61c` — `WIP: read binary_as_string columns as binary and cast (validates UTF-8) #25509` (2026-10-20 15:18:29 UTC) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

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

### 根因分析

1. **上游 `parquet-rs` 缺陷（`apache/arrow-rs#11140`）**：
   `parquet/src/arrow/array_reader/byte_array.rs:192` 中 `ByteArrayColumnValueDecoder::new` 仅依据 Parquet 物理 schema 的 `ConvertedType` 决定是否校验 UTF-8：
   ```rust
   let validate_utf8 = desc.converted_type() == ConvertedType::UTF8;
   ```
   普通的 `BYTE_ARRAY` 列没有 `UTF8` 逻辑标注，因此即使 DataFusion 通过 `ArrowReaderOptions::with_schema` 要求 reader 将其读成 `Utf8`/`Utf8View`/`LargeUtf8`，`parquet-rs` 也不会校验 UTF-8，且在 release 构建中 `OffsetBuffer::into_array` 调用 `ArrayDataBuilder::build_unchecked`，直接构造出违反 Rust `&str` 不变量的非法 Arrow 字符串数组。
2. **DataFusion 侧触发路径**：
   `datafusion/datasource-parquet/src/schema_coercion.rs` 中的 `apply_file_schema_type_coercions_with_rle`（生成交给 Parquet reader 的文件 schema）此前将 `allow_binary_to_string` 参数设为 `true`，使 Parquet reader 直接把二进制列读作字符串数组，绕过了 DataFusion 的安全类型转换路径。

## 2. 核心改动总览

本次 WIP 分支修改了 **2 个文件**（+85 / -10 行）：

| 文件路径 | 核心改动 |
| --- | --- |
| `datafusion/datasource-parquet/src/schema_coercion.rs` | 1. 更新模块级文档注释与 `apply_file_schema_type_coercions_with_rle` 文档注释，引用 `arrow-rs#11140` 和 `datafusion#25509`，阐明交给 Parquet reader 的 schema 绝不将二进制列直接强转为字符串；<br>2. 将 `apply_file_schema_type_coercions_with_rle` 中调用 `coerce_fields_by_name` 的第 3 个参数从 `true` 改为 `false`；<br>3. 更新单元测试：无 RLE 时 `Binary` -> `Utf8` 不再在 reader schema 层发生转换（返回 `None`） |
| `datafusion/sqllogictest/test_files/parquet.slt` | 新增端到端回归测试，覆盖 `Binary`/`LargeBinary`/`BinaryView` 含非法 UTF-8 `0xff` 以及合法多字节 UTF-8 `'héllo'`，在 `schema_force_view_types` 为 `true`（默认）和 `false` 两种配置下验证均优雅返回 `Encountered non.UTF-8 data` 错误而非崩溃 |

## 3. 解决方案与实现细节

### 3.1 关闭 Reader 层的 Binary-to-String 强转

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

### 3.2 执行链路变化（Before vs. After）

- **改动前**：
  `Parquet BYTE_ARRAY` ->（`ArrowReaderOptions::with_schema` 覆写为 `Utf8View`/`Utf8`/`LargeUtf8`）-> `parquet-rs` 跳过 UTF-8 校验并 `build_unchecked` -> 产生非法字符串数组 -> 下游 UB / SIGSEGV。
- **改动后**：
  `Parquet BYTE_ARRAY` -> `parquet-rs` 按原始二进制类型（`Binary`/`LargeBinary`/`BinaryView`）安全读出 -> DataFusion 现有的 schema adapter / casting 层将二进制数组 `cast` 为表 schema 声明的字符串类型（`Utf8View`/`Utf8`/`LargeUtf8`）-> Arrow 的 `cast` 内核执行严格 UTF-8 校验 ->
  - 合法 UTF-8（含多字节字符如 `'héllo'`）：零问题转换为目标字符串数组；
  - 非法 UTF-8（如 `0xff`）：立即返回安全的 `ArrowError::InvalidArgumentError("Encountered non UTF-8 data: ...")`，不再产生 UB，也不再出现 `WHERE binary_col = 'ok'` 静默放行非法数据的问题。

值得一提的是，这一改动使得顶层列和 struct 字段的行为与较新的 map value 字段行为完全统一（此前模块文档已说明 map children 就是走 validating cast 路径）。

## 4. 遇到的问题、权衡与演进过程

1. **为什么该分支目前标记为 `WIP`？**
   - 将 binary-to-string 强转从 Parquet reader 下移到 DataFusion 的后置 `cast` 层后，有几个潜在的连锁影响需要进一步评估与验证：
     1. **剪枝性能影响**：原先 reader 直接输出字符串，谓词直接作用于字符串列；改为先读 binary 再 cast 后，需要确保 `CAST(binary_col AS Utf8View)` 不破坏 Parquet row group 剪枝（这正是兄弟草稿分支 `perf-prune-binary-to-string-cast` 所解决的问题！）。
     2. **性能开销**：Arrow `cast(Binary -> Utf8)` 需要做一次 UTF-8 扫描校验（但在保证内存安全的前提下这是必需的，除非上游 `arrow-rs#11140` 在 reader 内做同样校验）。
     3. **存量测试与 `coerce_fields_by_name` 清理**：如果 `allow_binary_to_string` 参数已无调用方传入 `true`，正式提交前可能还需决定是移除该死参数还是保留，并检查全仓库所有依赖 `apply_file_schema_type_coercions` / `apply_file_schema_type_coercions_with_rle` 的测试与 RLE dictionary 交互。
2. **与上游 `arrow-rs#11140` 的关系**：
   即使上游最终在 `parquet-rs` 修复 `validate_utf8` 的判定条件，在 DataFusion 升级到包含修复的 `arrow-rs` 版本之前，DataFusion 侧仍需要此修复来立即消除现网 SIGSEGV / UB 风险。

## 5. Review 评论与社区讨论

- Issue `apache/datafusion#25509` 目前状态为 `OPEN`，尚无社区回复评论；该问题是在 Review `apache/datafusion#25342` 时发现的（`#25342` 将同类逻辑扩展到 map children，使更多查询落入此路径）。
- 本分支（`fix-25509-binary-as-string-invalid-utf8`）目前为本地 WIP 草稿，**尚未向上游提交 PR**。

## 6. 测试覆盖与性能验证

### 单元测试（`datafusion/datasource-parquet/src/schema_coercion.rs`）
- 更新已有测试，验证当 `enable_rle_to_dictionary = false` 且文件列为 `DataType::Binary`、表列为 `DataType::Utf8` 时，`apply_file_schema_type_coercions_with_rle` 返回 `None`（即不在 reader schema 阶段将 binary 变为 string）。

### 端到端集成测试（`datafusion/sqllogictest/test_files/parquet.slt`）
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

# English Report

## 1. Background & Problem Statement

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

### Root Cause

1. **Upstream `parquet-rs` bug (`apache/arrow-rs#11140`)**:
   In `parquet/src/arrow/array_reader/byte_array.rs:192`, `ByteArrayColumnValueDecoder::new` sets:
   ```rust
   let validate_utf8 = desc.converted_type() == ConvertedType::UTF8;
   ```
   A plain `BYTE_ARRAY` column lacks the `UTF8` logical annotation, so overriding the target Arrow schema via `ArrowReaderOptions::with_schema` does not trigger UTF-8 validation. In release builds, `OffsetBuffer::into_array` calls `ArrayDataBuilder::build_unchecked`, constructing an invalid string array that violates Rust's `&str` UTF-8 invariant.
2. **DataFusion trigger path**:
   `apply_file_schema_type_coercions_with_rle` in `datafusion/datasource-parquet/src/schema_coercion.rs` previously passed `true` for binary-to-string coercion into `coerce_fields_by_name`, causing the Parquet reader to construct string arrays directly without UTF-8 validation.

## 2. Overview of Key Changes

This WIP branch modifies **2 files** (+85 / -10 lines):

| File Path | Summary of Changes |
| --- | --- |
| `datafusion/datasource-parquet/src/schema_coercion.rs` | 1. Updated module and function docs referencing `arrow-rs#11140` and `datafusion#25509`, explaining why the schema handed to the Parquet reader must never coerce binary columns to strings;<br>2. Changed the 3rd argument of `coerce_fields_by_name` in `apply_file_schema_type_coercions_with_rle` from `true` to `false`;<br>3. Updated the unit test to assert `apply_file_schema_type_coercions_with_rle(..., false)` returns `None` for a `Binary` file field matching a `Utf8` table field |
| `datafusion/sqllogictest/test_files/parquet.slt` | Added end-to-end regression tests with invalid UTF-8 (`0xff`) across `Binary`, `LargeBinary`, `BinaryView`, plus valid multibyte UTF-8 (`'héllo'`), under both `schema_force_view_types = true` and `false` |

## 3. Solution Design & Implementation Details

### 3.1 Disabling Binary-to-String Coercion in the Parquet Reader Schema

In `apply_file_schema_type_coercions_with_rle`:
```rust
let fields = coerce_fields_by_name(
    table_schema.fields(),
    file_schema.fields(),
    false, // was: true
    enable_rle_to_dictionary,
)?;
```

### 3.2 Execution Flow (Before vs. After)

- **Before**: `Parquet BYTE_ARRAY` -> overridden to `Utf8`/`Utf8View`/`LargeUtf8` in reader schema -> `parquet-rs` skips UTF-8 validation & calls `build_unchecked` -> invalid Arrow string array -> UB / SIGSEGV downstream.
- **After**: `Parquet BYTE_ARRAY` -> read safely as `Binary`/`LargeBinary`/`BinaryView` -> DataFusion's schema-adaptation cast layer casts the binary array to the table's string type -> Arrow's cast kernel validates UTF-8 ->
  - Valid UTF-8 (including multibyte strings like `'héllo'`) succeeds cleanly.
  - Invalid UTF-8 (e.g., `0xff`) fails cleanly with `Encountered non UTF-8 data`, matching explicit `arrow_cast(b, 'Utf8')` and preventing invalid arrays from ever entering the plan.

This also unifies top-level and struct fields with map children, which already went through the validating cast path.

## 4. Challenges, Trade-offs & Evolution

1. **Why this branch is marked `WIP`**:
   - Moving binary-to-string conversion out of the Parquet reader into a post-read cast requires checking downstream interactions before upstream submission:
     1. **Pruning preservation**: Ensuring `CAST(binary_col AS Utf8View)` still allows Parquet row-group statistics pruning (addressed by the companion draft branch `perf-prune-binary-to-string-cast`).
     2. **Validation cost**: Arrow's `cast` validates UTF-8 bytes, which is inherently required for soundness.
     3. **Dead parameter / RLE cleanup**: Checking whether `coerce_fields_by_name`'s boolean parameter still has any `true` callers and verifying all RLE-to-dictionary coercion tests across the workspace.
2. **Relationship to `arrow-rs#11140`**:
   Even after `parquet-rs` fixes `validate_utf8` upstream, DataFusion needs a mitigation until it upgrades to a patched `arrow-rs` release.

## 5. Reviewer Comments & Discussion

- Upstream issue `apache/datafusion#25509` is currently `OPEN` with no comments yet; it was discovered while reviewing `apache/datafusion#25342`.
- This branch (`fix-25509-binary-as-string-invalid-utf8`) is a local WIP draft and has **not yet been submitted as an upstream PR**.

## 6. Test Coverage & Verification

### Unit Test (`datafusion/datasource-parquet/src/schema_coercion.rs`)
- Updated test asserting `apply_file_schema_type_coercions_with_rle(&table_schema, &file_schema, false)` returns `None` when `file_schema` has `Binary` and `table_schema` has `Utf8`.

### End-to-End SLT Tests (`datafusion/sqllogictest/test_files/parquet.slt`)
- Writes `invalid_utf8_binary.parquet` with `binary_col` (`Binary(0xff)`), `largebinary_col` (`LargeBinary(0xff)`), `binaryview_col` (`BinaryView(0xff)`), and `valid_col` (`Binary('héllo')`).
- **`invalid_utf8_view` (`binary_as_string = true`, default view types)**:
  - `SELECT binary_col`, `SELECT largebinary_col`, `SELECT binaryview_col`, `SELECT upper(binary_col)`, and `SELECT count(*) ... WHERE binary_col = 'ok'` all fail cleanly with `Encountered non.UTF-8 data`.
  - `SELECT arrow_typeof(valid_col), valid_col` returns `Utf8View` / `héllo`.
  - `SELECT count(*)` returns `1`.
- **`invalid_utf8_no_view` (`binary_as_string = true`, `schema_force_view_types = false`)**:
  - `SELECT binary_col` and `SELECT largebinary_col` fail with `Encountered non.UTF-8 data`.
  - `SELECT arrow_typeof(valid_col), valid_col` returns `Utf8` / `héllo`.
