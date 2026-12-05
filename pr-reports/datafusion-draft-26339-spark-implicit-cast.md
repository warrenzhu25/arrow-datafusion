# [Draft] fix(spark): accept implicitly cast arguments in `last_day`, `monthname`, `weekday`, `round`, and `unbase64`

| Field | Value |
| --- | --- |
| **Repository** | `apache/datafusion` |
| **Branch** | `fix-26339-spark-implicit-cast` (Local / Fork draft, not yet submitted upstream) |
| **Status** | Prepared Draft (3 local commits, unsubmitted) |
| **Linked Issues** | `apache/datafusion#26339` (`Closes #26339`) |
| **Changed Files & Diff Stats** | 10 files changed, +293 / -40 lines (cumulative across 3 commits; net diff: 10 files) |
| **Commits** | 1. `9889e0dd16` — `fix(spark): accept implicitly cast arguments in last_day, monthname, weekday, round and unbase64` (2026-10-16 15:44:09 UTC)<br>2. `3761d6c0d4` — `fix(spark): keep LargeBinary result for LargeUtf8 in unbase64, add coverage` (2026-10-16 16:12:28 UTC)<br>3. `1a45c70d01` — `test(spark): document last_day time zone behavior for zoned timestamps` (2026-10-16 16:17:58 UTC) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

在 Apache Spark 中，SQL 函数的类型系统支持较宽松的隐式类型转换（implicit casting）。对于部分日期时间、数学及字符串/编码函数，Spark 会在求值前将入参隐式转换为目标类型：

- `last_day(expr)`：Spark 将参数隐式转换为 `DATE`，因此除 `DATE` 外还接受 `STRING`（`Utf8`、`LargeUtf8`、`Utf8View`）和 `TIMESTAMP`。
- `monthname(expr)` 和 `weekday(expr)`：同样将参数隐式转换为 `DATE`，在 DataFusion 之前只允许 `TIMESTAMP` 隐式转为 `DATE`，拒绝了 `STRING` 参数。
- `round(expr[, scale])`：Spark 会将 `STRING` 隐式转换为 `DOUBLE`（`Float64`）后再执行舍入；DataFusion 之前的 `SparkRound` 仅允许 `Numeric` 隐式转 `Float64`，传入字符串时会报 `Function 'round' failed to match any signature`。
- `unbase64(expr)`：Spark 会将入参（包括数值类型 `Int32`、`Int64` 等）隐式转换为 `STRING` 后再进行 Base64 解码；而 DataFusion 之前的 `SparkUnBase64` 仅允许 `Binary` 和 `String`（转 `Binary`），传入整数等数值类型会报 `Function 'unbase64' requires Binary, but received Int32`。

Issue `apache/datafusion#26339` 跟踪了这五个 Spark 兼容 UDF 缺少隐式类型转换的问题。为了提升 `datafusion-spark` 与 Apache Spark 的 SQL 语义兼容性，需要更新它们的 `Signature` 定义，并妥善处理简化（`simplify`）阶段的类型转换及返回类型推导。

## 2. 核心改动总览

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

## 3. 解决方案与实现细节

### 3.1 日期时间函数：`SparkLastDay`、`SparkMonthName`、`SparkWeekDay`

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

### 3.2 数学函数：`SparkRound`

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

### 3.3 Base64 解码：`SparkUnBase64`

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

## 4. 遇到的问题、权衡与演进过程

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

## 5. Review 评论与社区讨论

本分支（`fix-26339-spark-implicit-cast`）目前为本地/Fork 准备好的草稿分支，**尚未向上游提交 PR**，因此暂无社区 Review 评论。

## 6. 测试覆盖与性能验证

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

# English Report

## 1. Background & Problem Statement

Apache Spark performs permissive implicit type casting on arguments to many built-in SQL functions before evaluation:

- `last_day(expr)`: Spark casts the argument to `DATE`, accepting `STRING` (`Utf8`, `LargeUtf8`, `Utf8View`) and `TIMESTAMP` in addition to `DATE`.
- `monthname(expr)` and `weekday(expr)`: Spark likewise casts the argument to `DATE`; DataFusion previously allowed only `TIMESTAMP` -> `DATE` coercion and rejected `STRING`.
- `round(expr[, scale])`: Spark implicitly casts `STRING` to `DOUBLE` (`Float64`); DataFusion's `SparkRound` previously only coerced `Numeric` to `Float64`, rejecting string inputs with `Function 'round' failed to match any signature`.
- `unbase64(expr)`: Spark casts inputs (including numeric types such as `Int32` and `Int64`) to `STRING` before Base64 decoding; DataFusion's `SparkUnBase64` previously only accepted `Binary` and `String` (coerced to `Binary`), failing on numeric inputs with `Function 'unbase64' requires Binary, but received Int32`.

Issue `apache/datafusion#26339` tracks these missing implicit casts across the five Spark-compatible scalar UDFs in `datafusion-spark`.

## 2. Overview of Key Changes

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

## 3. Solution Design & Implementation Details

### 3.1 Datetime UDFs: `SparkLastDay`, `SparkMonthName`, `SparkWeekDay`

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

### 3.2 Math UDF: `SparkRound`

- **Before**: `float64` coercion only listed `vec![TypeSignatureClass::Numeric]`.
- **After**: `vec![TypeSignatureClass::Numeric, TypeSignatureClass::Native(logical_string())]` with target `NativeType::Float64`.
- Both 1-argument (`round('1.5')`) and 2-argument (`round('3.14159', 2)`) string calls coerce to `Float64` and return `Float64`, while unsupported types like `Boolean` continue to fail planning.

### 3.3 Base64 Decoding: `SparkUnBase64`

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

## 4. Challenges, Trade-offs & Evolution

The 3-commit history shows iterative refinement of edge cases:

1. **Commit 1 (`9889e0dd16`)**: Initial implementation updating signatures for all 5 UDFs, adding `simplify` string-to-binary casting in `SparkUnBase64`, and adding baseline `.slt` coverage.
2. **Commit 2 (`3761d6c0d4`)**: Fixed `SparkUnBase64` to preserve `LargeBinary` output for `LargeUtf8` inputs (mapping `Utf8 -> Binary`, `LargeUtf8 -> LargeBinary`, `Utf8View -> BinaryView` in `simplify` and updating `return_field_from_args`), and expanded test coverage in `last_day.slt`, `round.slt`, and `base64.slt`.
3. **Commit 3 (`1a45c70d01`)**: Added an explicit test and comment in `last_day.slt` documenting zoned timestamp behavior.

**Documented Spark vs. DataFusion behavioral differences (intentionally left to DataFusion's standard cast/decode semantics)**:
- **Invalid string literals**: With ANSI mode off, Spark returns `NULL` for `last_day('foo')`, `monthname('not-a-date')`, `weekday('not-a-date')`, and `round('hello')`; DataFusion's cast returns an error.
- **Permissive date strings**: Spark accepts `'2016-02'` and padded `' 2016-02-07 '`; DataFusion's string-to-`Date32` cast is stricter and errors.
- **Zoned timestamps in `last_day`**: For `'2024-01-31 23:00:00'` in `America/New_York`, Spark converts the instant to the session time zone (UTC -> `2024-02-29`), whereas DataFusion uses the timestamp's own time zone (`2024-01-31`).
- **Unpadded Base64**: `unbase64(12::integer)` returns `0xd7` in Spark, while DataFusion's `base64pad` decoder rejects unpadded input (`Failed to decode value using base64pad`).

## 5. Reviewer Comments & Discussion

This branch (`fix-26339-spark-implicit-cast`) is a prepared local/fork draft and has **not yet been submitted as an upstream PR**, so there are no community review comments yet.

## 6. Test Coverage & Verification

All changes are verified via SQL Logic Tests under `datafusion/sqllogictest/test_files/spark/`:

- **`last_day.slt`**: Scalar & column `STRING` inputs (`Utf8`, `LargeUtf8`, `Utf8View`, `'2016-02-07 01:02:03'`, `'2016-02-07T01:02:03'`, `'2016-2-7'`, `null::string`), naive and zoned `Timestamp` inputs, and error assertions (`'foo'`, `'2016-02'`, `' 2016-02-07 '`, `'2016-02-31'::string`, `123`, wrong arity).
- **`monthname.slt` & `weekday.slt`**: `Utf8`, `LargeUtf8`, `Utf8View`, `null::string`, multi-row `VALUES` column inputs, and `'not-a-date'` cast error.
- **`round.slt`**: 1-arg and 2-arg string inputs, negative values, `LargeUtf8`, `Utf8View`, `VALUES` column input, scientific notation `'1e3'`, `null::varchar`, `arrow_typeof(round('1.5')) == Float64`, and `'hello'::varchar` cast error.
- **`base64.slt`**: `LargeUtf8` -> `LargeBinary` (value + `arrow_typeof`), `Utf8View` -> `Binary` (value + `arrow_typeof`), `1234::integer` -> `d76df8`, `12345678::bigint` -> `d76df8e7aefc`, `null::integer` -> `NULL`, and `12::integer` unpadded decode error.
- **Performance**: Coercions are resolved entirely during planning (`TypeCoercion` / `ExprSimplifier`) into standard Arrow casts, adding zero overhead when inputs already match the target type.
