# Comet Draft PR Report: Report Split Classloader Instead of Version Mismatch on `NoClassDefFoundError`

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `delta-classloader-warning` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | None |
| **Commits** | 1 commit: `b1c2b7a47d5148651e124a7b53451a2c1d8825ef` — `fix(delta): report split classloader instead of version mismatch on NoClassDefFoundError` |
| **Changed Files & Diff Stats** | 4 files changed, 89 insertions(+), 10 deletions(-) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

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

## 2. 核心改动总览

| 文件路径 | 变更类型 | 变更行数 | 核心职责 |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/ContribServices.scala` | 修改 | +10 / -3 | 在 `LinkageError` 分支前新增 `case e: NoClassDefFoundError`，输出缺失类名并提示 Split ClassLoader 或版本不匹配 |
| `spark/src/main/scala/org/apache/comet/rules/CometScanContrib.scala` | 修改 | +11 / -1 | 在 `offer` 中优先捕获 `NoClassDefFoundError` 与 `ClassNotFoundException`，输出缺失类名与 `--packages`/`--jars` vs `extraClassPath` 提示 |
| `docs/source/user-guide/latest/delta.md` | 修改 | +9 / -3 | 明确文档要求三个 jar 必须位于同一 ClassLoader，并给出 `extraClassPath` 示例与 `--packages`/`--jars` 避坑说明 |
| `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` | 修改 | +59 / -3 | 更新现有日志断言并新增 `MissingClassScanContrib` / `ClassNotFoundScanContrib` 单元测试覆盖 V1/V2 钩子 |

## 3. 解决方案与实现细节

### 3.1 `ContribServices.scala` 中的 `NoClassDefFoundError` 细分处理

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

### 3.2 `CometScanContrib.scala` 中 `offer` 的异常捕获顺序调整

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

### 3.3 用户文档更新（`docs/source/user-guide/latest/delta.md`）

更新启用原生 Delta 扫描的第 1 条前提条件：
- 明确要求 `comet-contrib-delta-spark` 必须与 `comet-spark` 和 `delta-spark` 位于**同一个 ClassLoader** 上（例如三者全部配置在 `spark.driver.extraClassPath` 和 `spark.executor.extraClassPath`）。
- 明确说明若将 `comet-spark` 与 contrib jar 放在 `extraClassPath` 而通过 `--packages` 或 `--jars` 引入 `delta-spark`，Delta 会被加载到子 ClassLoader 中，导致 Comet 不可见并以 `NoClassDefFoundError` 回退。

## 4. 遇到的问题、权衡与演进过程

- **为什么在 `ContribServices` 中仍保留“或版本不匹配”的措辞，而在 `CometScanContrib.offer` 中不提版本不匹配？**
  - 在 `ServiceLoader` 加载 provider 类本身时，若 contrib jar 针对旧版/新版 Comet 或 Spark 编译且父接口被重命名或移除，确实会抛出 `NoClassDefFoundError`，因此 `ContribServices` 同时列出 Split ClassLoader 与版本不匹配两种可能。
  - 在 `CometScanContrib.offer` 阶段，provider 本身已经成功加载并实现了 `CometScanContrib` 接口，此时在检查扫描计划时触发 `NoClassDefFoundError` 或 `ClassNotFoundException`，几乎总是因为外部依赖（如 `delta-spark`）位于子 ClassLoader 中不可见；若继续提示“built against a different version”，反而会误导用户去重新编译 contrib jar。
- **兼容性与容错边界**：
  本改动完全不改变回退控制流——出现异常时仍然返回 `None` 并让后续 contrib handler 或 Comet 内置扫描接管，不会导致查询失败，也不吞掉 `OutOfMemoryError` / `StackOverflowError` 等致命 JVM 错误。

## 5. Review 评论与社区讨论

- 当前分支 `delta-classloader-warning` 为本地已准备的草稿分支，尚未提交上游 PR，暂无社区 Review 评论。

## 6. 测试覆盖与性能验证

所有测试均在 `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` 中完成（通过自定义 Log4j2 appender `withCapturedLogEvents` 精确校验日志内容）：

1. **更新 `ContribServices` 既有测试**：验证加载缺失父接口的 provider 时，捕获到的告警同时包含 `NoClassDefFoundError`、缺失类名 `"org/apache/comet/rules/MissingContribInterface"` 以及 `"classloader"`。
2. **加强 `VersionSkewedScanContrib` 既有测试**：针对抛出 `NoSuchMethodError` 的场景，额外断言日志包含 `"built against a different version"`，确认真正的二进制版本不匹配告警未受回归影响。
3. **新增测试：`NoClassDefFoundError and ClassNotFoundException log a classloader warning naming the missing class instead of claiming a version mismatch`**：
   - 新增测试桩 `MissingClassScanContrib(missingClass)`（V1/V2 均抛出 `NoClassDefFoundError`）和 `ClassNotFoundScanContrib(missingClass)`（V1/V2 均抛出 `ClassNotFoundException`），以 `"org/apache/spark/sql/delta/DeltaParquetFileFormat"` 作为缺失类名。
   - 验证在 `Seq(contrib, new ClaimingScanContrib)` 链中，`offerV1` 和 `offerV2` 均能跳过异常 handler 并由 `ClaimingScanContrib` 成功接管（返回 `ClaimedByV1` / `ClaimedByV2`）。
   - 验证两种异常在 V1/V2 共产生 2 条告警，每条均包含：contrib 类名、异常类名、缺失类名、`"classloader"`、`" --packages"`，且**不包含** `"built against a different version"`。

---

# English Report

## 1. Background & Problem Statement

When deploying Comet's experimental native Delta scan (`comet-contrib-delta-spark`), a common classpath pitfall occurs when users place `comet-spark` and `comet-contrib-delta-spark` on `spark.driver.extraClassPath` / `spark.executor.extraClassPath` while supplying `delta-spark` via `--packages` or `--jars`. Spark loads `--packages`/`--jars` in a child classloader that is invisible to the parent classloader that loaded Comet.

At runtime, this causes `NoClassDefFoundError` (during class linking) or `ClassNotFoundException` (during reflective lookup) when referencing Delta classes such as `org/apache/spark/sql/delta/DeltaParquetFileFormat`:
1. In `ContribServices`, `NoClassDefFoundError` fell into the generic `LinkageError` handler, logging a misleading version-mismatch warning.
2. In `CometScanContrib.offer`, `NoClassDefFoundError` likewise fell into `LinkageError` (claiming the jar was "built against a different version"), while `ClassNotFoundException` fell into `NonFatal` with a generic error message that neither named the missing class nor pointed to the split classloader.
3. `docs/source/user-guide/latest/delta.md` only mentioned putting the contrib jar on the classpath alongside `delta-spark`, without warning about classloader isolation.

## 2. Overview of Key Changes

| File Path | Change Type | Diff Stats | Summary |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/ContribServices.scala` | Modified | +10 / -3 | Added dedicated `NoClassDefFoundError` case before `LinkageError`, naming the missing class and explaining split classloader / version skew |
| `spark/src/main/scala/org/apache/comet/rules/CometScanContrib.scala` | Modified | +11 / -1 | Added dedicated `NoClassDefFoundError | ClassNotFoundException` case before `NonFatal` and `LinkageError` in `offer` |
| `docs/source/user-guide/latest/delta.md` | Modified | +9 / -3 | Documented the same-classloader requirement (`extraClassPath`) and warned against mixing `extraClassPath` with `--packages`/`--jars` |
| `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` | Modified | +59 / -3 | Updated existing log assertions and added `MissingClassScanContrib` / `ClassNotFoundScanContrib` tests covering both V1 and V2 hooks |

## 3. Solution Design & Implementation Details

### 3.1 `ContribServices.scala`

Added a `case e: NoClassDefFoundError =>` handler ahead of `case e: LinkageError =>`:
- Extracts `val missing = Option(e.getMessage).filter(_.nonEmpty).getOrElse("<unknown>")`.
- Logs a warning naming the service (`${service.getSimpleName}`), error class, and missing class, explaining that the class is not visible from Comet's classloader (e.g., dependency via `--packages`/`--jars` while Comet is on `extraClassPath`), or the contrib jar was built against a different Comet/Spark version.
- Continues skipping only the failing provider so other providers and scans remain unaffected.

### 3.2 `CometScanContrib.scala`

In `CometScanContrib.offer(contrib: CometScanContrib): Option[SparkPlan]`, added a dedicated catch arm **before both `NonFatal(e)` and `LinkageError`**:
- Matches `case e @ (_: NoClassDefFoundError | _: ClassNotFoundException) =>`.
- Ordering is critical because `ClassNotFoundException` matches `NonFatal` and `NoClassDefFoundError` is a subclass of `LinkageError`.
- Logs a warning naming the contrib handler class, exception class, and missing class, explicitly pointing out the `--packages`/`--jars` vs. `extraClassPath` split-classloader scenario, and returns `None` so Comet falls through to subsequent contribs or built-in handling.
- Updated the `LinkageError` comment to cite `NoSuchMethodError`, `AbstractMethodError`, or sibling linkage errors for true version-skewed contrib jars.

### 3.3 Documentation (`docs/source/user-guide/latest/delta.md`)

Updated requirement #1 to state that `comet-contrib-delta-spark`, `comet-spark`, and `delta-spark` must be on the **same classloader** (for example, all three on `spark.driver.extraClassPath` and `spark.executor.extraClassPath`), and explicitly noted that adding `delta-spark` via `--packages` or `--jars` loads it in a child classloader that Comet cannot see, causing fallback with `NoClassDefFoundError`.

## 4. Challenges, Trade-offs & Evolution

- **Distinguishing provider loading vs. scan-time invocation**: At `ServiceLoader` load time (`ContribServices`), a `NoClassDefFoundError` can legitimately stem from either a split classloader or a missing superclass/interface due to Comet/Spark version skew, so both causes are mentioned. Once a `CometScanContrib` provider is already instantiated and running `tryTransformV1`/`tryTransformV2`, a `NoClassDefFoundError` or `ClassNotFoundException` for a third-party class (like Delta) almost certainly indicates a split classloader; suppressing the misleading `"built against a different version"` claim prevents users from wasting time rebuilding jars.
- **Unchanged fault-containment semantics**: Queries never fail because of a misconfigured contrib jar; the failing contrib simply declines (`None`), while fatal JVM errors (`OutOfMemoryError`, `StackOverflowError`) remain uncaught.

## 5. Reviewer Comments & Discussion

- This branch (`delta-classloader-warning`) is prepared locally and has not yet been submitted as an upstream PR to `apache/datafusion-comet`, so there are no upstream review comments yet.

## 6. Test Coverage & Verification

All verification lives in `spark/src/test/scala/org/apache/comet/rules/CometScanContribSuite.scala` using `withCapturedLogEvents`:

1. **Updated `ContribServices` provider-loading test**: Asserts the logged warning includes `NoClassDefFoundError`, `"org/apache/comet/rules/MissingContribInterface"`, and `"classloader"`.
2. **Tightened `VersionSkewedScanContrib` test**: Asserts that `NoSuchMethodError` still logs `"built against a different version"` for both V1 and V2 hooks.
3. **New test: `NoClassDefFoundError and ClassNotFoundException log a classloader warning naming the missing class instead of claiming a version mismatch`**:
   - Introduces test stubs `MissingClassScanContrib` (throws `NoClassDefFoundError`) and `ClassNotFoundScanContrib` (throws `ClassNotFoundException`) with `"org/apache/spark/sql/delta/DeltaParquetFileFormat"`.
   - Verifies both `offerV1` and `offerV2` gracefully decline and allow a trailing `ClaimingScanContrib` to claim the scan (`ClaimedByV1` / `ClaimedByV2`).
   - Asserts both warnings contain the contrib class name, error class name, missing class name, `"classloader"`, and `"--packages"`, and do **not** contain `"built against a different version"`.
