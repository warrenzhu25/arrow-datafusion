# Comet Draft PR Report: Allow Native Delta Scans on Single-Container ADLS Gen2 Tables

| Field | Value |
| :--- | :--- |
| **Repository** | `apache/datafusion-comet` |
| **Local / Fork Branch** | `delta-abfs-single-container` |
| **Status** | Prepared / Not Yet Submitted (本地已准备，尚未提交上游 PR) |
| **Linked Issues** | None |
| **Commits** | 1 commit: `833734e0e35a95e79f6489821183e9b2fefe57eb` — `fix(delta): allow native Delta scans on single-container ADLS Gen2 tables` |
| **Changed Files & Diff Stats** | 6 files changed, 215 insertions(+), 59 deletions(-) |

---

# 中文报告 (Chinese Report)

## 1. 背景与要解决的问题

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

## 2. 核心改动总览

| 文件路径 | 变更类型 | 变更行数 | 核心职责 |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/objectstore/NativeConfig.scala` | 修改 | +26 / -10 | 抽取 `private[comet] def abfsStoreReason`，开放 `private[comet] def isAbfs`，让 `extractScanObjectStoreOptions` 复用同一校验逻辑 |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/DeltaScanSupport.scala` | 修改 | +22 / -13 | 在 `userInfoBearingAuthorityReason` 中豁免 ABFS；在 `declineReason` 中新增 `NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)` 校验 |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/CometDeltaNativeScan.scala` | 修改 | +12 / -11 | 合并额外对象存储配置（DV / 表根目录）时过滤掉 ABFS URI，避免覆盖或重复解析已由 `extractScanObjectStoreOptions` 确定的 ABFS 全局配置 |
| `native/core/src/execution/planner/delta_spark_scan.rs` | 修改 | +5 / -4 | 更新 `ObjectStoreAuthority` 的文档注释，使之与更新后的 JVM 侧准入不变量保持一致 |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/CometDeltaAbfsSuite.scala` | 新增 | +102 / -0 | 新增端到端规划测试套件，使用 `FakeAbfsFileSystem` 验证单 container Delta 表、带 DV 的表以及不支持的 `Custom` auth 回退行为 |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/DeltaScanContribSuite.scala` | 修改 | +48 / -21 | 更新原有 `userInfoBearingAuthorityReason` 单元测试并新增 `abfsStoreReason` 边界场景测试 |

## 3. 解决方案与实现细节

### 3.1 抽取可复用的 ABFS 单 Store 校验（`NativeConfig.scala`）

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

### 3.2 放行单 Container ABFS，拦截跨 Container 与非 ABFS Userinfo（`DeltaScanSupport.scala`）

1. **`userInfoBearingAuthorityReason(uris: Seq[URI])`**：
   - **改动前**：`uris.filter(uri => uriUserInfo(uri).nonEmpty)` 拒绝所有含 `userinfo` 的 URI。
   - **改动后**：`uris.filter(uri => !NativeConfig.isAbfs(uri) && uriUserInfo(uri).nonEmpty)`。ABFS 因 Native 保留 container 在 store key 中而获得豁免；非 ABFS 协议（如 `s3a://user@bucket`、`gs://user@bucket`、`wasbs://container@account...`）仍被拒绝，提示信息更新为 `"userinfo outside ABFS"`。
2. **`declineReason` 检查顺序**：
   - 第一步：`userInfoBearingAuthorityReason(dataFileUris ++ dvUris)`，过滤所有非 ABFS 的 `userinfo` 路径。
   - 第二步（新增）：`NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)`。**关键点在于将 `rootUris` 一并纳入校验**：因为相对路径的 Deletion Vector 是在表根目录（table root）下解析的，且 ABFS 认证配置是通过全局 key（`fs.azure.*`、`comet.azure.*`）下发给 Native 的，因此数据文件、DV 文件和表根目录三者必须全部位于同一个 ABFS container 和存储账号下。
   - 第三步：`multiStoreReason(dataFileUris)`。

### 3.3 避免重复合并 ABFS 对象存储配置（`CometDeltaNativeScan.scala`）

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

### 3.4 同步 Native 侧文档注释（`delta_spark_scan.rs`）

`native/core/src/execution/planner/delta_spark_scan.rs` 中 `type ObjectStoreAuthority = (String, String, String, Option<u16>)` 的注释同步更新，说明 JVM 侧在 `multiStoreReason` 之前已分别通过 `userInfoBearingAuthorityReason`（非 ABFS）和 `NativeConfig.abfsStoreReason`（ABFS 原始 authority 精确匹配）把关，从而保证 JVM 侧的优雅回退（decline）始终先于 Native 侧的报错（error）触发。

## 4. 遇到的问题、权衡与演进过程

- **为什么不能仅在 `userInfoBearingAuthorityReason` 中简单豁免 ABFS？**
  仅仅豁免 ABFS 会导致两种遗漏：（1）Delta 表的 `dataFileUris` 和 `dvUris` / `rootUris` 分属不同 container 或不同存储账号（例如浅克隆 shallow clone 场景），而 `extractScanObjectStoreOptions` 只接收 `dataFileUris`，看不到 `dvUris` 和 `rootUris`；（2）`CometDeltaNativeScan` 后续合并 `storeUris(dvDescriptors, tableRootPath, firstFileUri)` 时会对 ABFS URI 再次调用 `mergedObjectStoreOptions`，破坏 `AbfsAuthResolver` 解析出的全局 Azure 选项。本改动通过将 `abfsStoreReason` 抽取到 `NativeConfig` 并在 `DeltaScanSupport.declineReason` 中覆盖 `dataFileUris ++ dvUris ++ rootUris`，同时在 `CometDeltaNativeScan` 中过滤 `extraUris`，完整闭合了这两处缺口。
- **为什么只放行单 container 而不支持多 container ABFS？**
  Azure 配置在 Comet/Hadoop 中不是按账号/container 隔离前缀的（WASB 拷贝 `fs.azure.*`，ABFS 转发 `comet.azure.*` 标记及全局 `fs.azure.*` 键），单次扫描只能安全携带一套 ABFS 认证上下文。因此将范围限制在“数据文件、DV 与表根目录同属一个 container 和账号”是最稳妥、无歧义的边界。
- **离线测试权衡**：
  由于 CI 无法连接真实 Azure 存储，新增的 `CometDeltaAbfsSuite` 使用 `FakeAbfsFileSystem` 配合测试 classpath 上的 `hadoop-azure` 离线解析 SharedKey / Custom auth，并仅执行到 `df.queryExecution.executedPlan` 验证扫描被 Native 接管（不真正触发向 Azure 发请求的 Native 执行），在自定义认证回退用例中则完整验证了 Spark 执行结果和回退原因。

## 5. Review 评论与社区讨论

- 当前分支 `delta-abfs-single-container` 处于本地已准备状态，尚未向上游 `apache/datafusion-comet` 提交 PR，暂无社区 Review 评论。

## 6. 测试覆盖与性能验证

### 新增测试：`CometDeltaAbfsSuite.scala`
基于 `CometDeltaTestBase`，配置 `spark.hadoop.fs.abfss.impl = FakeAbfsFileSystem` 及 `fs.azure.account.key.accta.dfs.core.windows.net = a2V5LWE=`：
1. **`native Delta scan claims a table in one ABFS container`**：在单 container 路径 `abfss://data@accta.dfs.core.windows.net/...` 上规划普通 Delta 表扫描，断言 `deltaNativeScans(df).size == 1` 且 `ExtendedExplainInfo` 中不含 `"userinfo"` 或 `"ABFS"` 回退原因。
2. **`native Delta scan claims a table with deletion vectors in one ABFS container`**：开启 `delta.enableDeletionVectors=true` 并执行 `DELETE` 生成 Deletion Vector，验证同一 container 下带 DV 的 Delta 表同样被原生扫描接管，无 `"userinfo"` / `"ABFS"` 回退原因。
3. **`native Delta scan with a Custom ABFS auth type falls back to Spark`**：配置 `fs.azure.account.auth.type.accta.dfs.core.windows.net = Custom`，通过 `checkSparkAnswerAndFallbackReason(df, "auth type Custom")` 验证正确回退到 Spark 且 `deltaNativeScans(df).isEmpty`。

### 更新与新增单元测试：`DeltaScanContribSuite.scala`
1. 更新既有 `multiStoreReason` 同 container 用例：断言 `DeltaScanSupport.userInfoBearingAuthorityReason(sameContainer).isEmpty`。
2. **`userInfoBearingAuthorityReason passes ABFS paths, whose userinfo is the container`**：验证 `abfss`、`abfs`、`ABFSS` 三种大小写 scheme 均通过检查。
3. **`userInfoBearingAuthorityReason still declines userinfo outside ABFS`**：验证 `s3a://user@bucket/...`、`gs://user@bucket/...`、`wasbs://container@account.blob.core.windows.net/...` 仍被拒绝，报错包含 `"userinfo outside ABFS"` 且不误报同批次中的合法 `abfss://data@...`。
4. **`abfsStoreReason passes data files, deletion vectors and table root in one container`**：验证数据文件、DV 和表根目录在同一 container 时返回 `None`。
5. **`abfsStoreReason declines a deletion vector or table root in another container, or beside another scheme`**：覆盖 4 种非法组合——跨 container 的 DV、跨 container 的表根目录、跨 storage account 的表根目录（均匹配 `"more than one container or account"`），以及表根目录在 `s3a://` 上（匹配 `"mixes ABFS and other file systems"`）。

---

# English Report

## 1. Background & Problem Statement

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

## 2. Overview of Key Changes

| File Path | Change Type | Diff Stats | Summary |
| :--- | :--- | :--- | :--- |
| `spark/src/main/scala/org/apache/comet/objectstore/NativeConfig.scala` | Modified | +26 / -10 | Extracted `private[comet] def abfsStoreReason`, widened `isAbfs` to `private[comet]`, and reused `abfsStoreReason` in `extractScanObjectStoreOptions` |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/DeltaScanSupport.scala` | Modified | +22 / -13 | Exempted ABFS in `userInfoBearingAuthorityReason`; added `NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)` gate in `declineReason` |
| `contrib/delta-spark/src/main/scala/org/apache/comet/contrib/delta/CometDeltaNativeScan.scala` | Modified | +12 / -11 | Filtered out ABFS URIs before calling `mergedObjectStoreOptions` on extra store URIs (DVs and table root) |
| `native/core/src/execution/planner/delta_spark_scan.rs` | Modified | +5 / -4 | Updated `ObjectStoreAuthority` doc comment to reflect the new JVM-side ABFS invariant |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/CometDeltaAbfsSuite.scala` | Added | +102 / -0 | Added planning test suite using `FakeAbfsFileSystem` for single-container tables, tables with deletion vectors, and `Custom` ABFS auth fallback |
| `contrib/delta-spark/src/test/scala/org/apache/comet/contrib/delta/DeltaScanContribSuite.scala` | Modified | +48 / -21 | Updated existing userinfo tests and added unit tests for `userInfoBearingAuthorityReason` and `abfsStoreReason` |

## 3. Solution Design & Implementation Details

### 3.1 Reusable ABFS Single-Store Validation (`NativeConfig.scala`)

The ABFS consistency check previously inlined inside `NativeConfig.extractScanObjectStoreOptions` is extracted into `private[comet] def abfsStoreReason(uris: Iterable[URI]): Option[String]`, and `isAbfs(uri: URI)` is widened from `private` to `private[comet]`:
- Returns `None` for empty inputs.
- Compares every subsequent URI against the first URI:
  - Rejects mixed filesystems (`isAbfs(uri) != firstIsAbfs`) with `"Native scan does not support a scan that mixes ABFS and other file systems (...)"`.
  - Rejects ABFS URIs whose container or storage account differs (checking raw userinfo/authority via `displayAuthority`, accounting for Hadoop treating the entire userinfo including password as the container) with `"Native scan does not support ABFS files from more than one container or account (...)"`.
- `extractScanObjectStoreOptions` now calls `abfsStoreReason(uris)` first, and if `isAbfs(first)` holds, resolves credentials via `AbfsAuthResolver.resolve(hadoopConf, first)` and `AbfsAuthResolver.nativeFallbackReason(first, outcome)`.

### 3.2 Gating in `DeltaScanSupport.scala`

1. **`userInfoBearingAuthorityReason`**: Updated filter from `uri => uriUserInfo(uri).nonEmpty` to `uri => !NativeConfig.isAbfs(uri) && uriUserInfo(uri).nonEmpty`, and updated the decline message to specify `"userinfo outside ABFS"`.
2. **`declineReason` ordering**:
   - Runs `userInfoBearingAuthorityReason(dataFileUris ++ dvUris)` first.
   - Immediately runs `NativeConfig.abfsStoreReason(dataFileUris ++ dvUris ++ rootUris)` before `multiStoreReason(dataFileUris)`. Including `rootUris` is essential because relative deletion vectors resolve against the table root, and ABFS credentials are forwarded under global keys (`fs.azure.*`, `comet.azure.*`) for a single container/account.

### 3.3 Skipping Redundant ABFS Option Merging (`CometDeltaNativeScan.scala`)

After `extractScanObjectStoreOptions(hadoopConf, dataFileUris)` populates the primary store options, `CometDeltaNativeScan` previously merged options from `storeUris(dvDescriptors, tableRootPath, firstFileUri)` unconditionally. It now filters out ABFS URIs (`filterNot(NativeConfig.isAbfs)`) and only calls `mergedObjectStoreOptions` when `extraUris.nonEmpty`. Because `declineReason` guarantees that data files, DVs, and table root share one ABFS container, all required Azure options are already resolved and must not be overwritten.

### 3.4 Native Documentation Alignment (`delta_spark_scan.rs`)

Updated the doc comment on `type ObjectStoreAuthority = (String, String, String, Option<u16>)` to note that before `multiStoreReason`, the JVM side declines non-ABFS userinfo-bearing URIs (`userInfoBearingAuthorityReason`) and ABFS scans whose raw authorities differ (`NativeConfig.abfsStoreReason`), preserving the invariant that the JVM decline gate fires before the native error check.

## 4. Challenges, Trade-offs & Evolution

- **Covering all three URI sources (`dataFileUris`, `dvUris`, `rootUris`)**: Exempting ABFS in `userInfoBearingAuthorityReason` alone would have missed shallow-clone or cross-container setups where data files sit in one container while DVs or the table root sit in another, because `extractScanObjectStoreOptions` only inspects `dataFileUris`. Sharing `NativeConfig.abfsStoreReason` across both `DeltaScanSupport` (over all three URI sets) and `NativeConfig` closes that gap cleanly.
- **Global Azure option keys**: Unlike S3/GCS options that are scoped by scheme prefix and idempotent to merge, Azure options are forwarded under global `fs.azure.*` and `comet.azure.*` keys. Restricting native Delta ABFS scans to a single container and account avoids any credential cross-contamination while unblocking the vast majority of ADLS Gen2 Delta workloads.
- **Offline testability**: `CometDeltaAbfsSuite` uses `FakeAbfsFileSystem` and offline `hadoop-azure` auth resolution, verifying physical planning (`df.queryExecution.executedPlan`) for claimed scans without issuing network requests to Azure, while running full query verification for the `Custom` auth fallback case.

## 5. Reviewer Comments & Discussion

- This branch (`delta-abfs-single-container`) is prepared locally and has not yet been submitted as an upstream PR to `apache/datafusion-comet`, so there are no upstream review comments yet.

## 6. Test Coverage & Verification

### New Test Suite: `CometDeltaAbfsSuite.scala`
Extends `CometDeltaTestBase` with `spark.hadoop.fs.abfss.impl = FakeAbfsFileSystem` and SharedKey config `fs.azure.account.key.accta.dfs.core.windows.net`:
1. **`native Delta scan claims a table in one ABFS container`**: Plans a Delta scan on `abfss://data@accta.dfs.core.windows.net/...`, asserting `deltaNativeScans(df).size == 1` and no `"userinfo"` or `"ABFS"` fallback reasons in `ExtendedExplainInfo`.
2. **`native Delta scan claims a table with deletion vectors in one ABFS container`**: Enables `delta.enableDeletionVectors = true`, deletes rows to materialize a DV in the same container, and asserts the scan is claimed natively without `"userinfo"` or `"ABFS"` fallback reasons.
3. **`native Delta scan with a Custom ABFS auth type falls back to Spark`**: Sets `fs.azure.account.auth.type.accta.dfs.core.windows.net = Custom` and verifies via `checkSparkAnswerAndFallbackReason(df, "auth type Custom")` and `deltaNativeScans(df).isEmpty`.

### Updated & Added Unit Tests: `DeltaScanContribSuite.scala`
1. Updated the same-container `multiStoreReason` test to assert `DeltaScanSupport.userInfoBearingAuthorityReason(sameContainer).isEmpty`.
2. **`userInfoBearingAuthorityReason passes ABFS paths, whose userinfo is the container`**: Checks `abfss`, `abfs`, and `ABFSS`.
3. **`userInfoBearingAuthorityReason still declines userinfo outside ABFS`**: Checks `s3a://user@bucket/...`, `gs://user@bucket/...`, and `wasbs://container@account.blob.core.windows.net/...` paired with an `abfss://` URI, verifying `"userinfo outside ABFS"` is reported and the valid `abfss://` container is not flagged.
4. **`abfsStoreReason passes data files, deletion vectors and table root in one container`**: Verifies all three URI kinds in one container return `None`.
5. **`abfsStoreReason declines a deletion vector or table root in another container, or beside another scheme`**: Tests 4 invalid shapes—DV in another container, table root in another container, table root on another storage account (expecting `"more than one container or account"`), and table root on `s3a` (expecting `"mixes ABFS and other file systems"`).
