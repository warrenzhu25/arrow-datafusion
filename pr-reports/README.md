# Apache DataFusion & DataFusion Comet PR Technical Reports / PR 技术报告合集

本目录包含作者在 **Apache DataFusion** 和 **Apache DataFusion Comet** 项目中已提交的 PR 以及本地/fork 分支已准备但尚未提交的 PR 的中英文双语详细技术报告。每份报告涵盖：背景与问题、核心改动、实现细节与算法权衡、遇到的问题与迭代过程、社区 Review 讨论以及测试与基准验证。

This directory contains detailed bilingual (Chinese + English) technical reports for all Pull Requests submitted to **Apache DataFusion** and **Apache DataFusion Comet**, as well as prepared local/fork branches not yet submitted upstream. Each report covers problem statement, key changes, implementation details, challenges and trade-offs, community review feedback, and test/benchmark coverage.

---

## Apache DataFusion — 已提交 PR / Submitted PRs (3)

| # | PR | Branch | Summary / 摘要 | Report / 报告 |
|---|---|---|---|---|
| 1 | [apache/datafusion#27920](https://github.com/apache/datafusion/pull/27920) | `min-max-bytes-high-cardinality` | `perf: find each group's new MIN/MAX bytes without a per-batch hash map` | [datafusion-pr-27920-min-max-bytes-no-hashmap.md](./datafusion-pr-27920-min-max-bytes-no-hashmap.md) |
| 2 | [apache/datafusion#27936](https://github.com/apache/datafusion/pull/27936) | `fix-set-expr-right-branch-aliases` | `fix(expr): preserve unique right-branch aliases in set operations` | [datafusion-pr-27936-set-expr-right-branch-aliases.md](./datafusion-pr-27936-set-expr-right-branch-aliases.md) |
| 3 | [apache/datafusion#27938](https://github.com/apache/datafusion/pull/27938) | `fix-list-dict-aggregate-spill` | `fix(physical-plan): compact List<Dictionary> spill chunks when values are not shared across groups` | [datafusion-pr-27938-list-dict-aggregate-spill.md](./datafusion-pr-27938-list-dict-aggregate-spill.md) |

## Apache DataFusion — 本地/Fork 已准备待提交 / Prepared Unsubmitted Drafts (4)

| # | Branch | Linked Issue | Summary / 摘要 | Report / 报告 |
|---|---|---|---|---|
| 4 | `fix-aggregate-exec-builder-aggr-exprs` | — | `fix(physical-plan): recompute derived state in AggregateExec::with_new_aggr_exprs` | [datafusion-draft-aggregate-exec-builder-aggr-exprs.md](./datafusion-draft-aggregate-exec-builder-aggr-exprs.md) |
| 5 | `fix-26339-spark-implicit-cast` | `#26339` | `fix(spark): accept implicitly cast arguments in last_day, monthname, weekday, round and unbase64` | [datafusion-draft-26339-spark-implicit-cast.md](./datafusion-draft-26339-spark-implicit-cast.md) |
| 6 | `perf-prune-binary-to-string-cast` | — | `perf(pruning): prune through casts from binary to string types` | [datafusion-draft-prune-binary-to-string-cast.md](./datafusion-draft-prune-binary-to-string-cast.md) |
| 7 | `fix-25509-binary-as-string-invalid-utf8` | [apache/datafusion#25509](https://github.com/apache/datafusion/issues/25509) | `WIP: read binary_as_string columns as binary and cast (validates UTF-8)` | [datafusion-draft-25509-binary-as-string-invalid-utf8.md](./datafusion-draft-25509-binary-as-string-invalid-utf8.md) |

## Apache DataFusion Comet — 已提交 PR / Submitted PRs (4)

| # | PR | Branch | Summary / 摘要 | Report / 报告 |
|---|---|---|---|---|
| 8 | [apache/datafusion-comet#7776](https://github.com/apache/datafusion-comet/pull/7776) | `iceberg-columnindex-truncate-length` | `feat: translate parquet.columnindex.truncate.length for native Iceberg writes` | [comet-pr-7776-iceberg-columnindex-truncate-length.md](./comet-pr-7776-iceberg-columnindex-truncate-length.md) |
| 9 | [apache/datafusion-comet#7787](https://github.com/apache/datafusion-comet/pull/7787) | `shuffle-row-batch-byte-budget` | `fix: cut JVM columnar shuffle batches by bytes as well as rows` | [comet-pr-7787-jvm-shuffle-batch-byte-budget.md](./comet-pr-7787-jvm-shuffle-batch-byte-budget.md) |
| 10 | [apache/datafusion-comet#7809](https://github.com/apache/datafusion-comet/pull/7809) | `shuffle-checked-string-append` | `fix: return an error instead of panicking when shuffle strings pass 2 GiB` | [comet-pr-7809-shuffle-string-2gib-error.md](./comet-pr-7809-shuffle-string-2gib-error.md) |
| 11 | [apache/datafusion-comet#7817](https://github.com/apache/datafusion-comet/pull/7817) | `sort-aggregate-without-sort` | `feat: run native sort aggregates without the sort on their grouping keys` | [comet-pr-7817-native-sort-aggregate-without-sort.md](./comet-pr-7817-native-sort-aggregate-without-sort.md) |

## Apache DataFusion Comet — 本地/Fork 已准备待提交 / Prepared Unsubmitted Drafts (5)

| # | Branch | Linked Issue | Summary / 摘要 | Report / 报告 |
|---|---|---|---|---|
| 12 | `collect-list-offset-overflow` | [apache/datafusion-comet#7501](https://github.com/apache/datafusion-comet/issues/7501) | `fix: return offset overflow error instead of panicking in grouped accumulators` + `O(emitted)` `EmitTo::First` | [comet-draft-7501-collect-list-offset-overflow.md](./comet-draft-7501-collect-list-offset-overflow.md) |
| 13 | `delta-abfs-single-container` | — | `fix(delta): allow native Delta scans on single-container ADLS Gen2 tables` | [comet-draft-delta-abfs-single-container.md](./comet-draft-delta-abfs-single-container.md) |
| 14 | `delta-classloader-warning` | — | `fix(delta): report split classloader instead of version mismatch on NoClassDefFoundError` | [comet-draft-delta-classloader-warning.md](./comet-draft-delta-classloader-warning.md) |
| 15 | `jvm-shuffle-insert-loop` | [apache/datafusion-comet#7074](https://github.com/apache/datafusion-comet/issues/7074) | 4 perf commits optimizing the JVM columnar shuffle insert loop | [comet-draft-7074-jvm-shuffle-insert-loop.md](./comet-draft-7074-jvm-shuffle-insert-loop.md) |
| 16 | `native-shuffle-offset-overflow` | [apache/datafusion-comet#7269](https://github.com/apache/datafusion-comet/issues/7269) | `fix(shuffle): retry with fewer rows on offset overflow and split oversized blocks` | [comet-draft-7269-native-shuffle-offset-overflow.md](./comet-draft-7269-native-shuffle-offset-overflow.md) |
