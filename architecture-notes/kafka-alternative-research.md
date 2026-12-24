# 新一代 Rust Kafka 替代品架构调研与三方模型交叉验证报告

> 生成日期：2026-12-24  
> 参与模型：**Gemini Neon Next (High)**、**Claude Opus 5.5 (High)**、**GPT-6.3 Astra (High)**

---

## 目录

1. [Option A 澄清：只有一个 Tokio 运行时，不用 Monoio](#1-option-a-澄清只有一个-tokio-运行时不用-monoio)
2. [Apache Iggy 架构与 Tokio → `compio` (`io_uring`) 重写背景资料](#2-apache-iggy-架构与-tokio--compio-io_uring-重写背景资料)
3. [主流开源 Kafka 替代品与 Tansu 调研](#3-主流开源-kafka-替代品与-tansu-调研)
4. [三方模型第一轮独立评审原文（Fork Iggy vs 自研 & 架构设计）](#4-三方模型第一轮独立评审原文fork-iggy-vs-自研--架构设计)
5. [三方模型第二轮交叉验证原文（Tokio vs Monoio & Tansu）](#5-三方模型第二轮交叉验证原文tokio-vs-monoio--tansu)
6. [最终三方共识与 Day-1 暂定拍板清单](#6-最终三方共识与-day-1-暂定拍板清单)

---

## 1. Option A 澄清：只有一个 Tokio 运行时，不用 Monoio

**明确回答：Option A 不是“Tokio + Monoio 双异步运行时”，整个进程里只有 1 个异步运行时 = `Tokio`，完全不引入 `monoio` 或 `compio`。**

后端写本地磁盘 WAL 的是一个**普通的同步 OS 线程**（`std::thread::spawn` + 绑核），直接调用轻量的 **`io-uring` crate**（纯系统调用封装，零 async runtime 开销）跑一个极简循环：

```text
[Tokio Frontend (per-core current_thread)]
  Kafka TCP 收包 -> 校验/分配 offset -> 发送 WriteReq(Bytes, oneshot::Sender)
                                              │
                                    (无锁有界 channel)
                                              ▼
                       [Dedicated OS Thread: WalBackend Worker]
                       1. 批量 drain 当前队列里的多个 WriteReq (group commit)
                       2. 直接调 `io-uring` crate 提交 O_DIRECT WRITE + FSYNC
                          (如果启动时探测内核/容器不支持 io_uring，自动降级 pwritev + fdatasync)
                       3. 收割 CQE 完成事件
                       4. 通过 tokio::sync::oneshot 通知前端 Tokio task 返回 ACK
```

**这样做的好处**：
- **零双运行时成本**：只有一套 async 语义（Tokio），取消、超时、背压、优雅关闭、`tracing`/`tokio-console` 全链路统一。
- **吃满本地 NVMe `io_uring` 性能**：避开了 `tokio::fs` 的 `spawn_blocking` 线程池瓶颈，单线程批量 submit + group commit，且多出的无锁 channel 往返仅约 5–20 µs（相比磁盘 `fsync` / EBS 0.5–2 ms 可忽略）。
- **零部署炸弹**：在 Docker 默认 seccomp、gVisor、老内核、macOS 上自动降级 `pwritev`，不像 Iggy 直接拒绝启动。
- **100% 兼容云原生 & 湖仓生态**：`kafka-protocol`、`object_store`、`arrow`/`parquet`、`iceberg-rust`、`datafusion`、`openraft` 全链路原生运行，无需 `!Send` 桥接。

---

## 2. Apache Iggy 架构与 Tokio → `compio` (`io_uring`) 重写背景资料

### 2.1 为什么 Apache Iggy 从 Tokio 彻底重写到 Thread-per-Core + `compio` (`io_uring`)？

Apache Iggy 早期使用 Tokio（多线程 work-stealing 执行器），在压榨单机 NVMe 硬件极限和 P99+ 尾延迟时遇到了两个核心瓶颈：

1. **Linux `epoll` 不支持常规文件和块设备（磁盘 I/O 瓶颈）**
   - Tokio 基于 readiness-based 的 `epoll`（询问内核 fd 是否就绪，再由用户态执行读写）。
   - **Linux 内核不允许把普通文件/块设备注册到 `epoll`**，因此 `tokio::fs` 底层只能把文件读写和 `fsync` 卸载到一个巨大的 `spawn_blocking` 阻塞线程池里。
   - 对于高频、高并发追加写日志段（append-only `.log`）的消息队列，这种线程池调度和队列竞争在现代 NVMe 上扩展性很差，严重拉高尾延迟。
2. **Work-Stealing 调度器的抖动（CPU 局部性瓶颈）**
   - Tokio 的多线程 work-stealing 会把任务在不同 CPU 核之间迁移，引发 CPU Cache 失效、跨核锁竞争和不可预测的执行路径，破坏亚毫秒级 P99/P999 尾延迟。

因此，Iggy 借鉴 ScyllaDB / Redpanda（Seastar）的做法，将核心彻底重写为：
- **Thread-per-Core + Shared-Nothing**：每个 CPU 核跑一个隔离的事件循环，独占特定分区（Shard），单分区内严格串行处理，消除跨线程锁竞争和写并发冲突。
- **Completion-based I/O（`compio` + `io_uring`）**：通过内核与用户态共享的 Submission Queue（SQ）和 Completion Queue（CQ）环形缓冲区，实现真正的异步磁盘和网络 I/O，支持批量提交 syscall、减少上下文切换和中断开销。

### 2.2 `compio` 选型带来的工程代价与限制

1. **Poll vs Completion 生态割裂**：Rust 绝大多数网络与协议库（如 `tungstenite`、以及云原生 `object_store`/`iceberg-rust`/`openraft`）都建立在 Tokio 的 poll 模型（borrowed buffer `&[u8]` + `Send`）之上；而 `io_uring` / `compio` 要求 **owned buffer（`IoBuf`/`IoBufMut`）** 以防止 Future 被 cancel 时内核仍在写入已释放内存（UAF）。这迫使 Iggy 自己重写大量基础组件（例如自研 `compio-ws`）。
2. **强绑定高版本 Linux 内核，无自动降级**：
   - Iggy 硬性要求 **Linux Kernel 5.19+**（强烈推荐 **6.1+**），并在初始化时硬编码启用了 `IORING_SETUP_COOP_TASKRUN` 和 `IORING_SETUP_TASKRUN_FLAG`。
   - 如果运行环境不支持（老内核、默认禁用 `io_uring` syscall 的 Docker/containerd seccomp、gVisor、未升级的 WSL2、部分加固 K8s 节点），**Iggy 会直接拒绝启动**，而不是静默降级到 `epoll`。
   - *注*：`compio` 本身支持 `polling` feature 回退到 `epoll`/`kqueue`/Windows `IOCP`，直接崩溃是 Iggy 自身的硬编码策略。
3. **集群与云原生现状**：
   - 共识层选了 **VSR（Viewstamped Replication Revisited）**，每个分区一个共识组，属于**存算一体 + 本地盘复制**范式。
   - **Kafka 协议兼容**目前只是外挂代理/早期兼容层，内核仍是自定义 `Stream -> Topic -> Partition` 模型与自定义二进制协议。
   - **对象存储分层（Tiered Storage）**仍在早期 RFC 阶段。

---

## 3. 主流开源 Kafka 替代品与 Tansu 调研

### 3.1 主流 Kafka 替代品全景对比

| 项目 | 语言 / License | Kafka 协议兼容 | 核心存储架构 | 核心优点 | 主要短板 / 痛点 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Redpanda** | C++ (Seastar) / **BSL 1.1** | 原生强兼容 | 本地 NVMe + 企业版 Tiered Storage | 无 JVM/GC、单机性能天花板、单二进制 + `rpk` 运维极佳 | 非真开源（BSL）；Tiered Storage 收费；本地盘架构导致云上跨 AZ 复制贵、扩容搬数据 |
| **AutoMQ** | Java (基于 Kafka) / **Apache 2.0** | 原生 100% 兼容 | 存算分离（WAL + S3 对象存储） | 云上成本砍 70–90%、秒级无搬迁 Rebalance、生态零阻力 | 仍背着 JVM 和 Kafka 历史包袱 |
| **WarpStream** | Go / Source-Available | 原生兼容 | 纯对象存储（Zero-Disk） | 彻底无盘、零运维、无跨 AZ 流量费 | 写延迟高（几百 ms），不适合低延迟场景；小流量 S3 PUT 成本敏感 |
| **Apache Iggy** | Rust / **Apache 2.0** | 外挂代理（早期） | 本地盘 + `io_uring` + VSR | 单机极速、低尾延迟 | 非原生 Kafka 协议；强绑 5.19+ `io_uring`；缺对象存储分层；社区 review 慢 |
| **Tansu** | Rust / **Apache 2.0** | 原生兼容 | 无状态 Broker + S3 / Postgres / SQLite | 极简无状态、13–20MB 内存、内嵌 Schema 校验、直写 Iceberg/Delta/Parquet | 无本地低延迟 WAL（延迟受 S3 RTT 限制）；缺事务/ACL/限流/S3 compaction |
| **NATS JetStream** | Go / **Apache 2.0** | 不兼容 | 轻量文件/内存 + Raft | 极轻量、边缘/IoT/微服务神体验 | 需重写客户端；PB 级大数据流不是强项 |
| **Fluvio** | Rust / **Apache 2.0** | 不兼容 | 本地 SPU + Wasm SmartModules | 内联 Wasm 流处理 | 不兼容 Kafka；生态小众 |
| **Bufstream** | Go / 商业闭源 | 原生兼容 | 对象存储 + 原生 Protobuf | Broker 端强 Schema 校验、直写 Iceberg | 闭源商业 |
| **Apache Pulsar** | Java / **Apache 2.0** | 插件兼容 | Broker + BookKeeper | 存算分离、多租户、流队列一体 | 组件过重（Broker+BK+ZK/Oxia），运维复杂 |

### 3.2 Tansu 深度调研（目前最接近的 Rust 先例）

- **架构与运行时**：100% 异步 Rust，**直接基于 Tokio**。采用**无状态、无 Leader** 的 Broker 设计，把持久化与并发协调完全下放给底层存储（S3 Conditional Writes 或 PostgreSQL `COPY FROM` / SQLite）。
- **核心亮点**：
  - 极低资源占用：去掉本地日志段管理和 Broker 间复制后，单节点内存仅 **13–20 MB**，却能跑出每秒数十万条消息吞吐——直接印证了 S3-first 场景下 Tokio 完全不是瓶颈。
  - **Broker 端原生 Schema 校验**：支持 Avro / Protobuf / JSON Schema。
  - **Sink Topics 直写数据湖**：绕过传统 Kafka 日志格式，直接写 **Apache Iceberg / Delta Lake / Parquet**，可被 DuckDB / PyIceberg / Spark 即时查询。
- **明显短板（我们的超越空间）**：
  - 写入延迟被 S3 RTT 锁死，缺少可选的 **本地 NVMe/EBS `io-uring` WAL 低延迟层 + group commit + 多分区聚合写**；
  - 缺少生产级 Kafka 特性（Transactions、ACL、Throttling）、S3 compaction/retention/GC 以及本地热读缓存。

---

## 4. 三方模型第一轮独立评审原文（Fork Iggy vs 自研 & 架构设计）

### 4.1 Gemini Neon Next (High)

以下是直接、明确的架构决策建议。核心判断：**不要在错误的地基上做微优化，坚决自研，采用 `tokio` 多运行时 + 存算分离共享存储 + 原生 Kafka 协议 + 异步 Iceberg 分层。**

---

## 1. I/O Runtime：`compio` vs `monoio` vs `tokio` vs Hybrid

**结论：选 Hybrid（以多实例 `tokio` 为主运行时 + 独立 `io_uring` 本地存储引擎 + 独立 CPU 池）。** 不要选纯 `compio` / `monoio`，也不要用“外层 `compio`/`monoio` + 内层 `tokio`”。

### 1.1 Apache Iggy 为何在无 `io_uring` 环境启动失败？
**主因是 Iggy 自身的硬编码，而非 `compio` 能力缺失。** `compio` 原生支持 `io_uring`、`polling`（`epoll`/`kqueue`）与 Windows `IOCP`（需显式开启 `polling` feature 并做回退）。但 Iggy 为追求极限微基准，在初始化时硬启用了 `IORING_SETUP_COOP_TASKRUN`（Linux 5.19+）等高版本特性，且未在 `io_uring_setup` 返回 `EINVAL`/`ENOSYS`/`EPERM`（老内核、Docker 默认 seccomp、gVisor）时降级到 `polling`，导致直接崩溃。

### 1.2 `monoio`（0.2.4）是否同病相怜？与 `compio` 的核心差异
**`monoio` 不会硬失败（前提是开启 `FusionDriver`）。** 同时启用 `iouring` 与 `legacy` feature 时，它会在启动期探测内核，不可用时自动降级到 `epoll`/`kqueue`；但若你像 Iggy 一样直接绑定 `IoUringDriver`，仍会失败。

两者均为 thread-per-core、`!Send`、owned-buffer（completion-based，规避 future cancellation 导致的 UAF），核心差异如下：
- **平台与驱动**：`compio` 覆盖 `io_uring`、`polling` 与原生 Windows `IOCP`；`monoio` 仅聚焦 Linux（`io_uring`/`epoll`）及有限的 macOS（`kqueue`），不支持 Windows。
- **磁盘 I/O 定位**：`compio` 将文件与网络均视为一等公民（完善支持 `O_DIRECT`、`fsync`、provided `BufferPool` 及降级）；`monoio` 源于字节网络代理栈，异步文件 I/O 强依赖 `io_uring`，`legacy` 驱动下 `fs` 能力较弱。
- **生态与活跃度**：`compio` 社区活跃，配套有 `compio-dispatcher`、`cyper`（HTTP）等；`monoio` 0.2.x 演进放缓，重心仍在内部 RPC/网关，其 `monoio-compat` 桥接 `tokio::io` 存在额外拷贝，且无法摆脱 `!Send`。

### 1.3 为何选 Hybrid（以 `tokio` 为主）？
1. **生态硬约束**：`object_store`、`arrow`/`parquet`、`iceberg-rust`、`datafusion`、`openraft` 全量绑定 `tokio` 与 `Send + 'static`。若外层用 `compio`/`monoio`，每次读写 S3/Iceberg 都要跨 runtime 搬运与拷贝，`!Send` 会污染全栈；自研/依赖尚不成熟的 S3 HTTP 栈得不偿失。
2. **瓶颈转移**：`Rudis` 是亚毫秒纯内存 KV，syscall 开销（1–2 µs）是主瓶颈，适合 `monoio`；而云原生 Kafka + Lakehouse 的瓶颈在 **EBS/S3 RTT（5–50 ms）、压缩/CRC32C 与 Parquet 编码**，不在 `epoll` vs `io_uring`。
3. **规避单 `tokio` 尾延迟**：Parquet 编码和 Zstd 压缩会饿死网络协程、拉爆 P99，必须做运行时隔离。
4. **落地方式**：**复用你在 `Rudis` 的 `io_uring` 经验，但不要复用 `monoio`。** 外层用 `tokio` 处理协议、S3 与 Iceberg（按 `Bytes` 零拷贝传递），仅在底层 `LocalStore` trait 后封装独立的 `io_uring` 工作线程（`compio` 或 `io-uring` crate）跑本地 WAL 与 NVMe 缓存，并保留 `preadv`/`pwritev`（`O_DIRECT`）自动降级。

---

## 2. 战略决策：Hard-Fork Apache Iggy vs Build from Scratch

**结论：坚决 Build from Scratch，不要 Hard-Fork Apache Iggy。**

### 2.1 Iggy 与你三大硬需求的根本性错配
1. **Kafka 协议兼容性**：Iggy 内核是 `Stream -> Topic -> Partition` 三层模型与自定义消息格式。外挂代理层必然导致每次 `Produce`/`Fetch` 经历**双重编解码、CRC 重算与内存拷贝**，吞噬性能红利；更致命的是语义鸿沟——`RecordBatch` v2、幂等（PID/Sequence）、事务标记、`leader_epoch`、`__consumer_offsets` 与 KIP-848 很难在外部无损对齐。
2. **Iceberg / Parquet 直写直读**：Iggy 本质是本地追加写的不透明字节流，缺乏 Schema 感知、Arrow/Parquet 批处理转换、Iceberg Snapshot 原子提交及冷数据反向投影。你要在 `compio` 的 `!Send` 世界之外重写整套湖仓引擎。
3. **云原生弹性与零迁移 Rebalance**：Iggy 采用**存算一体 + VSR 共识**（Broker 间直接复制原始日志），从根上复刻了 Kafka 的三大痛点：扩缩容必须物理搬迁 TB 级历史段；跨 AZ 共识复制产生高额流量费（常占云上账单 60% 以上）；静态分片绑核极易引发热点与 noisy-neighbor。

再加上 `compio` 5.19+/6.1+ 锁死与缓慢的社区评审，剔除 VSR、本地分片引擎、自定义协议与运行时绑定后，**可复用代码不足 15%**，却要背负 100% 的历史包袱与改造阻力。

### 2.2 应该借鉴谁？（抄架构，不抄源码）
- **Apache Iggy**：仅借鉴 benchmark harness 与批处理/零分配微优化思路，不复用代码。
- **AutoMQ**：核心借鉴 **Shared-Storage + WAL 分层**（云盘 WAL 扛低延迟，异步落 S3 实现 Broker 无状态秒级切换）以及 **多 Partition 聚合写同一个 S3 对象（Streamset）**——这是防止海量小分区引爆 S3 PUT 账单的生命线。
- **WarpStream**：借鉴 **Zero-Disk 纯对象存储可选模式**（彻底消灭磁盘运维与跨 AZ 流量费）及后台异步 compaction。
- **Redpanda**：借鉴 **Kafka `RecordBatch` v2 原样直存透传**（零重编码）、单二进制极简运维，以及 Tableflow 风格的湖仓直出。
- **Rust 现成 Apache 2.0 积木**：直接复用 `kafka-protocol`、`object_store`、`arrow`/`parquet`、`iceberg-rust`、`openraft`、`foyer`（缓存），把精力集中在核心控制面与存储编排。

---

## 3. 推荐架构与 3 阶段 MVP 路线图

**架构定位：无状态 Broker + 双模式共享存储（Low-Latency WAL / Zero-Disk S3）+ 原生 `RecordBatch` v2 + 异步 Iceberg 分层（单二进制，Apache 2.0）。**

```text
Kafka Client ──(Wire)──► Broker [net-rt | WriteBuffer | LocalCache] ──► MetaStore (Raft/PG)
                               │ (低延迟 WAL / 聚合 S3 Log)                     │
                               ▼                                                │
                         S3/GCS Log Objects ──► Async Tiering (cpu-pool) ──► Iceberg/Parquet
```

### 3.1 核心架构设计
- **Runtime（隔离三域）**：`net-rt`（`tokio`，TCP/TLS/Kafka 协议与 `Bytes` 路由）；`io-rt`（`tokio`，`object_store`/Iceberg/MetaStore RPC）；`cpu-pool`（`rayon`，压缩、CRC32C、Arrow/Parquet 编码，严禁阻塞网络）。`LocalStore` trait 默认 `O_DIRECT` + `preadv`/`pwritev`，后续按需插拔 `io_uring` 后端并自动降级。
- **Storage Model（存算分离 + 流复用）**：
  - **Low-Latency 模式（默认，P99 < 10ms）**：写入挂载的 **EBS/PD WAL** + 内存 `WriteBuffer`（tailing consumer 亚毫秒直读），每百毫秒异步合并刷入标准 S3。
  - **Zero-Disk 模式（极低成本，P99 ~200–500ms）**：无本地盘，聚合 250ms 或 4–16MB 后直写标准 S3/GCS（原生 3-AZ 持久，零跨 AZ 流量费）。
  - **Streamset 对象复用**：多个 partition 的 `RecordBatch` 打包写入**同一个不可变 S3 对象**，尾部附 `SparseIndex`（`(partition, base_offset) -> (byte_offset, len)`）。
- **Metadata & Consensus**：**绝不为每个 Partition 跑 Raft/VSR。** 仅维护单一轻量 `MetaStore` trait（存 Topic、Partition Lease + `lease_epoch`、Streamset 索引、Consumer Offsets、PID/Epoch、Iceberg Watermark）。默认内嵌 `openraft` + `redb`/`RocksDB`（支持单机零依赖启动）；K8s 生产可选 `PostgreSQL`/`etcd` 实现全节点 100% 无状态。所有写入提交必须校验单调 `lease_epoch` 防脑裂。
- **Kafka 协议层**：基于 `kafka-protocol` 原生实现（无代理层），`Produce` 仅校验头并回填 offset/timestamp，**原样存储和吐出 `RecordBatch` v2**，压缩格式直接透传。
- **Iceberg / Parquet 直写直读**：
  - **异步写入（不阻塞 Produce P99）**：后台 Tiering Worker（可内嵌或独立部署，零 noisy-neighbor）读取 S3 Log Object，按 Schema Registry（Avro/Protobuf/JSON；无 Schema 时降级为 `(offset, timestamp, key, value, headers)` 宽表）转为 Arrow/Parquet，用 `iceberg-rust` 原子提交 Snapshot，并在 snapshot summary 中写入 `committed_kafka_offsets` 保证 **Exactly-Once**。
  - **冷数据直读（消除双份存储）**：热数据读内存/NVMe 缓存/S3 Log；Log 过期 GC 后，旧 offset `Fetch` 通过 Iceberg manifest 按 `_kafka_partition`/`_kafka_offset` 剪枝读 Parquet，按需反编码回 `RecordBatch` v2。
- **自动扩缩与零迁移 Rebalance**：新 Broker 秒级启动，Controller 仅在 `MetaStore` 切换 `Partition Lease` 并递增 `lease_epoch`（宕机时同 AZ 新 Broker attach 原 EBS WAL 恢复尾部），**全程零历史数据拷贝，Rebalance < 1–3 秒**。配合 `Rack-Aware` + 无状态 Fetch（客户端直连同 AZ Broker 读 S3/缓存），彻底消除跨 AZ 复制费。

### 3.2 3 阶段 MVP 路线图（约 24 周）
- **Stage 1（第 1–6 周）：单机 Kafka + S3 闭环**
  - 交付：`tokio` 多运行时骨架；`kafka-protocol` 核心 API（`ApiVersions`/`Metadata`/`Produce`/`Fetch` 含 long polling/`ListOffsets`/`CreateTopics` + 基础 Consumer Group）；本地 WAL（`O_DIRECT`）+ `WriteBuffer` + S3/MinIO Streamset 聚合刷盘；单机 `MetaStore`；单二进制与崩溃恢复测试。
  - 验收：`kcat`、`librdkafka`、Java Kafka Client 零修改跑通读写。
- **Stage 2（第 7–14 周）：原生 Iceberg 零 ETL 与冷读**
  - 交付：异步 Tiering/Compactor（`arrow`/`parquet`/`iceberg-rust` REST Catalog）；Schema-less 默认表 + Avro/JSON Schema 接入；Snapshot offset 幂等提交；S3 Log GC + Parquet -> `RecordBatch` 冷读反向投影；基础读缓存（`foyer`）。
  - 验收：写入 Topic 后 60s 内可用 DuckDB/DataFusion/Spark 查询，且 Kafka 可回溯已归档冷数据。
- **Stage 3（第 15–24 周）：多节点弹性与生产 POC**
  - 交付：分布式 `MetaStore`（内嵌 `openraft` + 可选 Postgres/etcd）；`lease_epoch` fencing；EBS 同 AZ attach 故障恢复 + `Rack-Aware` 无状态 Fetch；幂等 Producer（PID/Sequence）与压缩透传；Prometheus/OTel 指标；OpenMessaging Benchmark（对比 Kafka/Redpanda/AutoMQ）并正式开源。


---

### 4.2 Claude Opus 5.5 (High)

# 面向 Kafka 替代品的 Rust 架构建议

## 一、I/O Runtime：选 Tokio-first，io_uring 只作可插拔的叶子组件

**1. Iggy 为什么在没有 io_uring 的环境起不来？**
问题在 Iggy 的硬编码，不在 compio 本身。
- compio 的 `compio-driver` 同时启用 `io-uring` 和 `polling` feature 时，会在运行时探测 io_uring，不可用就回退到 epoll。
- Iggy 只编译了 io_uring 路径，又写死了 `COOP_TASKRUN`（需要 5.19+）、`TASKRUN_FLAG` 这类 setup flags，探测失败就直接退出。
- 线上没有 io_uring 的情况很常见：Docker/containerd 默认 seccomp 会拦截 `io_uring_*` 系统调用；gVisor 不支持；部分托管 K8s 节点和加固内核会设 `kernel.io_uring_disabled`；老的 RHEL/AL2 内核版本不够。

**2. Rudis（monoio）有没有同样的问题？**
取决于你用的 driver：
- 用 `FusionDriver` 并开启 `legacy` feature：会在运行时自动回退到 epoll/kqueue，没有问题。
- 写死 `IoUringDriver`：同样起不来。请检查 `RuntimeBuilder` 和 `#[monoio::main]` 的 driver 参数。

**compio vs monoio 的核心差异：**

| 维度 | compio | monoio |
|---|---|---|
| 平台 | 跨平台：io_uring + IOCP + polling | Linux/macOS 优先，Windows 支持弱 |
| 结构 | driver（proactor）与 executor 解耦 | driver 与 executor 一体 |
| 线程分发 | 有 `compio-dispatcher` | 无 |
| 社区活跃度 | 更活跃（cyper、quic、tls） | 字节跳动出品，更新偏慢 |

共同点：都是 thread-per-core、`!Send`、owned buffer（rent 模型）。致命的共同弱点：生态和 Tokio 不兼容。

**3. 推荐：Tokio-first，不选 compio/monoio 做主 runtime**
- **瓶颈不在 syscall**：diskless 架构的延迟主要来自 S3/GCS 往返（10–400ms）和攒批窗口，io_uring 省下的是微秒级开销。Redpanda 的优势主要来自 shared-nothing 和没有 GC，Rust 本身就没有 GC 抖动。
- **生态全在 Tokio 上**：`object_store`、`iceberg-rust`、`parquet` async、DataFusion、openraft、tonic、rustls。用 compio/monoio 就得旁挂一个 Tokio 再用 channel 桥接，跨线程跳转反而会伤 P99。
- **可部署性和贡献者门槛**：Tokio 在容器里开箱即用，社区上手也最容易。

**P99 真正的风险点：** Parquet 编码、zstd 压缩、CRC 计算这些 CPU 重活如果跑在 Tokio worker 上，会卡住网络任务。
- 把 CPU 重活放进独立的 rayon 池。
- 全链路做内存预算和 backpressure。
- 网络与数据统一用 `Bytes` 零拷贝。

**所谓 Hybrid 的正确做法：** 定义一个 `WalBackend` trait。低延迟层的本地 NVMe WAL 可以在专用线程上直接用 `io-uring` crate，探测失败就回退到 `pwrite`/`fdatasync`。monoio 继续留在 Rudis 里就好。

## 二、战略结论：从零构建，不 Hard-Fork Iggy

**Iggy 和三条硬需求在结构上冲突：**
1. **Kafka 兼容**
   - Iggy 的 Stream/Topic/Partition 模型、消息格式和协议都是自定义的。
   - Kafka 的 Fetch 应该原样返回 RecordBatch v2 字节；在 Iggy 上做兼容就要每次转码，CPU 开销大，压缩和 headers 的语义也会走样。
   - idempotent producer（Kafka 3.0+ 客户端默认开启）、事务、consumer group 协调协议（classic 与 KIP-848）、compaction 等语义都得在一个不匹配的内核里硬塞。
2. **Lakehouse**：Iggy 的 Iceberg 支持是外部 connector，本质还是 ETL，不是"表即存储"。
3. **弹性伸缩**：Iggy 是本地盘加 VSR 数据复制的 shared-nothing 模型，和 Kafka、Redpanda 是同一种范式。rebalance 一样要搬数据，跨 AZ 复制费用一样要付。你要的是存算分离，这一点和 Iggy 的模型根本对立，改不出来。
4. **其他问题**：
   - 强依赖 io_uring，部署面窄。
   - Apache 孵化项目评审慢，硬分叉之后既拿不到上游红利，又要背着它的分叉维护成本。

**判决：从零构建。** 内核要自己写，库和设计思路尽量借：
- **WarpStream**：stateless agent、S3 当 WAL、zone-aware 路由、agent 按角色分组隔离 noisy neighbor。
- **AutoMQ**：WAL 抽象（S3/EBS/S3 Express）、Table Topic、靠改元数据实现秒级 reassignment。
- **Redpanda**：单二进制体验、Iceberg Topics 的语义设计、客户端兼容性测试矩阵。
- **Iggy**：只借 benchmark 方法和零拷贝思路。
- **现成的库**：
  - `kafka-protocol` crate：由 Kafka 官方 JSON schema 生成编解码代码。
  - `object_store`、`iceberg-rust`、`arrow-rs`/`parquet`。
  - 元数据用 `openraft`，状态机用 RocksDB 或 fjall。
- **先做 1–2 周 prior-art 调研**：
  - **Tansu**：Rust 写的、Apache 2.0、兼容 Kafka 协议、支持 S3 和 Iceberg，是最接近的现成项目。值得认真看，可能值得借代码甚至参与贡献。
  - **KIP-1150（Diskless Topics）**：Kafka 上游自己在做 diskless，需要据此确认差异化定位。

## 三、推荐架构与 MVP 路线

**整体形态：** 单二进制，带 `agent` / `controller` / `compactor` 三种角色，broker 无状态，存算分离。

**1. 写路径**
- 每个 agent 把所有 partition 的数据攒在一起，每 250ms 或 8MB 刷成一个多分区 WAL object，写入对象存储。
- 然后向 controller 提交一条记录，raft leader 一次性为这批数据分配所有 offset，提交后 ack producer。
- idempotent producer 的 sequence 去重放在这个提交点完成。
- Kafka RecordBatch 原样落盘，只改写 baseOffset。baseOffset 不在 CRC 覆盖范围内，改写不需要重算 CRC。

**2. 延迟分层（per-topic 可配，正面承认需求 3 和需求 4 之间的取舍）**

| 层级 | 介质 | 特点 |
|---|---|---|
| 低成本 | S3 Standard | P99 约秒级 |
| 低延迟 | S3 Express One Zone / GCS Rapid | P99 约 10–20ms |
| 极低延迟 | 3-AZ raft 复制的本地 NVMe WAL | 毫秒级，但要付跨 AZ 流量费 |

**3. 读路径**
- 热数据：agent 内存缓存，加上 AZ 内一致性哈希缓存，保证每个对象在每个 AZ 只拉一次。
- Fetch 直接返回原始字节，零转码。

**4. Lakehouse**
- compactor 把 WAL object 转成 Iceberg Parquet。Parquet 是冷数据唯一的长期副本，不存两份。
- 列设计：offset、ts、key、value(binary)、headers 固定保留；按 Schema Registry 可选展开成类型化列。
- Iceberg 提交：每张表单一 committer（靠租约保证），snapshot summary 里记录 offset，以此实现 exactly-once。
- 消费者读到冷数据时，从 Parquet 重建 RecordBatch。
- 对外提供 Iceberg REST Catalog，或对接 Glue/Polaris，让 Trino/Spark/DuckDB 直接读表。

**5. 元数据**
- 定义 `MetadataStore` trait，默认实现为内嵌 openraft，3 节点（类似 KRaft）。
- 存放内容：offset 到 object 的索引、consumer group、producer 状态。

**6. 弹性伸缩与 rebalance**
- 任何 agent 都能服务任何 partition。所谓 leader 只是 Metadata 响应里返回的视图，按客户端 AZ（通过 `client.id` 或 rack 提示）返回同 AZ 的 agent，消除跨 AZ 流量。
- rebalance 就是改元数据视图，零数据搬迁。
- 伸缩直接用 K8s HPA。
- 按 agent group 隔离不同 workload，配合 quota 治理 noisy neighbor。

**MVP 路线（三阶段）：**
- **阶段 1：Diskless Kafka 核心**
  - 范围：ApiVersions、Metadata、Produce、Fetch、ListOffsets、classic consumer group、idempotent producer、TLS/SASL；后端 S3/GCS/MinIO，元数据先用单节点。
  - 退出标准：librdkafka、Java 客户端、franz-go 兼容性测试通过；跑 OpenMessaging Benchmark 与 Kafka 对比。
- **阶段 2：Zero-ETL**
  - 范围：Table Topic、兼容 Schema Registry API、Parquet compaction、冷数据回读、REST Catalog。
  - 退出标准：Trino/Spark/DuckDB 能直接读，数据 exactly-once。
- **阶段 3：生产级云原生**
  - 范围：3 节点 raft HA、AZ 感知路由、autoscaling、quota、低延迟 WAL 层、事务（EOS）、KIP-848、compacted topic、ACL、可观测性。
  - 完成后正式开源发布。


---

### 4.3 GPT-6.3 Astra (High)

# 核心结论

**Build from Scratch。不要 Hard-Fork Apache Iggy。**

如果是我来做这个项目，我会把它定位为：

> **Rust-native、Kafka-compatible、Object Storage-first、Iceberg-native 的云原生 Streaming Storage Engine。**

架构上，借鉴 **Redpanda 的计算模型 + AutoMQ 的存储分离 + WarpStream 的弹性设计 + Rudis 的 Rust 工程经验**。

你真正要竞争的不是 Iggy，而是下一代 Kafka 基础设施。

---

# 1. I/O Runtime：选择 Hybrid，但从 Tokio 开始

## 1.1 为什么 Iggy 在没有 io_uring 的环境下无法启动？

**这是 Iggy 的架构选择，不是 compio 本身的根本限制。**

`compio` 本身支持多种 I/O backend，包括 `io_uring`、polling 和 Windows IOCP。

Iggy 选择了更激进的配置：

- 强制使用 `io_uring` backend。
- 依赖 `IORING_SETUP_COOP_TASKRUN`（Linux 5.19 引入）。
- 不提供运行时降级路径。
- 将整个 execution model 建立在特定 kernel capabilities 上。

因此，即使 Linux 版本足够新，Docker seccomp、受限 Kubernetes 环境也可能导致启动失败。

**对于希望广泛普及的开源数据库，这是不必要的 adoption barrier。**

## 1.2 Monoio 是否存在同样的问题？

**不一定。取决于 Rudis 如何初始化 runtime。**

Monoio 0.2.4 支持 `IoUringDriver`、`LegacyDriver` 和 `FusionDriver`。启用对应 feature 后，可以通过 FusionDriver 在支持的环境下选择合适的 backend。

如果 Rudis 显式使用 `IoUringDriver`，仍然会遇到类似问题。Fallback 也不意味着所有文件 I/O 操作具有相同性能和语义。

| 维度 | Monoio | Compio | Tokio |
|---|---|---|---|
| 核心模型 | Completion-based | Completion-based | Readiness-based 为主 |
| Thread-per-core | 原生适合 | 原生适合 | 可通过 current_thread 实现 |
| Buffer ownership | Owned buffer | Owned buffer | Borrowed buffer 为主 |
| Linux io_uring | 原生 | 原生 | 非默认 |
| 跨平台 | 相对有限 | 更完整 | 成熟 |
| Cloud ecosystem | 较弱 | 较弱 | 极强 |
| 复用 Rudis 经验 | 极高 | 高 | 中等 |

Monoio 和 Compio 的核心理念非常接近，主要区别在于跨平台抽象、driver 实现、API 和生态，而不是根本性的性能代差。

## 1.3 我的明确推荐

**长期采用 Hybrid，MVP 使用纯 Tokio。**

| 模块 | Runtime |
|---|---|
| Kafka TCP / Protocol | Tokio current_thread，per-core |
| Partition Engine | Single-owner shard |
| WAL / Local NVMe | 初期 Tokio + dedicated I/O workers，后期可选 Monoio |
| S3 / GCS / object_store | Tokio multi-thread |
| Metadata / Raft | Tokio |
| Arrow / Parquet | Dedicated CPU pool / Rayon |
| Iceberg Catalog | Tokio |

原因很简单：

`object_store`、AWS SDK、`reqwest`、`hyper`、Iceberg Rust 的主流异步集成路径都围绕 Tokio。

不要为了节省几微秒的 syscall overhead，引入贯穿整个系统的 runtime compatibility 问题。

保留 `io_uring` 作为可插拔 acceleration backend，通过 benchmark 证明收益后再引入。

**Thread-per-core 是架构决策，io_uring 是实现优化。不要绑定两者。**

---

# 2. Hard-Fork Iggy vs Build from Scratch

## 2.1 Iggy 的结构性不匹配

Iggy 并不是设计得不好，而是它优化的目标与你完全不同。

| 架构维度 | Apache Iggy | 你的目标 |
|---|---|---|
| Protocol | Custom binary | Native Kafka |
| 数据模型 | Stream → Topic → Partition | Kafka semantics |
| Storage | Local disk-first | Shared object storage-first |
| Replication | VSR-based | Shared durability + metadata consensus |
| Rebalance | Stateful ownership | Compute ownership transfer |
| Lakehouse | 外部集成方向 | First-class storage capability |
| Runtime | 强依赖 io_uring | Portable + optional acceleration |

最大的三个问题：

**① Kafka compatibility 不是 protocol translation。**

真正困难的是：

- Consumer Group Coordinator
- Offset commit / retention
- Idempotent Producer / Producer Epoch
- Transactions / LSO / isolation
- Leader Epoch / Fetch Session
- Kafka error semantics

这些都直接影响 storage engine、metadata 和状态机。Proxy 无法自然消除语义差异。

**② Local disk-first 与零数据迁移存在根本张力。**

如果 partition 的 authoritative data 绑定某台 broker，扩缩容就必须处理数据复制。

这不是优化 rebalance algorithm 就能解决的问题。

**③ Lakehouse-native 会改变整个存储生命周期。**

需要重新设计 segment format、schema、compaction、offset mapping、snapshot 和 commit protocol，而不是增加一个 Iceberg sink。

## 2.2 最终裁决

**Build from Scratch，复用思想，不继承架构。**

Hard-Fork 意味着你需要替换 Iggy 最核心的 protocol、storage、replication 和 metadata，同时承担上游技术债。

社区 review 慢只是次要因素。即使 Iggy 明天立即接受所有 PR，我也不会建议 Fork。

### 值得借鉴的部分

| 项目 | 借鉴 | 不照搬 |
|---|---|---|
| Iggy | Shard ownership、buffer management、batching | 自定义协议、强制 io_uring |
| Redpanda | Thread-per-core、per-core scheduling、Kafka semantics | 本地副本作为主要持久化模型 |
| AutoMQ | Shared storage、WAL、快速 ownership transfer | JVM/Kafka 内部复杂度 |
| WarpStream | Stateless compute、object aggregation、弹性扩缩容 | 高延迟 durability 路径 |
| Rudis | Rust 网络层经验、内存管理、runtime abstraction | Redis-specific execution model |

采用 Apache 2.0，优先独立实现设计思想，避免直接引入许可证不兼容的源码。

---

# 3. 推荐架构

## 3.1 总体设计

```text
             Existing Kafka Clients
                      │
                Kafka Protocol
                      │
       ┌──────────────┴──────────────┐
       │      Stateless Brokers      │
       │                             │
       │  Core 0   Core 1   Core N   │
       │  Shard    Shard    Shard    │
       │                             │
       │  Memory Cache + NVMe Cache  │
       └──────────────┬──────────────┘
                      │
              Shared Durable WAL
                      │
              Segment Aggregator
                      │
       ┌──────────────┴──────────────┐
       │      Object Storage         │
       │                             │
       │  Kafka Log     Parquet      │
       │  + Index       + Iceberg    │
       └─────────────────────────────┘
                      │
           Spark / Trino / DataFusion

        Metadata & Coordination Plane
        ─────────────────────────────
        Embedded Raft / Lease / Epoch
```

单一 Rust binary，支持角色组合：

```bash
broker start --standalone
broker start --role broker
broker start --role controller
broker start --role wal
broker start --role lakehouse
```

开发环境 all-in-one，生产环境独立扩缩容。

## 3.2 Storage：Shared Storage + Durable WAL

**不要把本地磁盘设计成 partition 的永久归属。**

采用三层存储：

| 层级 | 实现 | 职责 |
|---|---|---|
| L0 | DRAM | Hot records、batching |
| L1 | Shared durable WAL + NVMe cache | 低延迟持久化、快速读取 |
| L2 | S3 / GCS | 长期 authoritative storage |

写入路径：

```text
Produce
  → Validate epoch & sequence
  → Assign offsets
  → Durable WAL commit
  → Advance high watermark
  → ACK
  → Async upload sealed segments
  → Atomic manifest publish
  → WAL truncation
```

多个 partition 共享 WAL stream 和 object aggregation，避免低吞吐 partition 产生大量小文件。

**必须正视一个物理约束：低 P99、跨 AZ 强持久性、零跨 AZ 网络成本无法同时获得。**

建议提供两种 durability profile：

| 模式 | ACK 条件 | 目标 |
|---|---|---|
| LowLatency | Multi-AZ WAL quorum | 低延迟、强持久性 |
| CostOptimized | Object storage 持久化并发布 | 降低 broker 间复制成本 |

前者推荐独立共享 WAL tier；后者类似 WarpStream，接受 batching latency。

本地 NVMe cache 永远可以丢弃。未完成上传的 WAL **绝不能**只存在于可随时移除的 broker 上。

## 3.3 Metadata & Consensus

采用 **Embedded OpenRaft，3/5 controller nodes**。

Raft 管理：

- Topic / Partition metadata
- Partition ownership、lease、epoch
- Broker membership、placement
- Segment manifest roots
- Configuration、ACL

不要让每条 Produce 请求经过全局 Raft。

Producer state、consumer offsets、transaction state 使用分片的 durable internal logs，支持 snapshot + replay。Manifest 更新做 batching，避免 controller 成为吞吐瓶颈。

核心原则：

> **Consensus protects ownership. Shared storage protects data.**

WAL 必须原生支持 epoch fencing，拒绝旧 owner 写入，不能只依赖 lease timeout。

## 3.4 Kafka Wire Protocol

**Kafka protocol 就是系统的原生 API，不是 adapter。**

优先评估 Rust `kafka-protocol` crate，结合 Apache Kafka 官方 JSON schema 生成 codec。

内部尽量保留 Kafka RecordBatch 格式，避免不必要的 decode / encode 和压缩数据重写。

实现顺序：

1. ApiVersions、Metadata、Produce、Fetch、ListOffsets
2. Group Coordinator、OffsetCommit、OffsetFetch
3. Idempotent Producer、Leader Epoch
4. Transactions、read_committed、Admin API
5. 新版 Consumer Group Protocol、安全认证

建立真实客户端 compatibility CI：

- Apache Kafka Java Client
- librdkafka
- franz-go
- KafkaJS
- confluent-kafka-python

**兼容性以客户端行为和故障语义为准，不以 API 数量为准。** 未实现的版本不能通过 ApiVersions 虚假声明支持。

## 3.5 Iceberg / Parquet：Dual Representation

这是最值得形成差异化竞争力的部分。

**不要直接用 Parquet 替代 Kafka Log。**

Kafka 是 ordered byte log，Iceberg 是 schema-aware analytical table，两者的存储目标不同。

```text
                 Durable WAL
                      │
          ┌───────────┴───────────┐
          ▼                       ▼
    Kafka RecordBatch       Schema Decoder
          │                       │
    Log Segment                 Arrow
          │                       │
    Offset Index               Parquet
          │                       │
    Kafka Fetch          Iceberg Snapshot
                                  │
                         SQL / Table Read
```

推荐技术栈：

- `object_store`
- `arrow-rs`
- `parquet`
- `iceberg-rust`
- `DataFusion`

每条记录保留必要元数据：

```text
_partition
_offset
_timestamp
_key
_headers
```

需要无损 replay 时额外保存原始 value bytes 和必要 batch metadata。

Iceberg writer 直接消费已提交的 WAL / sealed segment，不经过外部 Kafka Consumer 或 Connect。

以 partition offset range 作为 checkpoint，在 Iceberg snapshot 中原子记录进度，实现可恢复、幂等的 materialization。事务 topic 只导出已提交记录。

读取支持：

- Kafka Fetch：优先使用原始 Log。
- SQL：DataFusion 直接扫描 Iceberg。
- Historical Replay：通过 offset index 定位 Parquet，满足无损条件时重建 RecordBatch。

**Zero-ETL 不等于 Zero-Copy，也不等于必须只有一份物理数据。**

## 3.6 Auto-scaling & Rebalance

核心抽象：

```rust
struct PartitionOwnership {
    partition_id: PartitionId,
    broker_id: BrokerId,
    shard_id: ShardId,
    epoch: u64,
}
```

Rebalance 流程：

1. Controller 根据负载选择目标 broker。
2. Fence 旧 owner，确定最后 durable offset。
3. 更新 ownership epoch。
4. 新 owner 加载 manifest、state snapshot 和 WAL tail。
5. 恢复服务，后台 warm cache。

**不搬迁历史 segment，不重新复制 TB 级 partition。**

目标是让恢复时间取决于 metadata 和 bounded WAL tail，而不是 partition 总大小。

调度指标不能只看 partition count：

- Ingress / Egress bandwidth
- CPU utilization
- P99 scheduling delay
- WAL backlog
- Cache miss ratio
- Tenant resource consumption

每个 shard 引入 weighted fair scheduling、tenant quota 和独立 backpressure，隔离 noisy neighbor。

---

# 4. 三阶段 MVP Roadmap

| 阶段 | 核心目标 | 必须交付 |
|---|---|---|
| **Phase 1** | Kafka-compatible 单机引擎 | 原生协议、RecordBatch、WAL、S3 segment、基础 Consumer Group |
| **Phase 2** | Cloud-native 分布式引擎 | Raft、Shared WAL、fencing、快速 rebalance、幂等与事务 |
| **Phase 3** | Lakehouse-native 平台 | Iceberg、Parquet、DataFusion、autoscaling、multi-tenancy |

### Phase 1：先证明 Storage Engine

- Tokio current_thread + per-core shard。
- 单机 WAL + MinIO/S3。
- Java Kafka Producer/Consumer 无修改运行。
- 验证 offset、crash recovery、segment index。
- 建立 Kafka/Redpanda 对照 benchmark。

**退出标准：** 真实 Kafka 客户端可运行，故障恢复不丢已承诺持久化的数据。

### Phase 2：证明真正的架构优势

- 独立 multi-AZ WAL tier。
- Metadata Raft + ownership fencing。
- Broker 在线增删。
- Transaction coordinator 和完整故障测试。
- Benchmark 决定是否引入 Monoio/io_uring。

**退出标准：** 1 TB partition ownership transfer 目标低于 5 秒，无历史数据搬迁；在明确硬件、负载和 AZ RTT 条件下，追求 `acks=all` Produce P99 < 10 ms。

这是设计目标，不是未经验证的性能承诺。

### Phase 3：形成产品护城河

- Schema Registry integration。
- Native Iceberg snapshot commit。
- Parquet compaction 和 schema evolution。
- DataFusion SQL 查询与历史 replay。
- 自动扩缩容、tenant isolation、成本可观测性。

**退出标准：** 同一 topic 可由 Kafka 客户端实时消费，同时由 Spark/Trino 直接查询，无需外部 ETL pipeline。

---

# 5. 最终技术选型

| 组件 | 决策 |
|---|---|
| Language | Rust |
| License | Apache 2.0 |
| Codebase | **Build from Scratch** |
| Runtime | Tokio-first，Hybrid-ready |
| Execution | Thread-per-core、Shared-nothing shards |
| I/O acceleration | Optional Monoio / io_uring |
| Protocol | Native Kafka Wire Protocol |
| Metadata | Embedded OpenRaft |
| Durability | Shared WAL + Object Storage |
| Local Disk | Disposable NVMe Cache（broker） |
| Lakehouse | Arrow + Parquet + Iceberg |
| SQL | DataFusion |
| Deployment | Single binary，multi-role |

**如果我是你，第一天不会写 io_uring，也不会先实现 Raft。**

我会先定义三个最关键的接口：`PartitionLog`、`DurableWAL`、`OwnershipManager`，然后跑通：

```text
Kafka Producer
    → Rust Broker
    → WAL
    → S3
    → Kafka Consumer
```

接着证明 broker 被彻底销毁后，另一台 broker 不需要复制历史数据就能接管 partition。

**这才是整个项目的核心技术价值。** Rust 和 io_uring 是性能工具，而存算分离、Kafka 原生兼容和 Lakehouse 原生集成才是产品存在的理由。


---

## 5. 三方模型第二轮交叉验证原文（Tokio vs Monoio & Tansu）

### 5.1 Gemini Neon Next (High)

先直接认账：你的质疑一针见血。之前“瓶颈是 I/O 所以 Tokio 够用”的表述过于粗糙——**恰恰因为瓶颈是本地 NVMe I/O，Iggy 和 Redpanda 才抛弃了 Tokio。**

### 1. 为什么 Iggy/Redpanda 选 Thread-per-Core + `io_uring`？适用于我们吗？

Iggy（迁 `compio`）和 Redpanda（Seastar）解决的不是计算瓶颈，而是三个**纯 I/O 与调度瓶颈**：
1. **`epoll` 不支持常规文件/块设备**：`tokio::fs` 只能把 `pwrite`/`fsync` 扔给 `spawn_blocking` 线程池。面对高并发 NVMe，线程切换与队列锁竞争直接打崩吞吐和尾延迟。
2. **Work-stealing 破坏局部性**：Tokio 跨核迁移 task 导致 CPU cache 失效与锁竞争，放大 P99/P999 抖动。
3. **Syscall 合并**：`io_uring` 通过共享 SQ/CQ ring buffer 批量提交网络与磁盘 I/O（配合 `O_DIRECT` 绕过 page cache），大幅削减 syscall 与中断开销。

**但架构定位决定瓶颈位置：**
- **Local-NVMe-First（Iggy / Redpanda）**：目标 sub-ms 延迟，瓶颈在**单核 syscall 速率、NVMe 队列深度与跨核同步**，必须全栈 Thread-per-Core + `io_uring`。
- **Object-Storage-First / Hybrid（AutoMQ / Tansu / 目标架构）**：
  - **S3-only 路径**：瓶颈在 S3 30–150ms RTT、TLS 与 HTTP 批处理，微秒级调度优化完全被淹没。
  - **Hybrid 路径**（本地 WAL 扛写 + 异步刷 S3/Iceberg）：**绝不能用 `tokio::fs` 写 WAL**，否则照样卡线程池。但本地磁盘热路径高度收敛在极窄的 WAL 接口（顺序写 + group commit），将其隔离进**独立绑核的 `io-uring` 线程（`WalBackend` trait）**，即可拿回绝大部分性能收益，而不必重写整个异步生态。

### 2. 正面对决：Option A（Tokio + 独立 `io-uring` WAL）vs Option B（Monoio + Tokio Bridge）

先 **Steelman `Monoio`**：能直接复用 `Rudis` 的肌肉记忆，`FusionDriver` 兼顾 `io_uring` 与 `epoll` 回退；Kafka TCP 收包到本地 WAL 落盘全在单核完成，无跨核/跨线程跳转；裸金属 NVMe 极端小包压测下 P99 上限确实更高，且 completion-based 所有权模型天然避免 `io_uring` 取消请求时的 UAF。

但一旦叠加 `object_store` / `iceberg-rust` / `openraft` / `DataFusion`：
- **P99 延迟**：**Local-WAL 模式**下，Option A 仅比 B 多一次无锁队列往返与唤醒开销（约 10–50μs），在 group commit 或云盘 EBS/PD（~0.5–2ms）下可忽略；若网络层后续采用 per-core `current_thread` Tokio + `SO_REUSEPORT`，还可进一步消除 work-stealing 抖动。**S3-only 模式**下两者无差别，B 反而多一次跨 runtime 搬运。
- **工程复杂度**：A 为单 runtime，背压、取消与优雅退出语义统一，仅 `WalBackend` 内部封装 `unsafe` 及 `pwritev`/`O_DIRECT` 兜底。B 需同时维护 `Send` vs `!Send`、readiness vs completion 两套模型，核配比、跨 runtime 背压与 OOM/死锁防护成本成倍上升。
- **Zero-copy Buffer**：下游生态的通用货币是 `Bytes`（`Send + Sync`、引用计数切片）；`Monoio` 要求 `IoBuf` 独占所有权。单向 `Vec<u8> -> Bytes` 虽可零拷贝，但遇到 Kafka batch 切片、多消费者 fan-out、反向回写或 `O_DIRECT` 对齐缓冲池回收时，B 极易退化为额外拷贝或复杂 `unsafe` 胶水。A 全链路原生 `Bytes`，仅在 `WalBackend` 边界通过对齐缓冲池（`O_DIRECT` + group commit）或持有所有权至 CQE 返回提交。
- **调试与社区效率**：A 原生具备 `tokio-console` 与完整 `tracing` 链路，绝大多数 Rust 贡献者即插即用；B 需手动透传跨 runtime span，尾延迟排障困难，`!Send` 与 `IoBuf` 心智负担也更高。

**最终投票：明确选择 Option A。**（唯一例外：若产品转为“裸金属 NVMe 极速队列、S3 仅作冷归档”，才走全栈 Thread-per-Core，且建议优先评估跨平台完成式抽象更彻底的 `compio`。）

### 3. Tansu 的关键启示：学什么 & 赢在哪

- **学·极简架构与低门槛**：无状态/无 Leader + S3 Conditional Writes 砍掉共识运维；可插拔存储（S3/Postgres/SQLite）让本地开发测试开箱即用。
- **学·轻量直写数据湖**：13–20MB 内存占用，内置 Avro/Protobuf/JSON Schema 校验并直出 Iceberg/Delta/Parquet（sink topics），精准命中流湖一体痛点。
- **赢·补齐 Hybrid 低延迟层**：Tansu 写入延迟被 S3 RTT 锁死；引入 `io-uring` 本地 WAL tier + 异步分层刷 S3，兼得 ms 级写入与对象存储低成本。
- **赢·补齐生产闭环与热读**：优先攻克 S3 compaction/retention/GC，再逐步补齐 transactions、ACLs、throttling，并用本地缓存加速热读，避免历史回溯打穿 S3。


---

### 5.2 Claude Opus 5.5 (High)

## 1. Iggy/Redpanda 为什么重写？对我们是否适用

**"瓶颈是 I/O"恰恰是重写的原因。** 这里的 I/O 指的是 local NVMe 上 I/O 路径本身的开销，不是 compute。

- **epoll 不支持 regular file。** `tokio::fs` 底层是 `spawn_blocking`，每次 write/fsync 都要跨线程 handoff 并经过 blocking pool 调度。在高 QPS、µs 级 NVMe 上，这部分开销成了主导。
- **work-stealing 会迁移 task。** 迁移导致 cache miss，表现为 P99/P999 jitter。
- **io_uring 提供：** SQ/CQ 批量提交 disk+net、O_DIRECT、registered buffers。再配 shard-per-core，基本不用锁。

**两种架构的瓶颈不在同一处：**

| | Local-NVMe-First (Iggy/Redpanda) | S3-First / Hybrid (AutoMQ/Tansu/我们) |
|---|---|---|
| 瓶颈 | syscall 和调度开销，在 µs 级 | S3 PUT 延迟（几十到几百 ms）、请求成本、TLS/SigV4/Parquet encode 的 CPU |
| io_uring 收益 | 决定性 | S3-only 模式下几乎为 0：调度 jitter 比 S3 延迟小 3–4 个数量级 |

- **Hybrid 的热路径只有 WAL。**
  - 用 `tokio::fs` 写 WAL：没有 group commit，没有 O_DIRECT 控制，P99 会失控。
  - 用专用 io_uring WAL thread：single-writer 顺序 append + batch fsync，能拿到大部分收益。多出的 channel hop 约 1–5µs，相对 fsync 可以忽略。
- **结论：** io_uring 只是一个局部组件的需求，不足以决定整个 runtime 的选型。

## 2. Option A vs Option B

**先 steelman Monoio：** 端到端 thread-per-core；`!Send` 意味着不需要 Arc/atomic；TCP 也走 io_uring；还能复用你写 Rudis 的经验。如果产品定位是"local NVMe 上 P99 打赢 Redpanda"，B 甚至纯 compio 都会赢。

| 维度 | A: Tokio + io_uring WAL thread | B: Monoio + Tokio bridge |
|---|---|---|
| P99，Local-WAL 模式 | 多一次 hop，约慢 5–20µs | 理论上略优 |
| P99，S3-only 模式 | 原生 | 更差：每个请求往返穿 bridge，两个 runtime 抢 core |
| 复杂度 | 一个 runtime + 一个隔离的 `WalBackend` | 两套 I/O model；cancel 语义、timer、shutdown 顺序、跨 bridge backpressure、tracing context 都要做两份 |
| zero-copy | 打平 | 打平 |
| 可调试性与社区 | tokio-console、tracing、贡献者熟悉 | monoio 0.2.x 社区小、release 节奏慢；io_uring 的 cancel-safety 坑多 |

- **zero-copy 为什么打平：** `Bytes` 是 Send 的 owned buffer，在 A 里可以一路送进 io_uring；monoio 开 bytes feature 后同样可用。O_DIRECT 要求对齐，两边都得 copy 一次。
- **部署风险：** Docker/K8s 的 seccomp 常禁用 io_uring。不管选哪个，pwritev fallback 都必须有。这一点削弱了 B 的核心优势。
- **折中手段：** A 可以用 per-core `current_thread` + `SO_REUSEPORT`，拿回大部分 locality 收益。

**最终投票：Option A。**
- 保留 `WalBackend` trait 作为退路。
- 重新评估的触发条件：benchmark 证明 local-WAL 模式下 produce-ack 的 P99 主要被 cross-thread hop 拖住。到那时再把 WAL shard 换成 monoio/compio。

## 3. Tansu 的启示

- **做对的①：** stateless broker，S3 conditional write / Postgres 作为 source of truth，failover 和弹性几乎零成本。它用 Tokio 加 13–20MB 内存也说明了 S3-first 场景下 runtime 不是瓶颈。
- **做对的②：** broker 端 schema validation 加 sink topic 直写 Iceberg/Delta，即"Kafka 作为 lakehouse 入口"，这是真实的差异化价值。
- **超越点①：** 可选的 NVMe/EBS io_uring WAL tier，group commit，写入 WAL 即 ack，再异步上传 S3。P99 可从几百 ms 降到 ms 级。
- **超越点②：** 补齐 Kafka parity（transactions、idempotence、ACL、quota）和 S3 compaction/retention。多 partition 合并成一个 object 写入，降低 PUT 成本。


---

### 5.3 GPT-6.3 Astra (High)

## 1. 为什么 I/O 是瓶颈，反而更应该选 `io_uring`？

**你的反驳是对的。我之前用「MQ 是 I/O-bound」来支持 Tokio，逻辑上不够严谨。关键是：哪一种 I/O？**

Iggy 重写的核心动机：

- **Disk I/O**：`epoll` 不支持普通文件和块设备，`tokio::fs` 依赖 blocking thread pool。高并发 NVMe 下，线程调度、队列等待、上下文切换都会放大尾延迟。
- **CPU locality**：Work-stealing 可能导致任务迁移、cache miss 和跨核同步。Thread-per-Core + partition ownership 能减少这些开销。
- **Batching**：`io_uring` 通过 SQ/CQ 批量提交和回收磁盘、网络请求，降低 syscall 开销。

Redpanda 的 Seastar 也遵循类似理念，但它并非从 Tokio 重写，也不能将其性能全部归功于 `io_uring`。

| 架构 | 主要瓶颈 | `io_uring` 价值 |
|---|---|---|
| Iggy / Redpanda | Local NVMe + TCP | 极高 |
| Tansu S3-only | S3 RTT、HTTP、TLS | 相对有限 |
| AutoMQ / 我们的 Hybrid | 前台 WAL，后台 S3 | WAL 路径极高 |

**Hybrid 架构下，只要 ACK 依赖本地 WAL 持久化，Iggy 的论据就完全适用于这条路径。** 但不意味着整个系统都必须换 runtime。

## 2. Tokio vs Monoio：正面对决

| 维度 | A：Tokio + 独立 uring WAL | B：Monoio + Tokio bridge |
|---|---|---|
| Local-WAL P99 | 优秀，但有跨线程通信 | **潜力更高**，TCP→WAL 同核闭环 |
| S3-only P99 | **占优或持平** | S3 RTT 主导，bridge 无明显收益 |
| 工程复杂度 | **较低**，隔离存储驱动 | 双 runtime、背压、取消、关闭协调 |
| Zero-copy | `Bytes` 共享方便 | Owned buffer 天然适配 completion I/O |
| Debug / 社区 | **明显占优** | 跨 runtime tracing、贡献门槛较高 |

**替 Monoio 说句公道话**：你已经写过 Rudis，学习成本不是问题。`FusionDriver` + shard-local state + owned buffers，能让 Kafka TCP、解析、WAL append、ACK 全程保持同核。这是 A 很难完全复制的优势。跨 runtime 传递 `Bytes` 也不必然复制 payload。

### 最终投票：A，但不是传统 Tokio 架构。

- Kafka：Tokio `current_thread` per core + partition affinity。
- WAL：`WalBackend` + 独立 `io_uring` worker，支持 group commit，fallback 到专用线程 `pwritev`，按需 `O_DIRECT`。
- 后台：Tokio 运行 `object_store`、Iceberg、OpenRaft、DataFusion。

如果实测发现跨线程 WAL handoff 主导 P99.9，我会改投 B。**在此之前，不为尚未证实的瓶颈支付双 runtime 的长期维护成本。**

## 3. Tansu：学什么，超越什么？

- **学架构**：Stateless broker + pluggable storage，降低运维复杂度。
- **学产品**：Schema validation + 原生 Iceberg/Delta sink，而非再造 Kafka Connect。
- **超越性能**：增加低延迟 NVMe WAL + 异步 S3 分层，明确复制与 ACK 持久性语义。
- **超越完整性**：补齐 Kafka transactions、ACL、throttling、compaction 和 retention。

**一句话：学 Tansu 的产品架构，学 Iggy 的数据路径，而不是照搬任何一方的 runtime 选择。**


---

## 6. 最终三方共识与 Day-1 暂定拍板清单

| 决策维度 | 三方一致结论 | 核心理由 |
| :--- | :--- | :--- |
| **Codebase 策略** | **Build from Scratch（从头自研）**，不 Hard-Fork Iggy | Iggy 的自定义协议/模型 + 存算一体本地盘 + VSR 与 Kafka 原生兼容、零迁移扩缩容、Lakehouse 原生直写存在根本结构冲突 |
| **主异步运行时** | **定死 `Tokio`**（前端可用 per-core `current_thread` + `SO_REUSEPORT`），**不用 `monoio`/`compio`** | 100% 原生兼容 `kafka-protocol` / `object_store` / `arrow` / `parquet` / `iceberg-rust` / `datafusion` / `openraft`，避免双 runtime 维护债 |
| **本地磁盘 `io_uring`** | **仅作为 `WalBackend` 独立同步线程的加速后端**（探测失败自动降级 `pwritev` + `O_DIRECT`） | 避开 `tokio::fs` 线程池瓶颈，同时保留 Docker/K8s/老内核/macOS 开箱即用 |
| **CPU 重活隔离** | 独立 **`rayon` 线程池** | 隔离 Zstd/LZ4 压缩、CRC32C、Arrow/Parquet 编码，防止饿死网络线程拉爆 P99 |
| **存储与延迟分层** | **存算分离（Shared WAL + S3/GCS Streamset）+ 本地可丢弃 NVMe 缓存** | 按 Topic 可配 Low-Latency（WAL 扛 ms 级写）与 Cost-Optimized（Zero-Disk 直写 S3）；多分区聚合写降低 S3 PUT 成本 |
| **元数据与扩缩容** | 单一轻量 **`MetaStore`**（内嵌 3 节点 `openraft` + `lease_epoch` fencing），绝不为每分区跑 Raft/VSR | Broker 无状态，1 TB 分区秒级无数据搬迁 Rebalance；AZ 感知路由消除跨 AZ 流量 |
| **Lakehouse 零 ETL** | 后台异步 Compactor 消费已提交 WAL/S3 Log，转 Parquet 通过 `iceberg-rust` 原子提交 Snapshot（记录 offset 保证 Exactly-Once） | 同一份数据既可被 Kafka 客户端实时消费与冷回溯，又可被 DuckDB / DataFusion / Spark / Trino 直接查询 |
| **产品差异化口号** | **学 Tansu 的产品架构，学 Iggy/Redpanda 的数据路径，学 AutoMQ 的存算分离** | 填补“Apache 2.0 + Rust + 原生 Kafka + 低延迟混合 WAL + 原生 Iceberg”的市场空白 |
