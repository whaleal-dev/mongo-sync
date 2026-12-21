# DDT → mongo-sync 演进对照

> 本文把前身 DDT 的源码级设计结论与 mongo-sync 当前实现逐条对照，说明**哪些被继承、哪些被重写、哪些边界仍在**。DDT 原文归档在本目录，口径见 [README.md](README.md)。当前架构与能力清单以 [ARCHITECTURE.md](../ARCHITECTURE.md) 为准。

## 0. 口径与结论摘要

- 两者是**独立工程**，不是同一套代码的改名：包名（`com.whaleal.ddt` vs `com.whaleal.third.mongo.sync`）、Maven 模块（6 vs 5）、Java 文件数（64 vs 99）、提交历史均不同。
- DDT 是 2021 年那版同步引擎的原始工程，现已停止维护；mongo-sync 是后来独立重写的现役产品。
- DDT 的五项能力面中，4 项被 mongo-sync 覆盖或超越；2 项外围能力（Oplog 备份、分片元数据）于 2026-12-21 补齐（commit `a9a4e78`）。
- 本文的"已修/改善"以**当前源码可核**的为依据；无MongoDB 端到端环境的不写"已验证"。

## 1. 同步模式映射

| DDT `syncMode` | DDT 行为 | mongo-sync `SyncMode` | 差异 |
|---|---|---|---|
| `all` | 仅全量（串行） | `FULL` | 语义一致 |
| `realTime` | 仅实时 | `INCREMENTAL` | 语义一致 |
| `allAndIncrement` | 全量完成后回放**全量窗口闭区间**，追完即停 | `FULL_THEN_CATCH_UP` | 语义接近：后者追平后停止 |
| `allAndRealTime` | 全量完成后持续消费 | `FULL_AND_INCREMENTAL` | **mongo-sync 为 `AND`=全量∥增量并行并持续**，强于 DDT 的串行衔接 |

> DDT 的组合模式是"全量完成后才启动实时"，因此要求源端 Oplog/Change Stream 历史覆盖整个全量窗口。mongo-sync 的并行模式从全量**开始前**的 oplog ts / `startAtOperationTime` 消费，重复靠 UPSERT 兜底。

## 2. DDT 一致性风险 → mongo-sync 当前状态

逐条对应 DDT [SYNC_DESIGN.md](SYNC_DESIGN.md) §5 的风险表。**"仍存在"表示当前源码仍是同类边界，不因改名而消失。**

| # | DDT 风险 | mongo-sync 当前状态 | 依据 |
|---|---|---|---|
| 1 | 全量期间源数据变化，无快照一致性 | **改善**：`FULL_AND_INCREMENTAL` 并行 + UPSERT 兜底窗口重复；`FULL_THEN_CATCH_UP` 仍有衔接窗口 | [ARCHITECTURE.md](../ARCHITECTURE.md) §2 |
| 2 | 混合 `_id` 类型切分越界（`$type` 未带到后续查询） | **已修**：`FullSyncRangeSplitter` 切分与扫描均带 `$type`，按 BSON 类型分别取 min/max；有 `FullSyncRangeSplitterTest` | `mongo-source-client/.../full/FullSyncRangeSplitter.java` |
| 3 | 切分查询连续失败时按末段处理，可能提前结束 | **仍存在（同类边界）**：3 次重试后仍回退 `IdRange(min, typeMax, isMax=true)`；无类型命中时回退整表单区间 | `FullSyncRangeSplitter.splitOne()` |
| 4 | 范围生成器活动计数 vs 提交器退出的竞态 | **架构不同，不再适用**：mongo-sync 用 Disruptor RingBuffer + 显式线程池，不存在 DDT 的 `SubmitSourceTask` 提前退出模型 | [ARCHITECTURE.md](../ARCHITECTURE.md) §2 |
| 5 | 全量异常续读可能重复写入 | **部分改善**：按 `_id` 分段重读，段内幂等由 Sink UPSERT / `onConflict` 兜底；未做死信队列 | [ARCHITECTURE.md](../ARCHITECTURE.md) §4 |
| 6 | 增量位点仅内存，无统一提交协议 | **已改善**：`FileOplogOffsetStorage` 文件持久化（按 ns）；但"位点在 Source 回调后即保存、崩溃可能丢未落库事件"仍是中风险 | `mongo-sync-client/.../offset/FileOplogOffsetStorage.java`、[ARCHITECTURE.md](../ARCHITECTURE.md) §4 |
| 7 | 自定义 Oplog 集合固定读 `local.oplog.rs` | **架构不同**：V1/V2/V3 Oplog 解析器 + ChangeStream@mongos；≥7.0 强制 ChangeStream（构建期校验） | [ARCHITECTURE.md](../ARCHITECTURE.md) §3 |
| 8 | `delayTime` 实现不是精确延迟 | **已改善**：`canCommit` + `commit.max.lag.ms` 控制提交延迟（语义为"何时可提交"，非 DDT 的 reader sleep） | [ARCHITECTURE.md](../ARCHITECTURE.md) §3 |
| 9 | 批写失败降级单条，单条失败只记日志、无死信 | **部分改善**：提供 `SyncWriteErrorHandler`；**未注入时仍只 stderr、不自动重试** | [ARCHITECTURE.md](../ARCHITECTURE.md) §4 |
| 10 | DDL 覆盖不全（ChangeStream 多项空实现）+ 全局排空无事务保证 | **已改善**：`DdlType` 六种（建/删集合、改名、删库、建/删索引）均有 `DdlApplier`；DDL barrier TOCTOU 已修；但 ChangeStream 集合级 watch 对库级事件仍可能收不全 | [ARCHITECTURE.md](../ARCHITECTURE.md) §3/§4 |
| 11 | 多处 `System.exit(1)`，无优雅排空 | **已改善**：`canCommit`/`commit` 控制面 + `pauseIncremental` 独立暂停，支持有序收尾 | [ARCHITECTURE.md](../ARCHITECTURE.md) §3 |

## 3. 补齐的外围能力（DDT 有、原 mongo-sync 无）

| 能力 | DDT 机制（历史实现） | mongo-sync 补齐 | 当前文档 | 离线测试 |
|---|---|---|---|---|
| Oplog 备份 | `BackUp.main` 5 参数 + tailable cursor + `ts` 索引 + 128 条无序批量写 + 12 固定 Writer | `OplogBackup` / `OplogBackupMain`，同参数顺序与机制；改进为优雅停机、位点随事件落库、队列/线程数可配 | [backup-and-sharding.md](../backup-and-sharding.md) §1 · [BACKUP.md](BACKUP.md)（历史） | 7 项 |
| 分片元数据 | `clusterInfoSet` 4/5/6/7：`enableSharding`/建分片键/更新 `config.settings`/预切 Chunk | `ShardMetadataBootstrap` / `ShardMetadataMain`，命令格式对齐；**默认 dryRun，显式 `--execute` 才下发** | [backup-and-sharding.md](../backup-and-sharding.md) §2 | 5 项 |

> 两者**都不接入同步主链路**。分片 admin 操作执行前须备份 `config` 库并准备回滚方案。

## 4. 验证状态对照（如实标注边界）

| 维度 | DDT（文档基线 2026-09-15） | mongo-sync（当前） |
|---|---|---|
| 自动化测试 | 0 个有效测试（测试类被注释或执行数 0） | **9 个测试类**，`mvn test` 全绿 |
| Java 运行时 | 17 | **8+**（Caffeine 2.9.3 / Disruptor 3.4.4） |
| 编译构建 | 12 个 Maven 模块 `mvn test` 成功 | 5 个业务模块 `mvn test` 成功 |
| 端到端验证 | **未验证**（无真实副本集/分片集群） | **未验证**（本机无 MongoDB / 分片集群环境） |
| 故障恢复 / 滑动窗口 / DDL 并发压测 | 无证据 | 无证据 |

> mongo-sync 能给出的是**编译通过 + 离线单测**，不能给出"真实数据同步正确"的背书。这一点与 DDT 当年相同，不因代码重写而自动成立。

## 5. 仍存在的边界（当前，非历史）

摘自 [ARCHITECTURE.md](../ARCHITECTURE.md) §4，与 DDT 风险无直接继承关系，但同样需要按场景评估：

- 写失败默认仅 stderr，未注入 `SyncWriteErrorHandler` 时不自动重试。
- 位点在 Source 回调后即保存：异步写入崩溃时可能丢未落库事件。
- ChangeStream 集合级 watch：多表独立 watch，库级事件（如 `dropDatabase`）可能收不全；Oplog 更完整。
- 分片 orphan / balancer：走 ChangeStream@mongos，未做 orphan 文档过滤。

## 6. 归档资料索引

| 文档 | 内容 |
|---|---|
| [README.md](README.md) | 历史资料口径与总索引 |
| [SYNC_DESIGN.md](SYNC_DESIGN.md) | DDT 总体同步设计、模式、一致性边界与验证状态 |
| [FULL_SYNC.md](FULL_SYNC.md) | DDT 全量：`_id` 切分、缓存、写入、竞态 |
| [REALTIME_SYNC.md](REALTIME_SYNC.md) | DDT 实时：Oplog/ChangeStream、DDL 矩阵、位点 |
| [BACKUP.md](BACKUP.md) | DDT Oplog 备份：5 参数、tailable、批量写 |
| [images/](images/) | 8 张 DDT 架构 / 数据流 SVG（历史图示） |
