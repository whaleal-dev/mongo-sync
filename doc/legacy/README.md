# 历史设计资料：DDT 时期

本目录归档项目前身 **DDT（Document Data Transfer）** 的源码级设计文档与架构图，作为 mongo-sync 的**设计沿革补充说明**。

> ⚠️ **阅读口径**：这些文档描述的是 **DDT 自身实现**，不是 mongo-sync 的当前实现。文中提到的类名、配置项、线程模型、风险与验证状态均以 DDT 为对象。mongo-sync 的当前架构以 [ARCHITECTURE.md](../ARCHITECTURE.md) 为准，使用方式以 [使用手册](../README.md) 为准。
>
> 本项目曾用名 DDT、MongoT；两者是独立工程，不是同一套代码的改名。完整对照见 [EVOLUTION.md](EVOLUTION.md)。

## 先看这一篇

| 文档 | 作用 |
|---|---|
| **[EVOLUTION.md](EVOLUTION.md)** | **DDT → mongo-sync 演进对照**：同步模式映射、11 项一致性风险逐条状态、外围能力补齐、验证状态对照。建议优先读。 |

## 归档原文（DDT 时期，原样保留）

| 文档 | 内容 | 原文基线 |
|---|---|---|
| [SYNC_DESIGN.md](SYNC_DESIGN.md) | 总体同步设计、四种模式、连接、全量/实时链路、一致性边界、验证状态 | 2026-09-15 |
| [FULL_SYNC.md](FULL_SYNC.md) | 全量：命名空间发现、`_id` 范围切分、缓存与反压、批量写、并发边界 | 2026-09-15 |
| [REALTIME_SYNC.md](REALTIME_SYNC.md) | 实时：Oplog/ChangeStream 双链路、分桶、DDL 实现矩阵、位点与延迟边界 | 2026-09-15 |
| [BACKUP.md](BACKUP.md) | 独立 Oplog 备份：5 参数、tailable cursor、ts 索引、固定 Writer 模型 | 2026-09-15 |

> 原文仅加了顶部历史声明与标题后缀，**正文未改写**，以保证历史记录可追溯。文中结论对应的是 DDT 当时的源码状态，不代表 mongo-sync 现状。

## 架构图（历史图示）

| 图示 | 文件 |
|---|---|
| DDT 系统架构 | [system-architecture.svg](images/system-architecture.svg) |
| DDT 端到端数据流 | [system-dataflow.svg](images/system-dataflow.svg) |
| 全量架构 / 数据流 | [full-architecture.svg](images/full-architecture.svg) · [full-dataflow.svg](images/full-dataflow.svg) |
| 实时架构 / 数据流 | [realtime-architecture.svg](images/realtime-architecture.svg) · [realtime-dataflow.svg](images/realtime-dataflow.svg) |
| 备份架构 / 数据流 | [backup-oplog-architecture.svg](images/backup-oplog-architecture.svg) · [backup-oplog-dataflow.svg](images/backup-oplog-dataflow.svg) |

> 图中文字含 `DocumentDataTransfer` / `DDT.properties` 等前身标识，属历史资料，勿当作 mongo-sync 当前架构图使用。

## 与当前文档的关系

| 你现在要找的 | 去这里 |
|---|---|
| mongo-sync 当前模块图、能力清单、漏洞与限制 | [ARCHITECTURE.md](../ARCHITECTURE.md) |
| mongo-sync 全量/增量概念与同步模式 | [概念总览](../concepts/overview.md) · [同步模式](../guide/sync-modes.md) |
| mongo-sync 的 Oplog 备份与分片操作用法 | [backup-and-sharding.md](../backup-and-sharding.md) |
| DDT 当年怎么做、为什么演进成现在 | 本目录 [EVOLUTION.md](EVOLUTION.md) |
