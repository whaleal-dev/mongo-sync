<p align="center">
  <img src="doc/assets/banner.svg" alt="mongo-sync — MongoDB 文档同步 SDK" />
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Java-8-ED8B00" alt="Java 8" />
  <img src="https://img.shields.io/badge/MongoDB-3.2%2B-13AA52" alt="MongoDB 3.2+" />
  <img src="https://img.shields.io/badge/Sink-MongoDB%20%7C%20Kafka-2E86C1" alt="Sink: MongoDB | Kafka" />
  <img src="https://img.shields.io/badge/verify-COUNT%20%7C%20ID%20%7C%20FULL-0A7EA4" alt="verify: COUNT / ID / FULL" />
  <a href="https://github.com/whaleal-dev/mongo-sync/stargazers"><img src="https://img.shields.io/github/stars/whaleal-dev/mongo-sync?color=yellow" alt="GitHub stars" /></a>
  <a href="https://github.com/whaleal-dev/mongo-sync/commits/main"><img src="https://img.shields.io/github/last-commit/whaleal-dev/mongo-sync?label=last%20commit" alt="last commit" /></a>
</p>

# mongo-sync

**作者**：[HP](https://docs.whaleal.com/resume-site/)，公众号自媒体写作者、互联网技术与产品人，一线 AI 实践者，主要实践方向包括自媒体写作、知识管理和 AI 编程工具／产品。

- 作者简介：[经历、技术背景与实践](https://docs.whaleal.com/resume-site/)
- [whaleal-dev 公开仓库](https://github.com/whaleal-dev)：组织开源项目、源码与更新。

**MongoDB 文档同步 SDK / 工具**（Java 8+）

> **项目沿革**：本项目曾用名 DDT（Document Data Transfer）、MongoT。

**主路径：MongoDB → MongoDB**（自建 / 云上均支持）。  
同构兼容库亦可：Amazon **DocumentDB**、阿里云 **DDS** 等 MongoDB 协议兼容的文档库。  
**Kafka Sink**：`sink.type=kafka`，把变更写成 mongo-kafka 兼容的 Change Stream 消息，供下游消费或再经 mongo-kafka Sink 落库。

面向迁移、灾备、多活与跨架构搬迁：一套 API / 一条命令，完成 **全量 + 增量**、**DDL 跟随**、**多库表过滤** 与 **数据校验**。可嵌入 Java 业务进程，也可脚本启动。

```bash
./bin/mongosync.sh -f conf/mongo-sync.properties   # 启动同步
./bin/mongosync.sh --config conf/mongo-sync.properties --shutdown
./bin/verify.sh    -f conf/mongo-verify.properties # 数据比对
```

**QQ 交流群：`983986505`**（使用问题、需求反馈、经验交流欢迎加群）

---

## 为什么选 mongo-sync

| 诉求 | mongo-sync 怎么做 |
|------|-------------------|
| Mongo → Mongo 主路径 | 全量∥增量、DDL、分桶有序写，覆盖迁库 / 灾备主场景 |
| Mongo → Kafka | `sink.type=kafka`，消息格式对齐 mongo-kafka Source（Change Stream JSON/BSON） |
| 同构上云（DocumentDB / DDS） | 标准 Mongo 驱动写入协议兼容库，便于迁云 |
| 迁库 / 扩容不停服 | 全量∥增量并行（`FULL_AND_INCREMENTAL`），UPSERT 兜底窗口重复 |
| 跨架构互传 | 自动识别 standalone / 副本集 / 分片，匹配读任务（Oplog / ChangeStream） |
| 分片集群增量 | mongos 拉全量 + ChangeStream@mongos（MongoDB 3.6+；不再提供多分片 OPLOG） |
| 大表全量加速 | 按 `_id` 切段多任务并行读 |
| 结构一起走 | 启动预建集合 / 索引；运行中 DDL（删表、改名、建删索引）可落地 |
| 写序与吞吐 | `_id` 分桶 + LMAX Disruptor 背压；唯一索引自动有序写 |
| 可嵌入 / 可脚本 | SDK（`MongoSyncClient`）或 `mongosync.sh` 配置文件启动 |
| 迁完可验 | `verify.sh`：COUNT / ID / FULL 三种比对 |

Sink **不感知** 捕获协议——无论 Oplog 还是 ChangeStream，统一变成 `TransferEvent` / `DdlEvent` 再写入 Sink。

---

## 和 rds-sync 怎么选

二者是姊妹产品，控制面（`start` / `pauseIncremental` / `canCommit` / `commit`、全量∥增量、分桶有序）对齐，**数据面互不替代**：

| | [mongo-sync](https://github.com/whaleal-dev/mongo-sync)（本仓） | [rds-sync](https://github.com/whaleal-dev/rds-sync) |
|--|------|---------|
| 源 | MongoDB（Oplog / ChangeStream） | MySQL / Oracle / PostgreSQL |
| Sink | MongoDB、DocumentDB / DDS、Kafka（Change Stream） | MySQL JDBC、Kafka（行级 envelope） |
| 事件契约 | `TransferEvent` / `DdlEvent` | `RowChange` / `DdlEvent` |
| 典型场景 | 迁库、灾备、分片升级、投递 Kafka | 异构关系库搬迁、投递 Kafka、国产化转型 |

需要 MySQL / Oracle / PostgreSQL 时请走 **[rds-sync](https://github.com/whaleal-dev/rds-sync)**，不要在本仓找 JDBC 源。

---

## 核心能力一览

- **四种同步模式**：仅全量、全量∥持续增量、全量后追平再停、仅增量  
- **双Sink 形态**：MongoDB（默认）/ Kafka（mongo-kafka Change Stream 消息）  
- **双捕获通道**：ChangeStream（推荐 / MongoDB 7.0+）；Oplog 3.2–6.0（V1/V2/V3 解析）  
- **架构自适应**：`capture.mode=AUTO` 按源端拓扑匹配读计划（禁止在 mongos / standalone 上误拉 Oplog）  
- **多库表**：白/黑名单、`ns` 变换（`MongoMultiSyncClient`）  
- **元数据**：`bootstrapCollection` / `bootstrapIndexes` 可分别开关；支持跳过 TTL 索引  
- **位点**：可选文件持久化（`offset.store.dir`）+ 周期心跳日志  
- **迁移状态机**：`MigrationProgress` / `canCommit` / `commit`；`canCommit` 要求全量完成、pipeline 排空，且增量滞后 ≤ `commit.max.lag.ms`（默认 10000）  
- **捕获窗口告警**：全量∥增量期间监控锚定位点相对 oplog 最早条目的余量（`window.warn.seconds`，默认 3600）；逼近阈值打 `WINDOW WARN`  
- **独立增量 pause**：`pauseIncremental` / `resumeIncremental`（全量可继续；HTTP：`/api/v1/pauseIncremental`）  
- **校验**：`VerifyMain` 支持单表 / 多表白名单  

---

## 高效数据校验

`verify.sh` 提供独立于同步链路的事后比对（`COUNT` / `ID` / `FULL`）：

- **总量**：`COUNT` 比对两端文档数
- **内容**：`FULL` 比对 `_id` 与文档内容（可忽略自动维护字段）
- **缺漏**：`ID` 双向查「源端有 Sink 无」与「Sink 有源端无」

> 边界：校验**不是快照读**（并发写入下有瞬时差异），且**不校验索引与结构**——"校验通过"不等于"索引/结构一致"。索引与结构由同步侧元数据预建与 DDL 跟随负责。完整语义见 [一致性说明](doc/guide/consistency.md) 与 [数据校验](doc/guide/verify.md)。

---

## 多种数据同步方案

- 全量数据复制
- 实时数据同步
- 增量数据同步
- 自定义同步范围
- 复合数据同步方案

---

## 高速数据同步机制

- 按 `_id` 切段并行读 + 分桶有序写 + Disruptor 背压
- 写线程数 / 批次大小 / 桶数 / 队列容量均可配置（`sink.writer.threads`、`sink.batch.size`、`bucket.num`、`bucket.queue.capacity`）
- 堆内存由 `JAVA_OPTS` 控制，可按需调整
- 支持多库表并传

> 吞吐取决于源/目标端性能、网络与配置，请以自身环境压测为准，不承诺固定带宽利用率。

---

## 部署简单、稳定高效

- 体积小巧
- 断点续传
- 支持多版本 MongoDB 同步

---

## 源端读能力（简表）

| | 全量 | Oplog | ChangeStream |
|--|------|-------|--------------|
| standalone | ✅ | ❌ | ❌（仅 `FULL`） |
| 副本集 | ✅ | ✅ | ✅ |
| mongos | ✅ | ❌（改写为各 shard） | ✅ |
| 某 shard | — | ✅ | — |

---

## 30 秒上手

### 1. 脚本启动（推荐体验）

```bash
cd mongo-sync
chmod +x bin/*.sh
# 编辑配置：源/Sink URI、库表或 namespace.white
cp doc/examples/mongo-sync.example.properties my-sync.properties

./bin/mongosync.sh -f my-sync.properties
# Ctrl+C 优雅停止

./bin/verify.sh -f doc/examples/mongo-verify.example.properties
```

### 2. 嵌入式 SDK

```java
MongoSyncClient sync = MongoSyncClient.create(MongoSyncClient.builder()
        .sourceUri("mongodb://src/?replicaSet=rs0")
        .sinkUri("mongodb://sink")
        .mapCollection("demo", "orders")
        .captureMode(CaptureMode.AUTO)
        .syncMode(SyncMode.FULL_AND_INCREMENTAL)
        .offsetStoreDir("./data/offsets")
        .writeErrorHandler((bucket, event, err) -> {
            // 生产务必处理写失败
        }));
sync.start();
```

多库表：

```java
MongoMultiSyncClient multi = MongoMultiSyncClient.create(MongoMultiSyncConfig.builder()
        .sourceUri("mongodb://src/?replicaSet=rs0")
        .sinkUri("mongodb://sink")
        .namespaceWhite("demo;app.orders")
        .syncMode(SyncMode.FULL_AND_INCREMENTAL)
        .offsetStoreDir("./data/offsets")
        .writeErrorHandler((bucket, event, err) -> { }));
multi.start();
```

Kafka Sink（`sink.uri` 为 bootstrap servers）：

```java
MongoSyncClient.create(MongoSyncClient.builder()
        .sourceUri("mongodb://src/?replicaSet=rs0")
        .sinkUri("127.0.0.1:9092")
        .sinkType(SinkType.KAFKA)
        .mapCollection("demo", "orders")
        .kafkaTopicPrefix("mongo")
        .syncMode(SyncMode.FULL_AND_INCREMENTAL)
        .offsetStoreDir("./data/offsets")
        .writeErrorHandler((bucket, event, err) -> { }));
```

---

## 常见问题（FAQ）

### 支持哪些数据同步方式？

支持多种数据同步方案，包括全量数据复制、实时数据同步、增量数据同步、自定义同步范围以及复合数据同步方案，可根据业务需求灵活选择。

### 数据校验功能有哪些？

`verify.sh` 提供 `COUNT`（总量）、`ID`（缺漏）、`FULL`（内容）三种事后比对，可接 CI。注意它不是快照读，也不校验索引与结构；切流前应配合人工复核。详见 [数据校验](doc/guide/verify.md) 与 [一致性说明](doc/guide/consistency.md)。

### 同步性能如何？

按 `_id` 切段并行读、分桶有序写、Disruptor 背压，写线程/批次/桶数/队列均可配置，支持多表并传；配 `offset.store.dir` 支持断点续传。吞吐取决于源/目标端与网络，请以自身环境压测为准。

### 要同步 MySQL / Oracle / PostgreSQL 用哪个？

用姊妹产品 [rds-sync](https://github.com/whaleal-dev/rds-sync)。mongo-sync 只做文档库（MongoDB / 协议兼容库 / Kafka Sink）；关系库的全量切分、JDBC 写入和 binlog/redo/WAL 增量在 rds-sync。两边的同步模式与迁移控制 API 故意对齐，便于同一套运维习惯。

---

## 文档

| 文档 | 说明 |
|------|------|
| **[doc/使用手册](doc/README.md)** | **面向接入方与运维的完整手册**：快速开始 / 配置全解 / 同步模式 / SDK 与 HTTP 控制面 / 数据校验 / 运行排障 |
| [bin/README.md](bin/README.md) | 脚本入口详解 |
| [doc/backup-and-sharding.md](doc/backup-and-sharding.md) | Oplog 备份入口与分片元数据（对齐 DDT 的 backup / clusterInfoSet 能力） |
| [doc/ARCHITECTURE.md](doc/ARCHITECTURE.md) | 架构、能力清单与已知限制 |
| [doc/guide/consistency.md](doc/guide/consistency.md) | **一致性语义权威口径**：at-least-once、幂等边界、位点时机、校验边界、写失败语义 |
| [doc/design/offset-after-write-proposal.md](doc/design/offset-after-write-proposal.md) | 方案评审稿：写成功后推进位点（未实现，待评审） |
| [doc/legacy/README.md](doc/legacy/README.md) | 前身 DDT 的设计文档与架构图归档（历史资料）；演进对照见 [EVOLUTION.md](doc/legacy/EVOLUTION.md) |
| [doc/examples/mongo-sync.example.properties](doc/examples/mongo-sync.example.properties) | 同步配置示例 |
| [doc/examples/mongo-sync-kafka.example.properties](doc/examples/mongo-sync-kafka.example.properties) | Kafka Sink配置示例 |
| [doc/examples/mongo-verify.example.properties](doc/examples/mongo-verify.example.properties) | 校验配置示例 |
| [doc/oplog/](doc/oplog/) | 各版本 Oplog 样例 |
| [rds-sync](https://github.com/whaleal-dev/rds-sync) | 关系库同步（MySQL / Oracle / PostgreSQL） |

---

## 适用场景

- **MongoDB → MongoDB**：迁库、扩容、跨机房 / 多活（主推）  
- **MongoDB → Kafka**：变更投递到 Kafka，格式对齐 mongo-kafka Source  
- **同构上云**：自建 Mongo → DocumentDB / DDS 等协议兼容库  
- **灾备与只读副本**：持续增量同步到备端  
- **架构升级**：副本集 ↔ 分片、跨版本（捕获通道随版本自动收紧）  
- **业务内嵌同步**：以 SDK 嵌入现有 Java 服务，统一事件模型  
- **关系库搬迁**：不在本仓；见 [rds-sync](https://github.com/whaleal-dev/rds-sync) 

> 生产请配置 `offset.store.dir`、注入 `SyncWriteErrorHandler`，切换前用 `verify.sh` 抽检。DocumentDB / DDS 与社区版在部分算子、DDL 上可能有差异，迁云前务必验证。更细限制见 [架构说明](doc/ARCHITECTURE.md)。

---

---

## 交流与支持

- QQ 交流群：**983986505**
