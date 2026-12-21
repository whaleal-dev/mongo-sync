> ⚠️ **历史资料（DDT 时期）**：本文原样归档自项目前身 DDT 的全量同步模块文档，描述的是 **DDT 自身实现**。mongo-sync 当前的全量切分已修复本文 §3.3 的混合 `_id` 类型越界问题（切分与扫描均带 `$type`），实现见 `FullSyncRangeSplitter`；当前架构见 [ARCHITECTURE.md](../ARCHITECTURE.md)，演进对照见 [EVOLUTION.md](EVOLUTION.md)。

# Full 全量同步模块（DDT 历史实现）

`full` 负责把匹配的源端集合切成 `_id` 范围任务，并通过并行读、有界缓存和批量写完成全量复制。

![Full 架构](images/full-architecture.svg)

![Full 数据流](images/full-dataflow.svg)

## 1．模块组成

| 子模块 | 主要类 | 职责 |
|---|---|---|
| `full-common` | `SpliceNsData`、`GenerateSourceTask`、`SubmitSourceTask`、`FullMetaData` | 切分、调度、缓存和抽象读写任务 |
| `full-sync` | `FullSyncReadTask`、`FullSyncWriteTask` | MongoDB 同步驱动实现 |
| `execute` | `BaseFullWork`、`FullSync` | URI 直连、线程池、生命周期和进度日志 |

## 2．命名空间发现

`MongoDBMetadata.getNSList(dbTableWhite)` 遍历源端数据库和集合：

- 排除 `admin` 和 `local` 数据库。
- 排除集合名以 `system.` 开头的集合。
- 对完整 `db.collection` 使用 `String.matches()` 匹配白名单。
- `config` 数据库没有在该方法中固定排除，是否进入取决于正则。

每个任务启动约 `CPU／2` 个 `GenerateSourceTask`。若 CPU 数过小导致结果为 0，代码没有额外兜底。

## 3．范围切分

### 3.1 分片大小

`SpliceNsData(sourceDsName, 32)` 把目标分片大小固定为 32 MiB。通过 `collStats.avgObjSize` 估算：

```text
rangeSize = round(32 * 1024 * 1024 / avgObjSize)
rangeSize = clamp(rangeSize, 1024, 1024000)
```

缺少 `avgObjSize` 或计算异常时回退为 10240 条。这个值只是估算文档数，不是严格字节上限。

### 3.2 `_id` 类型与边界

代码遍历 `BsonTypeMap` 登记的 BSON 类型。对每种存在的 `_id` 类型分别查询最小值和最大值，然后从当前下界执行：

```javascript
find({ _id: { $gte: min } })
  .sort({ _id: 1 })
  .project({ _id: 1 })
  .skip(rangeSize)
  .first()
```

找到下一边界时生成 `[min,nextMin)`；找不到时生成末段 `[min,max]`。

### 3.3 边界风险

- `splitRange()` 接收 `type` 参数，但后续边界查询没有附加 `$type`，也没有限制在该类型最大值内。混合 `_id` 类型集合可能跨类型切分。
- BSON 类型映射底层使用 `HashMap`，类型遍历顺序不稳定。
- `skip(rangeSize)` 在大偏移量时成本较高。
- 边界查询连续失败三次后，`document` 仍为 `null`，代码会按末段处理而不是向上报告失败。
- 切分和读取不在快照中，期间数据变化会影响结果。

## 4．读取和反压

`SubmitSourceTask` 从容量 128 的范围队列取任务，并以 `sourceThreadNum` 控制活跃读任务。

`FullSyncReadTask`：

- 按 `_id` 升序读取普通范围 `[min,max)` 或末段 `[min,max]`。
- 使用 `cacheTemp++ > batchSize` 判断组批，常规批次实际为 `batchSize + 2` 条；默认 128 时通常是 130 条，末批按剩余数量提交。
- 将批次写入 `FullMetaData` 的分区阻塞队列，队列满时自然反压 Reader。
- 异常后在当前任务对象内以最近已读 `_id` 重建剩余范围并立即重试，没有重新进入范围队列，也没有持久化检查点。

异常路径会在 `finally` 中先提交当前内存批次，随后又以最后已读 `_id` 作为 `$gte` 下界重读。因此最后一条已读文档可能重复进入目标写入路径；使用 `InsertOneModel` 时通常表现为重复键错误，而不是幂等覆盖。

## 5．写入

`FullSyncWriteTask` 从随机非空分区取批：

1. 先使用有序 `bulkWrite`。
2. 批量异常后逐条执行有序 `bulkWrite`。
3. 单条仍失败时记录错误和写模型，不进入死信队列，也不会使整个任务明确失败。

全量使用 `InsertOneModel`，因此目标集合存在相同 `_id` 时会产生重复键错误；是否先删除目标集合取决于 `clusterInfoSet` 是否包含 `0`。

## 6．完成条件

只有以下条件同时满足才进入停止：

- 缓存文档数和批次数均为 0。
- 所有范围生成任务结束。
- 范围队列为空。
- 读线程、公共线程和批写线程活跃数均为 0。

代码随后固定等待 10 秒确认，再等待 30 秒后切换状态，并允许写线程最多再等待 1 小时退出。

## 7．前置元数据动作

全量传输前会按 `clusterInfoSet` 调用 `MongoDBClusterManager`。删除集合、创建结构、索引、分片键和 Chunk 都会改变目标端。各动作失败多数只记录日志，可能出现“结构步骤失败但数据继续写入”的部分完成状态。

实际启动顺序是：创建缓存与连接 → 应用元数据动作 → 提交范围生成器 → 启动 Writer → 启动范围提交器／Reader。元数据不是数据写完后的收尾步骤。

## 8．并发与缓存边界

- `GenerateSourceTask` 进入 `execute()` 后才增加活动计数；`SubmitSourceTask` 在计数为 0 且范围队列为空时退出。两类任务异步提交到同一公共线程池，存在提交器在生成器登记前提前结束的竞态。
- 范围生成器数量是整数 `CPU／2`，单核环境会得到 0，所有集合都不会生成范围。
- `FullMetaData` 随机分区公式只产生 0～99 的候选值；当 `bucketNum > 100` 时，100 号及之后的分区永远不会被使用。
- `bucketNum` 或 `bucketSize` 配置为 0 能通过配置解析，但会在缓存初始化或随机取桶时失败。
- 完成条件读取多个非原子计数和队列状态，再靠固定睡眠复核，不是一个原子完成快照。

## 9．验证状态

- 模块可以在 Java 17 下编译。
- `full/full-sync/src/test/java/BsonTest.java` 全部被注释，没有自动化测试。
- 未验证大集合、混合 `_id` 类型、写入中断恢复或源端持续写入场景。
