> ⚠️ **历史资料（DDT 时期）**：本文原样归档自项目前身 DDT（Document Data Transfer）的同期设计文档，描述的是 **DDT 自身实现**，**不代表 mongo-sync 当前实现**。本文提到的类、配置与风险均以 DDT 为对象；mongo-sync 的当前架构见 [ARCHITECTURE.md](../ARCHITECTURE.md)，两者的逐条演进对照见 [EVOLUTION.md](EVOLUTION.md)。

# DDT 同步设计与实现边界

本文描述 `execute.Execute` 实际启动的全量与实时同步链路，不描述未落地的自适应限流方案。

![总体数据流](images/system-dataflow.svg)

## 1．入口与同步模式

`Execute.main()` 读取配置后生成 `WorkInfo`，再根据 `syncMode` 串行编排任务。

| `syncMode` | 实际行为 |
|---|---|
| `all` | 仅运行全量同步 |
| `realTime` | 仅运行实时同步 |
| `allAndIncrement` | 记录全量开始秒级时间戳，完成全量后记录结束时间，再回放该闭区间 Oplog／Change Stream |
| `allAndRealTime` | 记录全量开始秒级时间戳，完成全量后从该时间持续消费实时变更 |

两个组合模式不是全量与增量并行运行。全量阶段完成后才启动实时阶段，因此必须保证源端 Oplog／Change Stream 历史覆盖整个全量窗口。

## 2．连接建立

`WorkInfoGenerator` 读取必填的 `sourceDsUrl` 和 `targetDsUrl`。`MongoDBConnectionSync` 使用 MongoDB Java Driver 将 URI 转为 `MongoClientSettings`，先检查可连接性，再创建长期客户端。Execute 链路以 `<workName>_source`、`<workName>_target` 保存客户端；独立 Backup 入口使用固定名称 `source`、`target`。

TLS、认证和副本集参数均应通过标准 MongoDB URI 配置。真实凭据不得提交到仓库或输出到日志。

## 3．全量同步

### 3.1 前置元数据处理

`clusterInfoSet` 按数字字符串启用动作：

| 值 | 实际动作 |
|---|---|
| `0` | 删除目标端已存在的匹配集合 |
| `1` | 读取并打印源端用户信息，不创建用户 |
| `2` | 创建集合和视图 |
| `3` | 创建索引 |
| `4` | 对数据库执行启用分片操作 |
| `5` | 创建分片键 |
| `6` | 更新 `config.settings` |
| `7` | 预切分 Chunk |
| `8` | 按 UUID 信息创建集合，并创建视图 |

这些动作各自在宽泛异常捕获中执行，单项失败通常只记录日志，不会阻止后续传输。

### 3.2 范围切分

1. `MongoDBMetadata.getNSList()` 枚举数据库和集合，排除 `admin`、`local` 和 `system.*`，再按 `dbTableWhite` 完整正则匹配。
2. 公共线程池启动约 `CPU／2` 个 `GenerateSourceTask`。
3. `SpliceNsData` 使用 `collStats.avgObjSize` 估算每个约 32 MiB 分片对应的文档数，并限制在 1024～1024000 条。
4. 按登记的 BSON `_id` 类型分别查询最小值和最大值，再用排序加 `skip(rangeSize)` 生成范围。
5. 普通范围读取 `[min,max)`，末段读取 `[min,max]`。

切分并不提供快照一致性。集合在切分和读取期间发生写入、删除或 `_id` 变化时，结果可能偏离初始状态。

### 3.3 缓存与写入

- `FullMetaData` 创建 `bucketNum` 个容量为 `bucketSize` 的阻塞队列。
- `FullSyncReadTask` 通过 `cacheTemp++ > batchSize` 判断组批，常规批次实际是 `batchSize + 2` 条；默认配置 128 时通常为 130 条。
- `FullSyncWriteTask` 从分区缓存消费，先执行有序 `bulkWrite`；批量失败后逐条重试并记录失败。
- 完成判断同时检查范围生成、任务队列、读线程、公共线程、批写线程和缓存计数，满足后再延迟确认并停止写线程。

范围生成线程进入 `execute()` 后才增加活动计数，而 `SubmitSourceTask` 会在计数为 0 且范围队列为空时退出。两者由同一公共线程池异步启动，存在提交器早于生成器登记活动状态而提前结束的竞态。

## 4．实时同步

公共流水线为：

```text
Oplog / Change Stream
  -> queueOfEvent
  -> ParseNs
  -> queueOfNsMap[ns]
  -> DistributeBucket
  -> queueOfBucketMap[bucket]
  -> RealTimeWriteData
  -> Target MongoDB
```

### 4.1 捕获通道

- `realTimeType=changestream` 时使用 `MongoClient.watch()`；代码仅以版本字符串首字符大于 `6` 判断是否调用 `showExpandedEvents(true)`，可覆盖 7～9，但不能正确表达所有未来两位数主版本。
- 其他任何值都进入 Oplog 实现，不只限于字符串 `oplog`。
- Oplog 路径使用持续追尾读取器。
- 持续追尾读取器把数据集合写死为 `local.oplog.rs`，配置的 `oplogNS` 只用于查询最早时间。
- Oplog Reader 只在超过 102400 条或事件时间推进超过 10 秒时更新内存位点；异常重建查询使用 `$gte`，可能重复读取该时间戳内已经入队的事件。

### 4.2 路由、分桶和写入

- `ParseNs` 按命名空间创建队列，并通过 `AtomicBoolean` 控制同一命名空间的解析。
- `DistributeBucket` 把事件转为 `WriteModel`，普通集合按文档标识散列到桶；存在唯一索引的集合采用更保守的有序策略。
- Writer 默认无序批量写，检测到唯一索引时使用有序写；批量失败后逐条有序重试。
- DDL 前后调用 `waitCacheExe()` 等待缓存排空，但等待超时主要记录日志，缺少事务级原子保证。

Change Stream 的 DDL 解析并非“登记即实现”：当前只实际执行 `drop` 与 `rename`；`create`、`createIndexes`、`dropIndexes`、`modify`、`shardCollection` 和 `dropDatabase` 没有完整执行逻辑。Oplog 路径覆盖更广，但 `dropDatabase`、`convertToCapped` 仍为空处理，且配置生成器没有把 `dropDatabase`、`collMod` 纳入可选集合。

## 5．当前一致性边界

| 风险 | 代码现状 |
|---|---|
| 全量期间源数据变化 | 没有快照事务或一致性校验 |
| 混合 `_id` 类型 | 分类型求边界，但 `splitRange` 的后续查询没有继续限制 `$type` |
| 切分查询连续失败 | 可能沿用 `document == null` 路径生成末段，造成提前结束 |
| 范围调度 | 生成器活动计数登记与提交器退出判断存在竞态，极端情况下可能不提交读取任务 |
| 全量异常续读 | 最后已读 `_id` 作为 `$gte` 新下界，且异常前缓存仍在 `finally` 入队，可能重复写入 |
| 增量位点 | 主要保存在内存或配置文件字段，没有“目标写成功后提交”的统一机制 |
| 自定义 Oplog 集合 | 持续追尾路径的数据查询仍固定读取 `local.oplog.rs` |
| 延迟同步 | Reader 的休眠计算不是“剩余延迟秒数”，并额外固定睡眠 1 分钟，不能视为精确延迟 |
| 批写失败 | 降级单条写；单条仍失败时只记录，不形成可重放死信 |
| DDL 顺序与覆盖 | 使用全局排空等待，不具备跨进程事务保证；Change Stream 多项 DDL 为空实现 |
| 强制停止 | 多处 `System.exit(1)`，不能保证优雅排空 |

## 6．已验证与未验证

已验证：

- Java 17 下 12 个 Maven 模块能够完成 `mvn test` 构建。
- 文档描述的类、模块和配置字段在当前工作区存在。

未验证：

- 没有可执行自动化测试。
- 没有在真实副本集、分片集群或 Change Stream 环境进行端到端验证。
- 没有故障恢复、断网、重复事件、Oplog 滑动窗口或 DDL 并发压测证据。
