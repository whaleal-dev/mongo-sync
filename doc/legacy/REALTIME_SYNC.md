> ⚠️ **历史资料（DDT 时期）**：本文原样归档自项目前身 DDT 的实时同步模块文档，描述的是 **DDT 自身实现**。mongo-sync 当前的实时链路已改为 `TransferEvent`/`DdlEvent` 传输模型 + Disruptor 分桶，Sink 不感知捕获通道；当前架构见 [ARCHITECTURE.md](../ARCHITECTURE.md)，演进对照见 [EVOLUTION.md](EVOLUTION.md)。

# Realtime 实时同步模块（DDT 历史实现）

`realtime` 提供 Oplog 和 Change Stream 两条捕获链路，二者共用事件缓存、命名空间路由、分桶和目标写入框架。

![Realtime 架构](images/realtime-architecture.svg)

![Realtime 数据流](images/realtime-dataflow.svg)

## 1．模块组成

| 子模块 | 职责 |
|---|---|
| `realtime-common` | 三层缓存、命名空间解析抽象、分桶抽象、批量写入抽象 |
| `realtime-sync-oplog` | Oplog 持续读取／区间回放、MongoDB 5 前后更新格式解析、Oplog DDL |
| `realtime-sync-changestream` | Change Stream 读取、CRUD 转换和有限 DDL 处理 |
| `execute` | 通道选择、线程池、状态日志和资源回收 |

## 2．线程与缓存模型

| 阶段 | 线程数 | 数据结构 |
|---|---:|---|
| Reader | 1 | `queueOfEvent` |
| ParseNs | 1 | `queueOfNsMap[ns]` |
| DistributeBucket | `nsBucketThreadNum` | `queueOfBucketMap[bucket]` |
| Writer | `writeThreadNum` | 目标端批量写 |

容量计算：

- 总事件队列：`bucketNum × bucketSize × bucketSize`。
- 单个 ns 队列：`batchSize × bucketSize`。
- 桶数量：`bucketNum`。
- 每桶队列容量：`bucketSize` 批。

队列满时生产者阻塞，形成内存内反压。所有运行态以 `workName` 保存在静态 `RealTimeMetaData` 映射中。

## 3．Oplog 链路

Oplog Reader 投影 `ts`、`ns`、`o`、`o2`、`op`、`fromMigrate` 和 `ui`：

- `syncTaskDDT*` 策略使用 `TailableAwait` 持续追尾，但实际数据查询固定访问 `local.oplog.rs`；配置的 `oplogNS` 只用于查询最早记录。
- 其他策略使用普通排序游标读取 `oplogNS` 指定集合；即使 `endOplogTime=0`，读完当前结果后也会结束，不会持续追尾。
- `endOplogTime=0` 表示没有结束边界。
- Reader 只在超过 102400 条或事件时间推进超过 10 秒时更新内存位点；异常后以该秒的 `$gte` 条件重建查询，可能重复入队。
- 同步任务会检查起始时间与 Oplog 最早记录的距离，接近滑动窗口时记录错误并停止。

Oplog 解析支持 `applyOps` 展开，并按 MongoDB 版本选择更新格式：MongoDB 5 及以上处理 diff 风格更新，低版本处理传统更新／替换格式。

## 4．Change Stream 链路

Change Stream Reader 使用客户端级 `mongoClient.watch()`：

- 有白名单时构造 `$match` Pipeline。
- 通过 `startAtOperationTime()` 设置开始时间。
- 代码通过版本字符串首字符大于 `6` 来启用 `showExpandedEvents(true)`；这覆盖单字符主版本 7～9，但不是可靠的“MongoDB 7 及以上”语义。
- CRUD 转换为 `InsertOneModel`、`UpdateOneModel`、`ReplaceOneModel` 和 `DeleteOneModel`。

代码没有设置持久化 `resumeToken` 存储。重启后的恢复主要依赖秒级时间戳，无法提供严格的无重无漏保证。

## 5．命名空间和分桶

`BaseParseNs` 把事件分配到 ns 队列。首次创建 ns 队列时会插入内部 `updateIndexInfo` 事件，用于探测唯一索引。

`BaseDistributeBucket` 使用 `AtomicBoolean` 避免同一个 ns 同时被多个分桶线程消费。事件转换后进入桶队列；存在唯一索引时调整路由和 `ordered` 策略，以降低跨桶乱序冲突。

## 6．DDL 能力

### 6.1 Oplog

| 操作 | 当前行为 |
|---|---|
| `create` | 通过 `applyOps` 执行；若启用 `drop` 会先删除同名目标集合 |
| `drop` | 删除目标集合 |
| `createIndexes`、`commitIndexBuild` | 转为 `createIndex`，跳过 TTL 索引；独立线程执行 |
| `dropIndexes` | 按索引名删除 |
| `renameCollection` | 重命名并强制 `dropTarget=true` |
| `collMod` | 代码可执行 `runCommand`，但配置生成器没有登记 `collMod`，正常配置无法启用 |
| `convertToCapped`、`dropDatabase` | 能识别，但处理方法为空 |
| `applyOps` | ParseNs 会先拆成子事件；分桶层也保留直接执行分支 |
| 未识别命令 | 分桶层会尝试把原始事件包装进 `applyOps` 发送到目标 `admin` 库 |

创建索引会启动独立线程，并按 `ddlWait` 的 80％、最大 600 秒等待。

### 6.2 Change Stream

| 操作 | 当前行为 |
|---|---|
| `drop` | 删除目标集合 |
| `rename` | 重命名目标集合；因为配置展开同时包含 `renameCollection`，通常强制 `dropTarget=true` |
| `create`、`createIndexes`、`dropIndexes` | 已路由到方法，但方法体为空 |
| `modify`、`shardCollection` | 已路由到方法，但方法体为空 |
| `dropDatabase` | ParseNs 能标记为 DDL，但分桶 switch 没有分支，最终不执行 |

因此 Change Stream 当前可确认落地的 DDL 只有集合删除与重命名，不能按配置登记集合宣称完整支持。

### 6.3 顺序控制

DDL 前后使用 `RealTimeMetaData.waitCacheExe()` 等待三层缓存和桶执行状态清空。该机制是进程内轮询屏障，不是数据库事务；超时、进程退出或单条写失败都会破坏严格顺序保证。

## 7．目标写入

- 默认 `bulkWrite(ordered=false)`。
- 唯一索引集合切换为 `ordered=true`。
- 批写异常后逐条有序重试。
- 单条失败只记录日志和写模型，没有统一重试次数、持久化死信或任务失败传播。

## 8．结束与恢复边界

有界实时任务在 Reader 结束且总缓存为 0 后停止。持续任务不会自然完成，只能依赖进程终止或外部停止。

当前没有可靠的“目标写成功后提交位点”协议，也没有跨进程恢复队列。异常重启可能重复消费；在错误处理或时间戳精度边界下也存在遗漏风险。

`delayTime` 当前实现不是精确延迟：当事件年龄小于设定值时，代码睡眠的是“当前年龄”，随后再固定睡眠 1 分钟，而不是睡眠 `delayTime - age`。Oplog 与 Change Stream 两条 Reader 都存在这一行为。

Realtime 编排每 1 秒计算一次状态并连续 POST 两次；源码注释仍写“每隔 10 秒”，应以实际 `sleep(1)` 为准。

## 9．验证状态

- Oplog 和 Change Stream 模块可以在 Java 17 下编译。
- `realtime-sync-oplog` 的测试类执行数为 0；Change Stream 没有测试类。
- 未验证事务 `applyOps`、分片迁移事件、DDL 并发、断线恢复和 Oplog 滑动窗口场景。
