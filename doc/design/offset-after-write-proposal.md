# 提案：写成功后推进位点（offset-after-write）

> **状态：方案评审稿，未实现。** 本文只做设计与风险评估，不含任何代码改动。
> 目标：把增量同步的位点从"Source 读后立即保存"改为"Sink 确认落库后推进"，消除崩溃时的丢事件窗口。
> 前置判断：这是**核心协议级改动**，贯通 model / source / sink / sync 四层，且本机无 MongoDB 端到端环境，必须评审通过后再落地。

## 1. 问题定义（代码事实）

### 1.1 现状：位点跑在写入前面

- `OplogListener` 第 144 行 `eventListener.onEvent(event)` 把事件推进 Disruptor 后，第 158–160 行立即 `saveOplogOffset(offset)`；`ChangeStreamListener` 第 175 行 `onEvent` 后第 178–180 行 `saveResumeToken`。
- 两者都在 **Source 侧**保存，完全不知道下游 Sink 是否写入成功。
- 写入链路是异步的：`TransferEvent` → `BucketWritePipeline.offer()` → Disruptor 分桶 → `SinkWriter` 异步 `bulkWrite`（executor + in-flight Future）。

### 1.2 丢事件时序

```text
t1  读 Oplog 事件 A → publish 到 Disruptor → save offset = ts(A)
t2  读事件 B → publish → save offset = ts(B)
t3  异步写 A 失败（writeErrorHandler 仅告警 / 仅 stderr）
t4  进程崩溃重启 → 从 ts(B) 之后恢复
结果：A、B 永久丢失；UPSERT 幂等救不了（失败事件从未进过目标库）
```

**结论**：`at-least-once` 的前提（位点 ≤ 已落库水位）当前不成立。位点可能大于已落库水位。

### 1.3 为什么不能简单"延迟保存"

- fail-fast 无效：位点早已跑在写入前面，停任务时窗口已形成。
- 定时 flush 后再保存：需要知道"哪些位点对应已落库事件"，仍绕不开 seq↔位点 映射。
- 单纯降低保存频率：只缩小窗口、不消除，且崩溃回放量增大。

## 2. 可复用的现有基础设施（关键）

好消息：Sink 侧**已有严格的有序落库水位**，不必从零造 ack 机制。

| 设施 | 位置 | 语义 |
|---|---|---|
| 全局单调 `seq` | `SinkWriter.enqueue()` 第 293–311 行 | 每次 `write()` 返回 `++enqueueSeq`，所有桶共享同一 Sink 实例 ⇒ 全局单调 |
| `landedThrough()` | `SinkWriter` 第 229–238 行 | `seq <= landedThrough()` 的写入**全部已在 Sink 端生效**；取 `submittedThrough` 与最老 pending 批次下界的最小值，实现正确（注释已说明反序读取会高报） |
| 批量失败处理 | `runBatch` / `awaitInflight` | 失败记入 `asyncError`，水位不会越过失败批次 |
| DDL barrier | `BucketWritePipeline` 第 159–165 行 | `flushAndWait()` 已能等待在途写入排空 |
| `writeErrorHandler` | `SyncWriteErrorHandler` | 失败回调，目前仅告警 |

**缺口只有一个**：`seq → 位点` 的映射没有建立。`TransferEvent` 只有 `tsMs`（毫秒），既非 Oplog 的 `BsonTimestamp`，也非 ChangeStream 的 `resumeToken`；而且 `BucketWritePipeline` 第 361 行拿到 `seq` 后直接丢弃，没有回传通道。

## 3. 目标设计

### 3.1 核心模型：seq 单调递增 + 位点水位

利用 `seq` 全局单调这一事实：

```text
事件 e 携带位点 off(e)（Oplog=BsonTimestamp / ChangeStream=resumeToken）
sink.write(e) 返回 seq(e)
维护有序结构：seq → off(e)
安全位点 = 所有 seq <= landedThrough() 的事件中，最大的 off(e)
          （即"已落库事件的最大位点"）
```

因为 seq 单调、位点随 Source 读取单调，两者同序 ⇒ 不需要处理跨桶乱序的复杂归并：桶只是**消费顺序**不同，写入 seq 由单一 Sink 实例统一分配。这是本方案成立的关键前提。

### 3.2 四层改动点

| 层 | 改动 | 说明 |
|---|---|---|
| **model** | `TransferEvent` 增加可选字段 `offset`（多态：BsonTimestamp/BsonDocument）与 `offsetKind`；Builder 支持 | 为兼容现有调用方，字段可选、默认 null；老路径行为不变 |
| **source** | `OplogListener` / `ChangeStreamListener` 构造事件时写入 offset；**移除** `saveOplogOffset` / `saveResumeToken` 在读循环中的即时调用 | 位点不再由 Source 单方面推进；改为由提交器统一推进 |
| **sink** | 新增 `OffsetCommitter`（或在 `BucketWritePipeline` 内）：`Map<Long, Offset> seqToOffset` + 定期扫描 `landedThrough()`，推进安全位点 | 有界映射：已确认的条目随水位推进删除；映射容量需设上限并留溢出策略 |
| **sync** | `MongoSyncClient` 把 committer 与现有 `OplogOffsetStorage` / `ResumeTokenStorage` 接通；Source 启动时仍从 storage 读位点 | 复用现有存储接口，不改存储格式 |

### 3.3 位点提交算法（幂等、单调）

```text
onEvent(e):
    seq = sink.write(e)
    if e.offset != null: seqToOffset.put(seq, e.offset)

onTick(intervalMs):
    landed = sink.landedThrough()
    candidate = max{ off | seq <= landed }
    if candidate != null && candidate > committed:
        storage.save(candidate)        // 先持久化
        committed = candidate          // 后更新内存水位
    prune(seqToOffset, seq <= landed)

onDdl:
    barrier → flushAndWait → 用 landedThrough 推进一次位点后再执行 DDL
    （DDL 前后位点必须止于 DDL 之前，避免 DDL 已执行但位点未提交导致重放）
```

**单调性保证**：`committed` 只增不减；`storage.save` 失败时抛异常并停止位点推进（宁可重复、不可冒进）。

### 3.4 失败语义

- 写失败事件仍在 `seqToOffset` 中，但其 `seq > landedThrough()` ⇒ 位点不会越过它 ⇒ 重启后从该位点重放 ⇒ 正确。
- `writeErrorHandler` 保留；本方案不新增死信（死信会让位点越过失败事件，与"不丢"目标冲突，须另案）。
- **关键不变式**：`committed <= landedThrough 对应的最大位点`，任何路径不得违反。

## 4. 风险与边界

| 风险 | 说明 | 缓解 |
|---|---|---|
| **seq↔位点映射膨胀** | 高速写入时映射内存增长 | 只在 tick 时 prune；设置 `max.pending.offsets` 上限，超限时强制 `flushAndWait` 推进水位 |
| **批内位点非原子** | 一批含多条事件，`landedThrough` 以批为单位推进 ⇒ 位点可能落在批内某条上 | 取批内最大位点推进是安全的（整批已落库）；批内失败则该批不推进 |
| **DDL 与位点交错** | DDL 前若位点未提交，重启会重放到 DDL 前 | DDL barrier 时强制推进一次；DDL 本身幂等性需在方案评审确认 |
| **ChangeStream resumeToken 不可比较** | token 是 BsonDocument，大小关系无定义 | 用 token 序列（读取顺序）作为隐式单调键，不比较 token 内容 |
| **全量阶段** | 全量事件无 oplog 位点 | 全量阶段沿用现有衔接逻辑（startAtOperationTime / startTs），本方案只作用于增量 |
| **无端到端验证** | 本机无 MongoDB/分片集群 | 见 §5 测试策略；上线需灰度 + 人工校验 |

## 5. 测试策略

### 5.1 离线单测（可在本机完成）

1. **水位单调性**：构造 seq→offset 序列，模拟乱序完成，断言 `committed` 只增且 ≤ landed 水位。
2. **失败不越位**：注入写失败使某 seq 永不落库，断言位点停在该 seq 之前。
3. **DDL 交错**：模拟 DDL 前后事件，断言位点推进边界正确。
4. **映射裁剪有界**：高速写入 + 低频 tick，断言 `seqToOffset` 不超上限。
5. **存储失败**：`storage.save` 抛异常时，断言内存水位不更新。

### 5.2 端到端验证（**必须**，本机不具备条件）

- 副本集：持续写入 + 随机 kill -9，重启后校验目标端与源端 count/_id 一致。
- 分片集群：ChangeStream@mongos + resumeToken 恢复。
- 故障注入：写失败、网络抖动、Oplog 滑动窗口。
- 校验工具：`verify.sh` COUNT/ID/FULL 三种模式。

## 6. 回滚预案

- **代码回滚**：本方案改动集中在四层的新增类与少量调用点，可通过 revert 单个 commit 回滚；**不改存储格式**，回滚后旧代码仍可读取已保存的位点。
- **位点回退风险**：新旧代码对位点语义不同（旧=读到即存，新=落库后存）。新→旧回滚时，已保存的位点偏保守（更小），旧代码会重复消费 ⇒ 靠 UPSERT 幂等兜底，安全。
- **开关**：建议加 `offset.commit.mode=legacy|after-write`，默认 `legacy`；灰度切 `after-write`，出问题秒级回退，无需重新部署。

## 7. 排期建议

| 阶段 | 内容 | 前置条件 |
|---|---|---|
| P0-1 | 方案评审（本文） | 用户确认 |
| P0-2 | 实现 + 离线单测 | 评审通过 |
| P0-3 | 端到端验证（副本集 + 分片） | **需提供 MongoDB 环境** |
| P0-4 | 灰度上线（开关默认 legacy） | P0-3 通过 |

> **没有 P0-3 的环境，P0-4 不应启动。** 这是本方案的硬门槛。

## 8. 与 P1 的边界

- 本文只解决"位点不越过已落库水位"。
- 写失败死信/重试队列属另一个议题：它会使位点越过失败事件（与"不丢"冲突），必须在位点协议确定后单独设计，不能夹带。
