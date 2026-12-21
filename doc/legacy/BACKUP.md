> ⚠️ **历史资料（DDT 时期）**：本文原样归档自项目前身 DDT 的备份模块文档，描述的是 **DDT 自身实现**。mongo-sync 已按同一机制补齐 `OplogBackup`（改进为优雅停机、位点随事件落库、队列/线程数可配），当前用法见 [backup-and-sharding.md](../backup-and-sharding.md)，演进对照见 [EVOLUTION.md](EVOLUTION.md)。

# Backup 模块（DDT 历史实现）

`backup` 是独立的 Oplog 备份入口。它从源端 `local.oplog.rs` 持续读取文档，经有界队列交给固定数量的 Writer，并写入目标命名空间。

![Oplog 备份架构](images/backup-oplog-architecture.svg)

![Oplog 备份数据流](images/backup-oplog-dataflow.svg)

## 启动参数

`BackUp.main` 要求恰好 5 个参数：

| 顺序 | 参数 | 含义 |
|---|---|---|
| 1 | `sourceDsUrl` | 源端 MongoDB URI |
| 2 | `targetDsUrl` | 目标端 MongoDB URI |
| 3 | `mongoNS` | 目标命名空间，格式为 `database.collection` |
| 4 | `oplogTime` | Oplog 起始秒级时间戳 |
| 5 | `whiteNsRegx` | 源命名空间白名单正则 |

示例：

```bash
java -jar backup-1.0-SNAPSHOT.jar \
  'mongodb://source:27017' \
  'mongodb://target:27017' \
  'archive.oplog' \
  '1700000000' \
  'business\\..+'
```

URI 可能包含凭据，入口不会打印原始参数。生产环境仍需限制进程参数和配置文件的可见范围。

## 运行流程

1. 通过两个 URI 创建源端和目标端客户端。
2. 在目标集合创建 `ts` 单字段索引；已存在或创建失败时只记录异常。
3. 启动 12 个 Writer 和 1 个 Reader。
4. Reader 使用 tailable cursor 读取 Oplog，按白名单过滤后写入容量为 10240 的共享队列。
5. 主线程每 10 秒记录读写速率、缓存量和最新 Oplog 时间。

## 已知边界

- 读取位置只保存在内存，不提供持久化 checkpoint。
- 异常重试使用最近秒级时间戳，可能重复读取同一秒内事件。
- 游标位置被 capped collection 滑动窗口删除时，进程以退出码 1 终止。
- Writer 数量固定为 12，未提供配置项。
- 主线程、Reader 和 Writer 都是持续循环，没有内建的优雅停机流程。
