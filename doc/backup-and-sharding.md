# Oplog 备份与分片元数据

两个独立能力，用于补齐原 DDT 工程中不属于同步主链路的运维功能。两者**不接入同步主链路**，按需单独调用。

## 1. Oplog 备份

从源端 `local.oplog.rs` 以 tailable cursor 持续读取，按命名空间白名单正则过滤，批量写入目标集合。机制对齐 DDT backup 模块（ts 索引、128 条无序批量写、失败回退单条有序写），改进为优雅停机、位点随事件落库、客户端统一关闭。

```bash
java -cp ... com.whaleal.third.mongo.sync.backup.OplogBackupMain \
  'mongodb://src' 'mongodb://dst' 'archive.oplog' 1700000000 'business\..+'
```

五个参数（与 DDT 顺序一致）：源 URI、目标 URI、目标命名空间 `db.collection`、起始秒级时间戳（`0` 从最早开始）、白名单正则。Ctrl+C / SIGTERM 优雅停止。

嵌入式使用：

```java
OplogBackup backup = OplogBackup.builder()
        .sourceUri("mongodb://src")
        .targetUri("mongodb://dst")
        .targetNamespace("archive.oplog")
        .startTsSeconds(1700000000)
        .whiteNsRegex("business\\..+")
        .build();
backup.start();
// ... 运行 ...
backup.close();
```

已知边界：读取位点保存在内存与写入文档的 `ts` 字段，重启需从目标集合最大 `ts` 续读；源端游标位置被 capped collection 滑动窗口删除时，reader 会记录错误并按最后 `ts` 重试；12 个写线程与 10240 队列容量可通过 Builder 调整。

## 2. 分片元数据

在目标端执行 `enableSharding` / `shardCollection` / `split` / `config.settings` 更新，命令格式与 DDT `clusterInfoSet` 值 4/5/6/7 对齐。单项失败只记录日志，不阻断后续动作。

**默认 dryRun，只打印命令不下发。** 必须显式加 `--execute` 才会执行 admin 命令。

```bash
# 离线校验命令构造（不连目标集群也能看将执行什么）
java -cp ... com.whaleal.third.mongo.sync.meta.ShardMetadataMain \
  'mongodb://target' shard-plan.json

# 确认无误后真正执行
java -cp ... com.whaleal.third.mongo.sync.meta.ShardMetadataMain \
  'mongodb://target' shard-plan.json --execute
```

计划文件（字段均可选）：

```json
{
  "enableShardingDatabases": ["demo"],
  "shardKeys": [{"shardCollection": "demo.orders", "key": {"_id": 1}}],
  "splits": [{"split": "demo.orders", "middle": {"_id": 1000}}],
  "configSettings": [{"_id": "chunksize", "value": 64}]
}
```

⚠️ 这些是**集群级 admin 操作**。执行前必须在目标集群确认分片拓扑、备份 `config` 库，并准备回滚方案；`--execute` 会真实修改集群元数据。

## 测试

```bash
mvn test
```

备份参数校验 7 项、分片命令构造 5 项，均为离线测试（不连 MongoDB）。
