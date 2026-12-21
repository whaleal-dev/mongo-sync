package com.whaleal.third.mongo.sync.meta;

import com.mongodb.MongoNamespace;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.UpdateOptions;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 分片元数据引导：在目标端执行 enableSharding / shardCollection / split / config.settings 更新。
 * <p>
 * 机制对齐 DDT 的 {@code ApplyMongoDBMetadata}：所有动作都是对 admin / config 库直接下发命令，
 * 单项失败只记录日志、不阻断后续动作。相较 DDT 的改进：
 * <ul>
 *   <li><b>默认 dryRun</b>：只打印将要执行的命令、不真正下发，便于在无分片环境的离线校验；</li>
 *   <li>显式 {@code apply()} 才执行，且每个动作可单独开关；不接入同步主链路，避免误触发 admin 命令；</li>
 *   <li>命令清单可预先构建为 {@link Plan}，便于审计与回滚对照。</li>
 * </ul>
 * 注意：这些是集群级 admin 操作，生产执行前须在目标集群确认分片拓扑与回滚方案。
 */
public final class ShardMetadataBootstrap {

    private final MongoClient adminClient;
    private final boolean dryRun;

    private ShardMetadataBootstrap(MongoClient adminClient, boolean dryRun) {
        this.adminClient = adminClient;
        this.dryRun = dryRun;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** 按计划执行全部分片动作，返回实际下发的命令数。 */
    public int apply(Plan plan) {
        if (plan == null) {
            return 0;
        }
        int executed = 0;
        if (plan.enableShardingDatabases != null) {
            for (String db : plan.enableShardingDatabases) {
                executed += runAdmin(new Document("enableSharding", db));
            }
        }
        if (plan.shardKeys != null) {
            for (Document shardKey : plan.shardKeys) {
                Object sc = shardKey.get("shardCollection");
                if (sc == null) {
                    log("[shard] skip shardKey without shardCollection: " + shardKey.toJson());
                    continue;
                }
                String db = new MongoNamespace(sc.toString()).getDatabaseName();
                executed += runAdmin(new Document("enableSharding", db));
                executed += runAdmin(shardKey);
            }
        }
        if (plan.splits != null) {
            for (Document split : plan.splits) {
                executed += runAdmin(split);
            }
        }
        if (plan.configSettings != null) {
            for (Document setting : plan.configSettings) {
                executed += updateConfigSetting(setting);
            }
        }
        return executed;
    }

    private int runAdmin(Document command) {
        if (dryRun) {
            log("[shard][dryRun] admin." + command.toJson());
            return 0;
        }
        try {
            adminClient.getDatabase("admin").runCommand(command);
            log("[shard] executed admin." + command.toJson());
            return 1;
        } catch (Exception e) {
            log("[shard] ERROR command failed: " + command.toJson() + " msg=" + e.getMessage());
            return 0;
        }
    }

    private int updateConfigSetting(Document setting) {
        Object id = setting.get("_id");
        if (id == null) {
            log("[shard] skip config.settings without _id: " + setting.toJson());
            return 0;
        }
        if (dryRun) {
            log("[shard][dryRun] config.settings.updateOne id=" + id + " $set=" + setting.toJson());
            return 0;
        }
        try {
            adminClient.getDatabase("config").getCollection("settings").updateOne(
                    new Document("_id", id), new Document("$set", setting), new UpdateOptions().upsert(true));
            log("[shard] executed config.settings.updateOne id=" + id);
            return 1;
        } catch (Exception e) {
            log("[shard] ERROR config.settings update failed: id=" + id + " msg=" + e.getMessage());
            return 0;
        }
    }

    public boolean isDryRun() {
        return dryRun;
    }

    private static void log(String msg) {
        System.err.println(msg);
    }

    /** 分片动作计划：所有列表可选，为空即跳过该类动作。 */
    public static final class Plan {
        final List<String> enableShardingDatabases;
        final List<Document> shardKeys;
        final List<Document> splits;
        final List<Document> configSettings;

        private Plan(Builder b) {
            this.enableShardingDatabases = b.enableShardingDatabases;
            this.shardKeys = b.shardKeys;
            this.splits = b.splits;
            this.configSettings = b.configSettings;
        }

        public static Builder builder() {
            return new Builder();
        }

        public List<String> getEnableShardingDatabases() {
            return enableShardingDatabases == null ? Collections.<String>emptyList() : enableShardingDatabases;
        }

        public List<Document> getShardKeys() {
            return shardKeys == null ? Collections.<Document>emptyList() : shardKeys;
        }

        public List<Document> getSplits() {
            return splits == null ? Collections.<Document>emptyList() : splits;
        }

        public List<Document> getConfigSettings() {
            return configSettings == null ? Collections.<Document>emptyList() : configSettings;
        }

        public static final class Builder {
            private List<String> enableShardingDatabases;
            private List<Document> shardKeys;
            private List<Document> splits;
            private List<Document> configSettings;

            public Builder enableShardingDatabases(List<String> v) { this.enableShardingDatabases = v; return this; }
            public Builder shardKeys(List<Document> v) { this.shardKeys = v; return this; }
            public Builder splits(List<Document> v) { this.splits = v; return this; }
            public Builder configSettings(List<Document> v) { this.configSettings = v; return this; }
            public Builder addShardKey(Document v) {
                if (this.shardKeys == null) this.shardKeys = new ArrayList<Document>();
                this.shardKeys.add(v);
                return this;
            }
            public Builder addSplit(Document v) {
                if (this.splits == null) this.splits = new ArrayList<Document>();
                this.splits.add(v);
                return this;
            }
            public Builder addConfigSetting(Document v) {
                if (this.configSettings == null) this.configSettings = new ArrayList<Document>();
                this.configSettings.add(v);
                return this;
            }
            public Plan build() { return new Plan(this); }
        }
    }

    public static final class Builder {
        private MongoClient adminClient;
        private boolean dryRun = true;

        /** 目标端（要执行分片动作的一端）MongoClient。 */
        public Builder adminClient(MongoClient v) { this.adminClient = v; return this; }
        public Builder adminUri(String uri) { this.adminClient = MongoClients.create(uri); return this; }
        /** 默认 true；仅在确认目标集群拓扑后显式设为 false 才会真正下发 admin 命令。 */
        public Builder dryRun(boolean v) { this.dryRun = v; return this; }

        public ShardMetadataBootstrap build() {
            if (adminClient == null) {
                throw new IllegalArgumentException("adminClient or adminUri is required");
            }
            return new ShardMetadataBootstrap(adminClient, dryRun);
        }
    }
}
