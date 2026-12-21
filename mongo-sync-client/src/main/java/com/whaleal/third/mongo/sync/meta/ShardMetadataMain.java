package com.whaleal.third.mongo.sync.meta;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;

/**
 * 分片元数据命令行入口。
 * <p>
 * 用法：
 * <pre>
 *   # 默认 dryRun，只打印命令不执行
 *   java -cp ... com.whaleal.third.mongo.sync.meta.ShardMetadataMain \
 *     'mongodb://target' shard-plan.json
 *
 *   # 显式 --execute 才会真正下发 admin 命令
 *   java -cp ... com.whaleal.third.mongo.sync.meta.ShardMetadataMain \
 *     'mongodb://target' shard-plan.json --execute
 * </pre>
 * 计划文件（JSON）结构，字段均可选：
 * <pre>
 * {
 *   "enableShardingDatabases": ["demo"],
 *   "shardKeys": [{"shardCollection":"demo.orders","key":{"_id":1}}],
 *   "splits": [{"split":"demo.orders","middle":{"_id":1000}}],
 *   "configSettings": [{"_id":"chunksize","value":64}]
 * }
 * </pre>
 * 命令格式与 DDT 的 clusterInfoSet 4/5/6/7 对齐；不打印 URI（避免凭据泄漏）。
 */
public final class ShardMetadataMain {

    private ShardMetadataMain() {
    }

    public static void main(String[] args) {
        int code = run(args);
        if (code != 0) {
            System.exit(code);
        }
    }

    static int run(String[] args) {
        if (args.length < 2) {
            System.err.println("[shard] usage: ShardMetadataMain <targetUri> <plan.json> [--execute]");
            return 2;
        }
        boolean execute = false;
        for (int i = 2; i < args.length; i++) {
            if ("--execute".equals(args[i])) {
                execute = true;
            } else {
                System.err.println("[shard] ERROR: unknown argument: " + args[i]);
                return 2;
            }
        }

        final Document planDoc;
        try {
            byte[] bytes = Files.readAllBytes(Paths.get(args[1]));
            planDoc = Document.parse(new String(bytes, StandardCharsets.UTF_8));
        } catch (Exception e) {
            System.err.println("[shard] ERROR: read plan failed: " + e.getMessage());
            return 2;
        }

        ShardMetadataBootstrap.Plan.Builder plan = ShardMetadataBootstrap.Plan.builder();
        appendStrings(plan, planDoc.get("enableShardingDatabases"));
        appendDocs(plan, planDoc.get("shardKeys"), 0);
        appendDocs(plan, planDoc.get("splits"), 1);
        appendDocs(plan, planDoc.get("configSettings"), 2);

        MongoClient client = null;
        try {
            client = MongoClients.create(args[0]);
            ShardMetadataBootstrap bootstrap = ShardMetadataBootstrap.builder()
                    .adminClient(client)
                    .dryRun(!execute)
                    .build();
            int executed = bootstrap.apply(plan.build());
            System.err.println("[shard] done dryRun=" + bootstrap.isDryRun() + " executed=" + executed);
            if (!execute) {
                System.err.println("[shard] dryRun only; add --execute to apply admin commands to the target cluster");
            }
            return 0;
        } catch (Exception e) {
            System.err.println("[shard] ERROR: " + e.getMessage());
            return 2;
        } finally {
            if (client != null) {
                client.close();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void appendStrings(ShardMetadataBootstrap.Plan.Builder plan, Object value) {
        if (value instanceof List) {
            java.util.List<String> list = new java.util.ArrayList<String>();
            for (Object o : (List<Object>) value) {
                if (o != null) list.add(o.toString());
            }
            plan.enableShardingDatabases(list);
        }
    }

    @SuppressWarnings("unchecked")
    private static void appendDocs(ShardMetadataBootstrap.Plan.Builder plan, Object value, int kind) {
        if (!(value instanceof List)) {
            return;
        }
        for (Object o : (List<Object>) value) {
            if (!(o instanceof Document)) {
                continue;
            }
            if (kind == 0) plan.addShardKey((Document) o);
            else if (kind == 1) plan.addSplit((Document) o);
            else plan.addConfigSetting((Document) o);
        }
    }
}
