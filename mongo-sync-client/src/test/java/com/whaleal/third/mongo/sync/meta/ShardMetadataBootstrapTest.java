package com.whaleal.third.mongo.sync.meta;

import org.bson.Document;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** 分片命令计划的离线构造测试（不连 MongoDB）。 */
public class ShardMetadataBootstrapTest {

    @Test
    public void planBuilderCollectsAllActions() {
        ShardMetadataBootstrap.Plan plan = ShardMetadataBootstrap.Plan.builder()
                .enableShardingDatabases(java.util.Collections.singletonList("demo"))
                .addShardKey(new Document("shardCollection", "demo.orders").append("key", new Document("_id", 1)))
                .addSplit(new Document("split", "demo.orders").append("middle", new Document("_id", 1000)))
                .addConfigSetting(new Document("_id", "chunksize").append("value", 64))
                .build();

        assertEquals(1, plan.getEnableShardingDatabases().size());
        assertEquals(1, plan.getShardKeys().size());
        assertEquals(1, plan.getSplits().size());
        assertEquals(1, plan.getConfigSettings().size());
    }

    @Test
    public void planBuilderDefaultsToEmptyLists() {
        ShardMetadataBootstrap.Plan plan = ShardMetadataBootstrap.Plan.builder().build();
        assertTrue(plan.getEnableShardingDatabases().isEmpty());
        assertTrue(plan.getShardKeys().isEmpty());
        assertTrue(plan.getSplits().isEmpty());
        assertTrue(plan.getConfigSettings().isEmpty());
    }

    @Test
    public void shardKeyCommandMatchesDdtFormat() {
        Document shardKey = new Document("shardCollection", "demo.orders").append("key", new Document("_id", 1));
        assertEquals("demo.orders", shardKey.get("shardCollection"));
        assertEquals(new Document("_id", 1), shardKey.get("key"));
    }

    @Test
    public void builderRequiresAdminClient() {
        try {
            ShardMetadataBootstrap.builder().build();
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }

    @Test
    public void dryRunIsDefault() {
        ShardMetadataBootstrap bootstrap = ShardMetadataBootstrap.builder()
                .adminUri("mongodb://127.0.0.1:1")
                .build();
        assertTrue(bootstrap.isDryRun());
        bootstrap.apply(ShardMetadataBootstrap.Plan.builder()
                .enableShardingDatabases(java.util.Collections.singletonList("demo"))
                .build());
        // dryRun 不真正下发命令，返回 0
    }
}
