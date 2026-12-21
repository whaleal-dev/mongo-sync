package com.whaleal.third.mongo.sync.backup;

import com.mongodb.CursorType;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoNamespace;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.WriteModel;
import org.bson.BsonTimestamp;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Oplog 备份：从源端 {@code local.oplog.rs} 持续读取变更文档，按命名空间白名单过滤后批量写入目标集合。
 * <p>
 * 机制对齐 DDT 的 backup 模块：tailable cursor 追尾读取、白名单正则匹配、128 条无序批量写、
 * 批量失败回退单条有序写、目标集合建 {@code ts} 索引。相较 DDT 的改进：
 * <ul>
 *   <li>使用显式 {@link #stop()} 优雅停机，不 {@code System.exit}；</li>
 *   <li>读取位点（{@code ts}）随事件写入目标文档，可据此续读；</li>
 *   <li>源/目标客户端由本类持有并在 {@link #close()} 统一关闭。</li>
 * </ul>
 * 本类是独立入口，不被同步主链路调用，不影响现有同步行为。
 */
public final class OplogBackup implements AutoCloseable {

    private static final String OPLOG_DB = "local";
    private static final String OPLOG_COLLECTION = "oplog.rs";
    private static final int DEFAULT_QUEUE_CAPACITY = 10240;
    private static final int DEFAULT_BATCH_SIZE = 128;
    private static final int DEFAULT_WRITER_THREADS = 12;
    private static final int BATCH_POLL_TIMEOUT_MS = 100;
    private static final int CURSOR_MAX_WAIT_SECONDS = 2;

    private final MongoClient sourceClient;
    private final MongoClient targetClient;
    private final String targetNamespace;
    private final Pattern whiteNsPattern;
    private final int startTsSeconds;
    private final int writerThreads;
    private final BlockingQueue<Document> queue;
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final AtomicLong readCount = new AtomicLong();
    private final AtomicLong writeCount = new AtomicLong();
    private final AtomicLong lastTsSeconds = new AtomicLong();
    private final List<Thread> workers = new ArrayList<Thread>();
    private volatile Thread readerThread;

    private OplogBackup(Builder builder) {
        this.sourceClient = builder.sourceClient != null
                ? builder.sourceClient : MongoClients.create(builder.sourceUri);
        this.targetClient = builder.targetClient != null
                ? builder.targetClient : MongoClients.create(builder.targetUri);
        this.targetNamespace = builder.targetNamespace;
        this.whiteNsPattern = Pattern.compile(builder.whiteNsRegex);
        this.startTsSeconds = builder.startTsSeconds;
        this.writerThreads = builder.writerThreads;
        this.queue = new ArrayBlockingQueue<Document>(builder.queueCapacity);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** 启动备份：建 ts 索引、起 writer 与 reader，本方法非阻塞。 */
    public void start() {
        MongoNamespace ns = new MongoNamespace(targetNamespace);
        try {
            targetClient.getDatabase(ns.getDatabaseName())
                    .getCollection(ns.getCollectionName())
                    .createIndex(Indexes.ascending("ts"));
        } catch (Exception e) {
            log("[backup] warn: create ts index failed: " + e.getMessage());
        }

        for (int i = 0; i < writerThreads; i++) {
            Thread t = new Thread(new WriterTask(), "mongo-sync-backup-writer-" + (i + 1));
            t.setDaemon(true);
            workers.add(t);
            t.start();
        }
        readerThread = new Thread(new ReaderTask(), "mongo-sync-backup-reader");
        readerThread.setDaemon(true);
        readerThread.start();
        log("[backup] started: target=" + targetNamespace + " white=" + whiteNsPattern
                + " startTs=" + startTsSeconds + " writers=" + writerThreads);
    }

    /** 请求停止。reader 与 writer 在下一个循环检查点退出。 */
    public void stop() {
        stopped.set(true);
        log("[backup] stop requested");
    }

    public long getReadCount() {
        return readCount.get();
    }

    public long getWriteCount() {
        return writeCount.get();
    }

    public long getLastTsSeconds() {
        return lastTsSeconds.get();
    }

    public boolean isStopped() {
        return stopped.get();
    }

    @Override
    public void close() {
        stop();
        Thread reader = readerThread;
        if (reader != null) {
            reader.interrupt();
        }
        for (Thread t : workers) {
            t.interrupt();
        }
        sourceClient.close();
        targetClient.close();
    }

    private final class ReaderTask implements Runnable {
        @Override
        public void run() {
            int retryStartTs = startTsSeconds;
            while (!stopped.get()) {
                try {
                    retryStartTs = readOnce(retryStartTs);
                } catch (Exception e) {
                    log("[backup] reader error: " + e.getMessage());
                    try {
                        TimeUnit.SECONDS.sleep(1);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
            log("[backup] reader stopped");
        }

        /** 返回本轮最后处理的 oplog 秒级时间戳，用于异常重试续读。 */
        private int readOnce(int fromTsSeconds) {
            MongoCollection<Document> oplog = sourceClient.getDatabase(OPLOG_DB)
                    .getCollection(OPLOG_COLLECTION, Document.class);
            BsonTimestamp start = new BsonTimestamp(fromTsSeconds, 1);
            Document filter = fromTsSeconds > 0
                    ? new Document("ts", new Document("$gte", start))
                    : new Document();
            MongoCursor<Document> cursor = oplog.find(filter)
                    .projection(Projections.include("ts", "ns", "op", "o", "o2", "fromMigrate", "ui"))
                    .sort(Sorts.ascending("$natural"))
                    .cursorType(CursorType.TailableAwait)
                    .noCursorTimeout(true)
                    .maxAwaitTime(CURSOR_MAX_WAIT_SECONDS, TimeUnit.SECONDS)
                    .batchSize(8096)
                    .iterator();
            try {
                int lastTs = fromTsSeconds;
                while (!stopped.get() && cursor.hasNext()) {
                    Document doc = cursor.next();
                    Object nsObj = doc.get("ns");
                    if (nsObj != null && !whiteNsPattern.matcher(nsObj.toString()).matches()) {
                        continue;
                    }
                    Object tsObj = doc.get("ts");
                    if (tsObj instanceof BsonTimestamp) {
                        lastTs = ((BsonTimestamp) tsObj).getTime();
                        lastTsSeconds.set(lastTs);
                    }
                    putQueue(doc);
                    readCount.incrementAndGet();
                }
                return lastTs;
            } finally {
                cursor.close();
            }
        }

        private void putQueue(Document doc) {
            while (!stopped.get()) {
                try {
                    if (queue.offer(doc, BATCH_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                        return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private final class WriterTask implements Runnable {
        @Override
        public void run() {
            MongoNamespace ns = new MongoNamespace(targetNamespace);
            MongoCollection<Document> target = targetClient.getDatabase(ns.getDatabaseName())
                    .getCollection(ns.getCollectionName(), Document.class);
            while (!stopped.get() || !queue.isEmpty()) {
                List<WriteModel<Document>> batch = new ArrayList<WriteModel<Document>>(DEFAULT_BATCH_SIZE);
                Document first = null;
                try {
                    first = queue.poll(BATCH_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (first == null) {
                    continue;
                }
                batch.add(new InsertOneModel<Document>(first));
                Document next;
                while (batch.size() < DEFAULT_BATCH_SIZE && (next = queue.poll()) != null) {
                    batch.add(new InsertOneModel<Document>(next));
                }
                writeBatch(target, batch);
            }
            log("[backup] writer stopped");
        }

        private void writeBatch(MongoCollection<Document> target, List<WriteModel<Document>> batch) {
            try {
                BulkWriteResult result = target.bulkWrite(batch, new BulkWriteOptions().ordered(false));
                writeCount.addAndGet(result.getInsertedCount());
            } catch (Exception e) {
                log("[backup] bulk write failed, fallback to single: " + e.getMessage());
                for (WriteModel<Document> model : batch) {
                    try {
                        List<WriteModel<Document>> one = new ArrayList<WriteModel<Document>>(1);
                        one.add(model);
                        BulkWriteResult result = target.bulkWrite(one, new BulkWriteOptions().ordered(true));
                        writeCount.addAndGet(result.getInsertedCount());
                    } catch (MongoBulkWriteException be) {
                        for (BulkWriteError err : be.getWriteErrors()) {
                            log("[backup] write error: " + err.getMessage());
                        }
                    } catch (Exception se) {
                        log("[backup] single write failed: " + se.getMessage());
                    }
                }
            }
        }
    }

    private static void log(String msg) {
        System.err.println(msg);
    }

    /** 参数校验，供入口与测试复用。 */
    static void validate(String sourceUri, String targetUri, String targetNamespace,
                         int startTsSeconds, String whiteNsRegex) {
        if (sourceUri == null || sourceUri.trim().isEmpty()) {
            throw new IllegalArgumentException("source URI is required");
        }
        if (targetUri == null || targetUri.trim().isEmpty()) {
            throw new IllegalArgumentException("target URI is required");
        }
        if (targetNamespace == null || !targetNamespace.contains(".")) {
            throw new IllegalArgumentException("target namespace must be database.collection");
        }
        if (startTsSeconds < 0) {
            throw new IllegalArgumentException("start ts must be >= 0");
        }
        if (whiteNsRegex == null || whiteNsRegex.trim().isEmpty()) {
            throw new IllegalArgumentException("white namespace regex is required");
        }
        try {
            Pattern.compile(whiteNsRegex);
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid white namespace regex: " + e.getMessage());
        }
    }

    public static final class Builder {
        private String sourceUri;
        private String targetUri;
        private MongoClient sourceClient;
        private MongoClient targetClient;
        private String targetNamespace;
        private String whiteNsRegex = ".*";
        private int startTsSeconds = 0;
        private int writerThreads = DEFAULT_WRITER_THREADS;
        private int queueCapacity = DEFAULT_QUEUE_CAPACITY;

        public Builder sourceUri(String v) { this.sourceUri = v; return this; }
        public Builder targetUri(String v) { this.targetUri = v; return this; }
        public Builder sourceClient(MongoClient v) { this.sourceClient = v; return this; }
        public Builder targetClient(MongoClient v) { this.targetClient = v; return this; }
        public Builder targetNamespace(String v) { this.targetNamespace = v; return this; }
        public Builder whiteNsRegex(String v) { this.whiteNsRegex = v; return this; }
        public Builder startTsSeconds(int v) { this.startTsSeconds = v; return this; }
        public Builder writerThreads(int v) { this.writerThreads = v; return this; }
        public Builder queueCapacity(int v) { this.queueCapacity = v; return this; }

        public OplogBackup build() {
            validate(sourceUri != null ? sourceUri : "", targetUri != null ? targetUri : "",
                    targetNamespace, startTsSeconds, whiteNsRegex);
            if (writerThreads <= 0) {
                throw new IllegalArgumentException("writerThreads must be > 0");
            }
            if (queueCapacity <= 0) {
                throw new IllegalArgumentException("queueCapacity must be > 0");
            }
            return new OplogBackup(this);
        }
    }
}
