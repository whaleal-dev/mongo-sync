package com.whaleal.third.mongo.sync.backup;

/**
 * Oplog 备份命令行入口。
 * <p>
 * 参数顺序与 DDT backup 一致（5 个）：
 * <ol>
 *   <li>sourceUri — 源端 MongoDB URI</li>
 *   <li>targetUri — 目标端 MongoDB URI</li>
 *   <li>targetNamespace — 目标命名空间 db.collection</li>
 *   <li>startTsSeconds — oplog 起始秒级时间戳（0 表示从最早开始）</li>
 *   <li>whiteNsRegex — 源命名空间白名单正则</li>
 * </ol>
 * 用法：
 * <pre>
 *   java -cp ... com.whaleal.third.mongo.sync.backup.OplogBackupMain \
 *     'mongodb://src' 'mongodb://dst' 'archive.oplog' 1700000000 'business\..+'
 * </pre>
 * Ctrl+C / SIGTERM 触发优雅停止；不打印原始 URI（避免凭据泄漏）。
 */
public final class OplogBackupMain {

    private OplogBackupMain() {
    }

    public static void main(String[] args) {
        int code = run(args);
        if (code != 0) {
            System.exit(code);
        }
    }

    static int run(String[] args) {
        if (args.length != 5) {
            System.err.println("[backup] usage: OplogBackupMain <sourceUri> <targetUri> "
                    + "<targetNamespace> <startTsSeconds> <whiteNsRegex>");
            return 2;
        }
        try {
            int startTs = Integer.parseInt(args[3].trim());
            OplogBackup.validate(args[0], args[1], args[2], startTs, args[4]);
        } catch (NumberFormatException e) {
            System.err.println("[backup] ERROR: startTsSeconds must be an integer: " + args[3]);
            return 2;
        } catch (IllegalArgumentException e) {
            System.err.println("[backup] ERROR: " + e.getMessage());
            return 2;
        }

        final OplogBackup backup;
        try {
            backup = OplogBackup.builder()
                    .sourceUri(args[0])
                    .targetUri(args[1])
                    .targetNamespace(args[2])
                    .startTsSeconds(Integer.parseInt(args[3].trim()))
                    .whiteNsRegex(args[4])
                    .build();
        } catch (Exception e) {
            System.err.println("[backup] ERROR: init failed: " + e.getMessage());
            return 2;
        }

        Runtime.getRuntime().addShutdownHook(new Thread(new Runnable() {
            @Override
            public void run() {
                System.err.println("[backup] shutting down...");
                backup.stop();
                backup.close();
            }
        }, "mongo-sync-backup-shutdown"));

        try {
            backup.start();
            long lastRead = 0;
            long lastWrite = 0;
            while (!backup.isStopped()) {
                Thread.sleep(10000L);
                long read = backup.getReadCount();
                long write = backup.getWriteCount();
                System.err.println("[backup] progress read=" + read + " write=" + write
                        + " readRate=" + (read - lastRead) / 10 + "/s"
                        + " writeRate=" + (write - lastWrite) / 10 + "/s"
                        + " lastTs=" + backup.getLastTsSeconds());
                lastRead = read;
                lastWrite = write;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            backup.close();
        }
        return 0;
    }
}
