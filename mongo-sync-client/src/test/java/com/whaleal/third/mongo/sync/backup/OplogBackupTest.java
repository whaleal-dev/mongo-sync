package com.whaleal.third.mongo.sync.backup;

import org.junit.Test;

import static org.junit.Assert.fail;

/** 备份入口的离线参数校验测试（不连 MongoDB）。 */
public class OplogBackupTest {

    @Test
    public void validateAcceptsValidArgs() {
        OplogBackup.validate("mongodb://src", "mongodb://dst", "archive.oplog", 1700000000, "business\\..+");
    }

    @Test
    public void validateRejectsMissingSource() {
        expectIllegal("", "mongodb://dst", "a.b", 0, ".*");
    }

    @Test
    public void validateRejectsMissingTarget() {
        expectIllegal("mongodb://src", "", "a.b", 0, ".*");
    }

    @Test
    public void validateRejectsNamespaceWithoutDot() {
        expectIllegal("mongodb://src", "mongodb://dst", "oplog", 0, ".*");
    }

    @Test
    public void validateRejectsNegativeStartTs() {
        expectIllegal("mongodb://src", "mongodb://dst", "a.b", -1, ".*");
    }

    @Test
    public void validateRejectsEmptyWhitelist() {
        expectIllegal("mongodb://src", "mongodb://dst", "a.b", 0, "   ");
    }

    @Test
    public void validateRejectsInvalidRegex() {
        expectIllegal("mongodb://src", "mongodb://dst", "a.b", 0, "[");
    }

    private static void expectIllegal(String src, String dst, String ns, int ts, String regex) {
        try {
            OplogBackup.validate(src, dst, ns, ts, regex);
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }
}
