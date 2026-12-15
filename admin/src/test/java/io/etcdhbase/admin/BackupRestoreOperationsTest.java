package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.apache.hadoop.hbase.TableName;
import org.junit.jupiter.api.Test;

final class BackupRestoreOperationsTest {
  @Test
  void restoreTableNamesAreDeterministicPerOperationAndDistinctByRoleAndTable() {
    UUID operation = UUID.fromString("bb72c6c9-2244-4cbc-bccd-4d068b0b2132");
    TableName stage = BackupRestoreImporter.restorePhysicalName(
        "target", operation, "s", "history");
    TableName target = BackupRestoreImporter.restorePhysicalName(
        "target", operation, "t", "history");
    TableName current = BackupRestoreImporter.restorePhysicalName(
        "target", operation, "t", "current");
    TableName nextOperation = BackupRestoreImporter.restorePhysicalName("target",
        UUID.fromString("a229aedb-5cca-4106-bd79-1da35bc38b86"), "t", "history");

    assertNotEquals(stage, target);
    assertNotEquals(target, current);
    assertNotEquals(target, nextOperation);
    assertEquals(target, BackupRestoreImporter.restorePhysicalName(
        "target", operation, "t", "history"));
    assertFalse(target.getNameAsString().contains("history"));
    assertTrue(target.getNameAsString().matches("target:j57r_[0-9a-f]{32}_t_[0-9a-f]{16}"));
  }
}
