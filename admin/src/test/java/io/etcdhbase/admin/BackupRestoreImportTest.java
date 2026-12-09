package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import java.util.UUID;
import org.apache.hadoop.hbase.TableName;
import org.junit.jupiter.api.Test;

final class BackupRestoreImportTest {
  @Test
  void restoreTableNamesAreDeterministicPerOperationAndDistinctByRoleAndTable() {
    UUID operation = UUID.fromString("bb72c6c9-2244-4cbc-bccd-4d068b0b2132");
    TableName stage = BackupRestoreImporter.restorePhysicalName("target", operation, "s", "history");
    TableName target = BackupRestoreImporter.restorePhysicalName("target", operation, "t", "history");
    TableName current = BackupRestoreImporter.restorePhysicalName("target", operation, "t", "current");
    TableName nextOperation = BackupRestoreImporter.restorePhysicalName("target",
        UUID.fromString("a229aedb-5cca-4106-bd79-1da35bc38b86"), "t", "history");

    assertNotEquals(stage, target);
    assertNotEquals(target, current);
    assertNotEquals(target, nextOperation);
    assertEquals(target, BackupRestoreImporter.restorePhysicalName("target", operation, "t", "history"));
    assertFalse(target.getNameAsString().contains("history"));
    assertTrue(target.getNameAsString().matches("target:j57r_[0-9a-f]{32}_t_[0-9a-f]{16}"));
  }

  @Test
  void parserRequiresExplicitNewOperationAndSelectedJ55Layout() {
    UUID operation = UUID.randomUUID();
    var parsed = BackupRestoreImportCommand.parse(new String[] {
        "restore", "--initialization", "/tmp/init.json", "--operator", "/tmp/operator.json",
        "--table-group", "dataset", "--history-layout", "NATIVE_CELL_VERSIONS",
        "--target-salt-profile", "salt-v2", "--backup-directory", "/tmp/backup",
        "--restore-operation-id", operation.toString()});

    assertEquals(operation, parsed.restoreOperationId());
    assertEquals(HistoryLayout.NATIVE_CELL_VERSIONS, parsed.historyLayout());
    assertThrows(IllegalArgumentException.class, () -> BackupRestoreImportCommand.parse(
        new String[] {"restore", "--initialization", "/tmp/init.json"}));
    assertThrows(IllegalArgumentException.class, () -> BackupRestoreImportCommand.parse(
        new String[] {"restore", "--initialization", "/tmp/init.json", "--initialization",
            "/tmp/other.json"}));
    assertThrows(IllegalArgumentException.class, () -> BackupRestoreImportCommand.parse(
        new String[] {"restore", "--initialization", "/tmp/init.json", "--operator", "/tmp/operator.json",
            "--table-group", "dataset", "--history-layout", "UNDECIDED",
            "--target-salt-profile", "salt-v2", "--backup-directory", "/tmp/backup",
            "--restore-operation-id", operation.toString()}));
  }

  @Test
  void verifyActionRequiresTheSameExplicitOperationAndSelectedLayout() {
    UUID operation = UUID.randomUUID();
    var parsed = BackupRestoreImportCommand.parse(new String[] {
        "verify", "--initialization", "/tmp/init.json", "--operator", "/tmp/operator.json",
        "--table-group", "dataset", "--history-layout", "SEPARATE_HISTORY_TABLE",
        "--target-salt-profile", "salt-v2", "--backup-directory", "/tmp/backup",
        "--restore-operation-id", operation.toString()});

    assertEquals("verify", parsed.action());
    assertEquals(operation, parsed.restoreOperationId());
    assertEquals(HistoryLayout.SEPARATE_HISTORY_TABLE, parsed.historyLayout());
    assertThrows(IllegalArgumentException.class, () -> BackupRestoreImportCommand.parse(
        new String[] {"verify", "--initialization", "/tmp/init.json"}));
  }
}
