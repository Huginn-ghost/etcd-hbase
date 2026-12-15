package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class BackupRestoreImportTest {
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
