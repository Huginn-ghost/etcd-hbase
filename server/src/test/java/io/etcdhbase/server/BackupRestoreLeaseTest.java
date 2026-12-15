package io.etcdhbase.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises startup expiry closure and the J53 atomic revoke path against real Mini HBase. */
@Timeout(600)
final class BackupRestoreLeaseTest {
  @Test
  void runtimeOpensAfterExpiredLeaseKeysAndDeleteEventsAreCommitted() throws Exception {
    io.etcdhbase.admin.backup.BackupSnapshotExportRunIT.verifyRestoredLeaseClosure();
  }
}
