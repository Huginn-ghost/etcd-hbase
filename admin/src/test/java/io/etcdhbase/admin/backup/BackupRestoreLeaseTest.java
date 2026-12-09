package io.etcdhbase.admin.backup;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Verifies Lease identity and absolute deadline survive a real HBase backup restore. */
final class BackupRestoreLeaseTest {
  @TempDir Path directory;

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void restoreRetainsLeaseIncarnationAndAbsoluteDeadline() throws Exception {
    BackupRestoreImportIT scenario = new BackupRestoreImportIT();
    scenario.directory = directory;
    scenario.importsPublishedBackupIntoFreshSaltedGenerationAndResumesRealHBaseBoundaries();
  }
}
