package io.etcdhbase.admin.backup;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Runs the registered restore identity assertions against a disposable real HBase cluster. */
final class BackupRestoreIdentityTest {
  @TempDir Path directory;

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void restoreDropsSourceInvocationAndControlWhilePreservingSourceTables() throws Exception {
    BackupRestoreImportIT scenario = new BackupRestoreImportIT();
    scenario.directory = directory;
    scenario.importsPublishedBackupIntoFreshSaltedGenerationAndResumesRealHBaseBoundaries();
  }
}
