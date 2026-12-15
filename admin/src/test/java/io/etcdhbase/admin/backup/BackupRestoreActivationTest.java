package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Exercises target opening only after real HBase restore closure and watermark verification. */
final class BackupRestoreActivationTest {
  @TempDir Path directory;

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void opensRestoredTargetAtVerifiedWatermarksAndClaimsANewOwner() throws Exception {
    BackupRestoreImportIT scenario = new BackupRestoreImportIT();
    scenario.directory = directory;
    scenario.runScenario(HistoryLayout.SEPARATE_HISTORY_TABLE);
  }
}
