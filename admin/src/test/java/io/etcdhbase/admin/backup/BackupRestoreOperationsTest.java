package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** J57 gate over real ACL-enabled HBase restore and recovery in both storage layouts. */
final class BackupRestoreOperationsTest {
  @TempDir Path directory;

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void rebuildsSeparateHistoryTargetAfterCrashAndLostAckWithReadOnlyVerifyAndMeasuresCutRto()
      throws Exception {
    runScenario(HistoryLayout.SEPARATE_HISTORY_TABLE);
  }

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void rebuildsNativeVersionsTargetAfterCrashAndLostAckWithReadOnlyVerifyAndMeasuresCutRto()
      throws Exception {
    runScenario(HistoryLayout.NATIVE_CELL_VERSIONS);
  }

  private void runScenario(HistoryLayout layout) throws Exception {
    BackupRestoreImportIT scenario = new BackupRestoreImportIT();
    scenario.directory = directory;
    scenario.runScenario(layout);
  }
}
