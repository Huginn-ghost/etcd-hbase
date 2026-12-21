package io.etcdhbase.server;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Production RPC boundaries and read protections, isolated from recovery scenarios. */
@Timeout(1_800)
final class J52PhysicalCompactIT {
  @TempDir(cleanup = org.junit.jupiter.api.io.CleanupMode.ON_SUCCESS) Path artifacts;

  private J52PhysicalCompactScenario newScenario() {
    return new J52PhysicalCompactScenario(artifacts);
  }

  @Test
  void pinnedGoClientVerifiesCompactRangeAndWatchOnBothLayouts()
      throws Exception {
    newScenario().pinnedGoClientVerifiesCompactRangeAndWatchOnBothLayouts();
  }

  @Test
  void kvOnlyRuntimeCannotReportFullPhysicalCompletion()
      throws Exception {
    newScenario().kvOnlyRuntimeCannotReportFullPhysicalCompletion();
  }

  @Test
  void eventProtectionKeepsPhysicalRpcWaitingAfterKvCompletionInBothLayouts()
      throws Exception {
    newScenario().eventProtectionKeepsPhysicalRpcWaitingAfterKvCompletionInBothLayouts();
  }

  @Test
  void resultQueryPinKeepsPhysicalRpcWaitingUntilItsPageAndAllSystemReceiptsDrainInBothLayouts()
      throws Exception {
    newScenario().resultQueryPinKeepsPhysicalRpcWaitingUntilItsPageAndAllSystemReceiptsDrainInBothLayouts();
  }

  @Test
  void zeroRevisionOnANonemptyTablePersistsCompletionWithoutBusinessScansInBothLayouts()
      throws Exception {
    newScenario().zeroRevisionOnANonemptyTablePersistsCompletionWithoutBusinessScansInBothLayouts();
  }

  @Test
  void physicalRpcWaitsForAnOldPinThenConfirmsEveryEligibleVersionInBothLayouts()
      throws Exception {
    newScenario().physicalRpcWaitsForAnOldPinThenConfirmsEveryEligibleVersionInBothLayouts();
  }
}
