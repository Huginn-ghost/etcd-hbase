package io.etcdhbase.server;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Independent JVM shard for owner handoff and physical-compaction process recovery. */
@Timeout(900)
final class J52PhysicalCompactRecoveryIT {
  @TempDir(cleanup = org.junit.jupiter.api.io.CleanupMode.ON_SUCCESS) Path artifacts;

  private J52PhysicalCompactScenario newScenario() {
    return new J52PhysicalCompactScenario(artifacts);
  }

  @Test
  void standbyForwardsCompactOverMtlsAndKeepsWaitingAcrossOwnerTakeoverInBothLayouts()
      throws Exception {
    newScenario().standbyForwardsCompactOverMtlsAndKeepsWaitingAcrossOwnerTakeoverInBothLayouts();
  }

  @Test
  void cancelledPhysicalRpcResumesAfterOwnerProcessDeathAndLogicalOnlyRegistration()
      throws Exception {
    newScenario().cancelledPhysicalRpcResumesAfterOwnerProcessDeathAndLogicalOnlyRegistration();
  }
}
