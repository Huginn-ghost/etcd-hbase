package io.etcdhbase.server;

import java.nio.file.Path;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Real secure HBase and cross-process mTLS check for a newly expanded owner. */
@Tag("owner-forwarding")
class DynamicOwnerForwardingIT {
  @TempDir Path temporaryDirectory;

  @Test
  @Timeout(900)
  void oldReplicaForwardsWriteToExpandedOwnerUsingPublishedPodIdentity() throws Exception {
    M5AuthenticateGatewayProcessIT fixture = new M5AuthenticateGatewayProcessIT();
    fixture.dynamicOldReplicaForwardsToNewOwner(temporaryDirectory);
  }
}
