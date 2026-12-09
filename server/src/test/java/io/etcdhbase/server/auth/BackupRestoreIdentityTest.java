package io.etcdhbase.server.auth;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Checks source-identity rejection and target reauthentication after a generation restore. */
final class BackupRestoreIdentityTest {
  @TempDir Path temporary;

  @Test
  void oldTokenAndForwardingReferenceFailWhileTargetAuthenticationCanRetry() throws Exception {
    AuthSessionServiceTest.verifyRestoredGenerationIdentity(temporary);
  }
}
