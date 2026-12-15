package io.etcdhbase.hbase.identity;

import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.spi.identity.BackendCredentials;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Rejects malformed credentials without starting a KDC or opening a backend. */
class KerberosUserContextTest {
  @TempDir Path temporary;

  @Test
  void rejectsMissingCredentialFilesAndPasswordlessOrUnqualifiedLogins() {
    assertThrows(
        IOException.class,
        () -> KerberosUserContext.fromKeytab("alice@EXAMPLE.TEST", temporary.resolve("missing")));
    try (var noPassword = new BackendCredentials("alice@EXAMPLE.TEST", new char[0]);
        var noRealm = new BackendCredentials("alice", new char[] {'x'})) {
      assertThrows(
          IllegalArgumentException.class, () -> KerberosUserContext.fromPassword(noPassword));
      assertThrows(IllegalArgumentException.class, () -> KerberosUserContext.fromPassword(noRealm));
    }
  }
}
