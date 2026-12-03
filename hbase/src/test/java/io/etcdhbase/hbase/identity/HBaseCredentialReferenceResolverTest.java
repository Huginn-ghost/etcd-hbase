package io.etcdhbase.hbase.identity;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HBaseCredentialReferenceResolverTest {
  @TempDir Path directory;

  @Test
  void resolvesEnvironmentAndPrivateFileReferences() throws Exception {
    try (var credentials = HBaseCredentialReferenceResolver.resolveIdentity(
        "env://BOOTSTRAP_CREDENTIAL", null,
        Map.of("BOOTSTRAP_CREDENTIAL", "operator\nsecret-value"))) {
      assertEquals("operator", credentials.principal());
      assertArrayEquals("secret-value".toCharArray(), credentials.copySecret());
    }
    Path file = directory.resolve("credential");
    Files.writeString(file, "operator\nsecret-value");
    Files.setPosixFilePermissions(file, Set.of(PosixFilePermission.OWNER_READ));
    try (var credentials = HBaseCredentialReferenceResolver.resolveIdentity(
        "secret://credential", directory.toString(), Map.of())) {
      assertEquals("operator", credentials.principal());
      assertArrayEquals("secret-value".toCharArray(), credentials.copySecret());
    }
  }

  @Test
  void rejectsOversizedPrivateCredential() throws Exception {
    Path file = directory.resolve("large");
    Files.write(file, new byte[100_000]);
    Files.setPosixFilePermissions(file, Set.of(PosixFilePermission.OWNER_READ));
    assertThrows(IllegalStateException.class, () -> HBaseCredentialReferenceResolver.resolveIdentity(
        "secret://large", directory.toString(), Map.of()));
  }

  @Test
  void rejectsInvalidMissingAndInsecureReferencesWithoutExposingValues() throws Exception {
    var malformed = assertThrows(IllegalStateException.class,
        () -> HBaseCredentialReferenceResolver.resolveIdentity("inline-secret-value", null, Map.of()));
    assertFalse(malformed.getMessage().contains("inline-secret-value"));
    assertThrows(IllegalStateException.class, () -> HBaseCredentialReferenceResolver.resolveIdentity(
        "env://MISSING", null, Map.of()));
    Path file = directory.resolve("public");
    Files.writeString(file, "operator\nsecret-value");
    Files.setPosixFilePermissions(file, Set.of(PosixFilePermission.OWNER_READ,
        PosixFilePermission.GROUP_READ));
    assertThrows(IllegalStateException.class, () -> HBaseCredentialReferenceResolver.resolveIdentity(
        "secret://public", directory.toString(), Map.of()));
    assertThrows(IllegalStateException.class, () -> HBaseCredentialReferenceResolver.resolveSecretFile(
        "secret://../outside", directory.toString()));
  }
}
