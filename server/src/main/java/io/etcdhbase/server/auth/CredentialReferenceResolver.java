package io.etcdhbase.server.auth;

import io.etcdhbase.hbase.identity.HBaseCredentialReferenceResolver;
import io.etcdhbase.server.config.M3AuthenticationConfiguration.CredentialSource;
import io.etcdhbase.server.config.M3AuthenticationConfiguration.IdentityCredential;
import io.etcdhbase.spi.identity.BackendCredentials;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;

/** Adapts runtime identity configuration to the shared credential-reference resolver. */
public final class CredentialReferenceResolver {
  private CredentialReferenceResolver() {}

  public static BackendCredentials resolveIdentity(IdentityCredential identity, String secretDirectory,
      Map<String, String> environment) {
    Objects.requireNonNull(identity, "identity");
    if (identity.source() != CredentialSource.CREDENTIAL_REFERENCE) {
      throw new IllegalArgumentException("identity source does not contain password credentials");
    }
    return HBaseCredentialReferenceResolver.resolveIdentity(
        identity.credentialReference(), secretDirectory, environment);
  }

  public static Path resolveSecretFile(String reference, String secretDirectory) {
    return HBaseCredentialReferenceResolver.resolveSecretFile(reference, secretDirectory);
  }

  public static Path resolvePrivateSecretFile(String reference, String secretDirectory) {
    return HBaseCredentialReferenceResolver.resolvePrivateSecretFile(reference, secretDirectory);
  }
}
