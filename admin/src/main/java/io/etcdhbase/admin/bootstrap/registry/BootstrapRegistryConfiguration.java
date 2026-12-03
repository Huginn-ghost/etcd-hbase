package io.etcdhbase.admin.bootstrap.registry;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;
import java.util.regex.Pattern;

/** Strict binding to an externally provisioned registry and its two admin-only credentials. */
public record BootstrapRegistryConfiguration(
    String registryProfileId,
    String registryTableName,
    String registryWriterCredentialReference,
    String targetTableDdlCredentialReference,
    @JsonProperty(required = false) String descriptorReaderCredentialReference) {
  private static final Pattern PROFILE_ID = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,63}");
  private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}");
  private static final Pattern CREDENTIAL_REFERENCE =
      Pattern.compile("(?:env://[A-Z][A-Z0-9_]{0,127}|secret://[A-Za-z0-9][A-Za-z0-9._/-]{0,240})");

  /** Existing API callers supply their already authenticated descriptor reader directly. */
  public BootstrapRegistryConfiguration(String registryProfileId, String registryTableName,
      String registryWriterCredentialReference, String targetTableDdlCredentialReference) {
    this(registryProfileId, registryTableName, registryWriterCredentialReference,
        targetTableDdlCredentialReference, null);
  }

  public BootstrapRegistryConfiguration {
    requireMatch(registryProfileId, PROFILE_ID, "registry profile identifier is invalid");
    requireMatch(registryTableName, TABLE_NAME, "registry table name is invalid");
    requireCredentialReference(registryWriterCredentialReference);
    requireCredentialReference(targetTableDdlCredentialReference);
    if (registryWriterCredentialReference.equals(targetTableDdlCredentialReference)) {
      throw new IllegalArgumentException(
          "registry writer and target table DDL credentials must be distinct");
    }
    if (descriptorReaderCredentialReference != null) {
      requireCredentialReference(descriptorReaderCredentialReference);
      if (descriptorReaderCredentialReference.equals(registryWriterCredentialReference)
          || descriptorReaderCredentialReference.equals(targetTableDdlCredentialReference)) {
        throw new IllegalArgumentException("registry reader credential must be independent");
      }
    }
  }

  /** The registry must be resolved through a profile dedicated to bootstrap administration. */
  public void requireDedicatedFrom(BootstrapTargetBinding target) {
    Objects.requireNonNull(target, "target");
    if (registryProfileId.equals(target.targetProfileId())) {
      throw new IllegalArgumentException(
          "bootstrap registry profile must be separate from the target profile");
    }
  }

  /** Bootstrap administrators must not reuse the runtime data identity's credential reference. */
  public void requireSeparateFromRuntimeDataIdentity(String runtimeCredentialReference) {
    if (runtimeCredentialReference != null
        && (runtimeCredentialReference.equals(registryWriterCredentialReference)
            || runtimeCredentialReference.equals(targetTableDdlCredentialReference)
            || runtimeCredentialReference.equals(descriptorReaderCredentialReference))) {
      throw new IllegalArgumentException(
          "bootstrap administrator credentials must be separate from the runtime data identity");
    }
  }

  @Override
  public String toString() {
    return "BootstrapRegistryConfiguration[registryProfileId="
        + registryProfileId
        + ", registryTableName="
        + registryTableName
        + ", registryWriterCredentialReference=<redacted>"
        + ", targetTableDdlCredentialReference=<redacted>]";
  }

  private static void requireCredentialReference(String reference) {
    if (reference == null
        || reference.length() > 256
        || !CREDENTIAL_REFERENCE.matcher(reference).matches()) {
      throw new IllegalArgumentException(
          "bootstrap admin credentials require a bounded env:// or secret:// reference");
    }
  }

  private static void requireMatch(String value, Pattern pattern, String message) {
    if (value == null || !pattern.matcher(value).matches()) {
      throw new IllegalArgumentException(message);
    }
  }
}
