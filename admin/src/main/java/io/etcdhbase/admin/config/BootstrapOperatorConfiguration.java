package io.etcdhbase.admin.config;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Trusted, credential-reference-only configuration for the bootstrap command. */
public record BootstrapOperatorConfiguration(
    int schemaVersion,
    @JsonProperty(required = false) String secretDirectory,
    BootstrapRegistryConfiguration registry,
    List<ClientProfile> clients,
    Identity registryReader,
    Identity registryWriter,
    Identity targetDdl,
    Identity management,
    Identity authControlAdministrator,
    Identity authControlService,
    AuthControl authControl) {

  public BootstrapOperatorConfiguration {
    if (schemaVersion != 1) throw new IllegalArgumentException("unsupported bootstrap operator schema");
    if (secretDirectory != null && !Path.of(secretDirectory).isAbsolute()) {
      throw new IllegalArgumentException("bootstrap secret directory must be absolute");
    }
    Objects.requireNonNull(registry, "registry");
    clients = List.copyOf(Objects.requireNonNull(clients, "clients"));
    if (clients.isEmpty() || clients.size() > 32
        || clients.stream().map(ClientProfile::id).distinct().count() != clients.size()) {
      throw new IllegalArgumentException("bootstrap client profiles are invalid");
    }
    Objects.requireNonNull(registryReader, "registryReader");
    Objects.requireNonNull(registryWriter, "registryWriter");
    Objects.requireNonNull(targetDdl, "targetDdl");
    Objects.requireNonNull(management, "management");
    Objects.requireNonNull(authControlAdministrator, "authControlAdministrator");
    Objects.requireNonNull(authControlService, "authControlService");
    Objects.requireNonNull(authControl, "authControl");
    var identities = List.of(registryReader, registryWriter, targetDdl, management,
        authControlAdministrator, authControlService);
    List<ClientProfile> configuredClients = clients;
    if (identities.stream().anyMatch(identity -> configuredClients.stream()
        .noneMatch(client -> client.id().equals(identity.clientProfileId())))) {
      throw new IllegalArgumentException("bootstrap identity references an unknown client profile");
    }
    if (identities.stream().anyMatch(identity -> identity.credentialReference().startsWith("secret://"))
        && secretDirectory == null) {
      throw new IllegalArgumentException("bootstrap secret directory is required");
    }
    if (registry.descriptorReaderCredentialReference() == null
        || !registry.descriptorReaderCredentialReference().equals(registryReader.credentialReference())
        || !registry.registryWriterCredentialReference().equals(registryWriter.credentialReference())
        || !registry.targetTableDdlCredentialReference().equals(targetDdl.credentialReference())) {
      throw new IllegalArgumentException("bootstrap registry identity bindings do not match");
    }
    Set<String> references = new HashSet<>();
    if (identities.stream().anyMatch(identity -> !references.add(identity.credentialReference()))) {
      throw new IllegalArgumentException("bootstrap identity credentials must be independent");
    }
  }

  /** Ensures configured identity and physical backend bindings match the selected M3 plan. */
  public void validateFor(M3TableGroupPlan plan, InitializationConfiguration initialization) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(initialization, "initialization");
    var source = plan.source();
    var targetProfile = source.hbaseProfile();
    if (targetProfile.authenticationMode()
        != InitializationConfiguration.AuthenticationMode.CREDENTIAL_REFERENCE) {
      throw new IllegalArgumentException("production bootstrap requires a credentialed target");
    }
    registry.requireSeparateFromRuntimeDataIdentity(targetProfile.credentialReference());
    if (List.of(registryReader, registryWriter, targetDdl, management,
        authControlAdministrator, authControlService).stream()
        .anyMatch(identity -> identity.credentialReference().equals(targetProfile.credentialReference()))) {
      throw new IllegalArgumentException("bootstrap credentials must be separate from runtime data");
    }
    if (!management.providerId().equals(source.identityProviderId())) {
      throw new IllegalArgumentException("management provider does not match the target plan");
    }
    requireProfile(initialization, registryReader, registry.registryProfileId());
    requireProfile(initialization, registryWriter, registry.registryProfileId());
    requireProfile(initialization, targetDdl, targetProfile.id());
    requireProfile(initialization, management, targetProfile.id());
    requireProfile(initialization, authControlAdministrator, authControl.hbaseProfileId());
    requireProfile(initialization, authControlService, authControl.hbaseProfileId());
    if (registry.registryProfileId().equals(targetProfile.id())) {
      throw new IllegalArgumentException("bootstrap registry requires a dedicated profile");
    }
    if (authControlAdministrator.providerId().equals(authControlService.providerId())) {
      throw new IllegalArgumentException("auth-control providers must be independent");
    }
    if (initialization.saltProfiles().stream()
        .noneMatch(salt -> salt.id().equals(authControl.saltProfileId()))) {
      throw new IllegalArgumentException("auth-control salt profile is missing");
    }
  }

  public ClientProfile client(Identity identity) {
    return clients.stream().filter(client -> client.id().equals(identity.clientProfileId()))
        .findFirst().orElseThrow(() -> new IllegalArgumentException("bootstrap client is missing"));
  }

  private void requireProfile(InitializationConfiguration initialization, Identity identity,
      String expectedId) {
    ClientProfile client = client(identity);
    if (!client.hbaseProfileId().equals(expectedId)
        || initialization.hbaseProfiles().stream().noneMatch(profile -> profile.id().equals(expectedId)
            && profile.authenticationMode()
                == InitializationConfiguration.AuthenticationMode.CREDENTIAL_REFERENCE)) {
      throw new IllegalArgumentException("bootstrap client backend profile does not match its role");
    }
  }

  @Override
  public String toString() { return "BootstrapOperatorConfiguration[identities=<redacted>]"; }

  public record ClientProfile(String id, String hbaseProfileId, String hbaseSiteFile,
      String authenticatorId, @JsonProperty(required = false) String clusterId) {
    public ClientProfile {
      requireId(id);
      requireId(hbaseProfileId);
      if (hbaseSiteFile == null || !Path.of(hbaseSiteFile).isAbsolute()) {
        throw new IllegalArgumentException("secure HBase configuration requires an absolute path");
      }
      if (!Set.of("kerberos-password", "delegation-token", "digest-password").contains(authenticatorId)) {
        throw new IllegalArgumentException("bootstrap authenticator is unsupported");
      }
      if (clusterId != null && (clusterId.isBlank() || clusterId.length() > 512
          || clusterId.codePoints().anyMatch(Character::isISOControl))) {
        throw new IllegalArgumentException("bootstrap backend cluster identifier is invalid");
      }
    }
  }

  public record Identity(String providerId, String clientProfileId, CredentialSource source,
      String credentialReference, @JsonProperty(required = false) String principal) {
    public Identity {
      requireId(providerId);
      requireId(clientProfileId);
      Objects.requireNonNull(source, "source");
      if (credentialReference == null || credentialReference.length() > 256
          || !credentialReference.matches("(?:env://[A-Z][A-Z0-9_]{0,127}|secret://[A-Za-z0-9][A-Za-z0-9._/-]{0,240})")) {
        throw new IllegalArgumentException("bootstrap identity requires a credential reference");
      }
      if (source == CredentialSource.CREDENTIAL_REFERENCE) {
        if (principal != null) throw new IllegalArgumentException("credential reference supplies its principal");
      } else if (principal == null || principal.isBlank() || principal.length() > 256
          || principal.codePoints().anyMatch(Character::isISOControl)
          || !credentialReference.startsWith("secret://")) {
        throw new IllegalArgumentException("trusted Kerberos identity requires a principal and secret file");
      }
    }

    @Override
    public String toString() { return "Identity[providerId=" + providerId + ", credentials=<redacted>]"; }
  }

  public enum CredentialSource { CREDENTIAL_REFERENCE, KERBEROS_KEYTAB, KERBEROS_TICKET_CACHE }

  public record AuthControl(String hbaseProfileId, String saltProfileId, String tableName,
      String trustDomain) {
    public AuthControl {
      requireId(hbaseProfileId);
      requireId(saltProfileId);
      requireId(trustDomain);
      if (tableName == null || !tableName.matches("[A-Za-z_][A-Za-z0-9_.-]{0,127}")) {
        throw new IllegalArgumentException("auth-control table name is invalid");
      }
    }
  }

  private static void requireId(String value) {
    if (value == null || !value.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalArgumentException("bootstrap identifier is invalid");
    }
  }
}
