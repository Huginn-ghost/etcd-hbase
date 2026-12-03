package io.etcdhbase.admin.bootstrap;

import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.storage.AuthControlBinding;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Trusted bootstrap wiring for target metadata, auth-control administration, and the independent
 * auth-control service identity. Provider IDs and scopes come from trusted configuration; this
 * context contains no credentials.
 */
public final class BootstrapAuthControlContext {
  private final HBaseConnectionFactory managementConnections;
  private final AuthorizedBackendIdentity managementIdentity;
  private final String managementProviderId;
  private final AuthenticationScope managementScope;
  private final HBaseConnectionFactory authControlAdministratorConnections;
  private final AuthorizedBackendIdentity authControlAdministratorIdentity;
  private final String authControlAdministratorProviderId;
  private final HBaseConnectionFactory authControlConnections;
  private final AuthorizedBackendIdentity authControlIdentity;
  private final String authControlProviderId;
  private final AuthenticationScope authControlScope;
  private final AuthControlBinding binding;

  public BootstrapAuthControlContext(
      HBaseConnectionFactory managementConnections,
      AuthorizedBackendIdentity managementIdentity,
      String managementProviderId,
      AuthenticationScope managementScope,
      HBaseConnectionFactory authControlAdministratorConnections,
      AuthorizedBackendIdentity authControlAdministratorIdentity,
      String authControlAdministratorProviderId,
      HBaseConnectionFactory authControlConnections,
      AuthorizedBackendIdentity authControlIdentity,
      String authControlProviderId,
      AuthenticationScope authControlScope,
      AuthControlBinding binding) {
    this.managementConnections = Objects.requireNonNull(
        managementConnections, "managementConnections");
    this.managementIdentity = Objects.requireNonNull(managementIdentity, "managementIdentity");
    this.managementProviderId = requireProviderId(managementProviderId, "managementProviderId");
    this.managementScope = Objects.requireNonNull(managementScope, "managementScope");
    this.authControlAdministratorConnections = Objects.requireNonNull(
        authControlAdministratorConnections, "authControlAdministratorConnections");
    this.authControlAdministratorIdentity = Objects.requireNonNull(
        authControlAdministratorIdentity, "authControlAdministratorIdentity");
    this.authControlAdministratorProviderId = requireProviderId(
        authControlAdministratorProviderId, "authControlAdministratorProviderId");
    this.authControlConnections = Objects.requireNonNull(
        authControlConnections, "authControlConnections");
    this.authControlIdentity = Objects.requireNonNull(authControlIdentity, "authControlIdentity");
    this.authControlProviderId = requireProviderId(
        authControlProviderId, "authControlProviderId");
    this.authControlScope = Objects.requireNonNull(authControlScope, "authControlScope");
    this.binding = Objects.requireNonNull(binding, "binding");
  }

  public HBaseConnectionFactory managementConnections() { return managementConnections; }
  public AuthorizedBackendIdentity managementIdentity() { return managementIdentity; }
  public HBaseConnectionFactory authControlAdministratorConnections() {
    return authControlAdministratorConnections;
  }
  public AuthorizedBackendIdentity authControlAdministratorIdentity() {
    return authControlAdministratorIdentity;
  }
  public HBaseConnectionFactory authControlConnections() { return authControlConnections; }
  public AuthorizedBackendIdentity authControlIdentity() { return authControlIdentity; }
  public AuthControlBinding binding() { return binding; }

  /** Checks every identity against its trusted provider/scope configuration and target plan. */
  public void validateForBootstrap(M3TableGroupPlan plan) throws BackendIdentityException {
    Objects.requireNonNull(plan, "plan");
    var source = plan.source();
    AuthenticationScope expectedManagementScope =
        new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
    if (!managementProviderId.equals(source.identityProviderId())
        || !managementScope.equals(expectedManagementScope)
        || !matches(managementIdentity, managementProviderId, managementScope)) {
      throw insufficientPermission();
    }
    if (!matches(
            authControlAdministratorIdentity,
            authControlAdministratorProviderId,
            authControlScope)
        || !matches(authControlIdentity, authControlProviderId, authControlScope)) {
      throw insufficientPermission();
    }
  }

  /** Stable storage and service-identity binding; live credentials are deliberately excluded. */
  public String authControlBindingFingerprint() {
    return authControlBindingFingerprint(binding, authControlProviderId, authControlScope);
  }

  /** Computes the same binding from the trusted runtime's actual auth-control configuration. */
  public static String authControlBindingFingerprint(
      AuthControlBinding binding, String providerId, AuthenticationScope scope) {
    Objects.requireNonNull(binding, "binding");
    requireProviderId(providerId, "providerId");
    Objects.requireNonNull(scope, "scope");
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      update(digest, "etcd-hbase/bootstrap-auth-control-binding/v1");
      update(digest, binding.fingerprint());
      update(digest, providerId);
      update(digest, scope.tableGroupId());
      update(digest, scope.connectionProfileId());
      return "sha256:" + HexFormat.of().formatHex(digest.digest());
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  @Override
  public String toString() {
    return "BootstrapAuthControlContext[identities=<redacted>, binding=<redacted>]";
  }

  private static boolean matches(
      AuthorizedBackendIdentity identity, String providerId, AuthenticationScope scope) {
    return providerId.equals(identity.providerId())
        && scope.equals(identity.scope())
        && identity.allowedTableGroupIds().contains(scope.tableGroupId());
  }

  private static BackendIdentityException insufficientPermission() {
    return new BackendIdentityException(BackendIdentityException.Reason.INSUFFICIENT_PERMISSION);
  }

  private static String requireProviderId(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!value.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalArgumentException(name + " must be a configured provider identifier");
    }
    return value;
  }

  private static void update(MessageDigest digest, String value) {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
    digest.update(bytes);
  }
}
