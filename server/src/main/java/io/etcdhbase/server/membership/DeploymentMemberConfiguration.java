package io.etcdhbase.server.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.spi.identity.AuthenticationScope;
import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Trusted process configuration for one advertised member.
 *
 * <p>Construct this from server startup configuration only. RPC requests and member supplied
 * payloads must never choose the member ID, incarnation, permissions, or client URLs.
 */
public record DeploymentMemberConfiguration(
    String trustDomain,
    String tableGroupId,
    long memberId,
    long incarnation,
    String providerId,
    String backendIdentityDomain,
    String connectionProfileId,
    ByteKey datasetDigest,
    ByteKey instanceDigest,
    Set<String> permissions,
    List<URI> clientUrls,
    Optional<DeploymentBinding.OwnerRoute> ownerRoute,
    long bindingTtlMillis,
    long identityExpiresAtEpochMillis) {
  private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,63}");
  private static final long MAX_BINDING_TTL_MILLIS = 30L * 24 * 60 * 60 * 1_000;

  public DeploymentMemberConfiguration {
    new DeploymentBinding.Key(trustDomain, tableGroupId, memberId);
    if (incarnation < 1) {
      throw new IllegalArgumentException("deployment member incarnation must be positive");
    }
    providerId = requireIdentifier(providerId, "providerId");
    backendIdentityDomain = requireIdentifier(backendIdentityDomain, "backendIdentityDomain");
    new AuthenticationScope(tableGroupId, connectionProfileId);
    datasetDigest = copyDigest(datasetDigest, "datasetDigest");
    instanceDigest = copyDigest(instanceDigest, "instanceDigest");
    permissions = Set.copyOf(Objects.requireNonNull(permissions, "permissions"));
    clientUrls = DeploymentBinding.immutableClientUrls(clientUrls);
    ownerRoute = Objects.requireNonNull(ownerRoute, "ownerRoute");
    if (bindingTtlMillis < 1 || bindingTtlMillis > MAX_BINDING_TTL_MILLIS) {
      throw new IllegalArgumentException("deployment binding TTL is outside its configured bounds");
    }
    if (identityExpiresAtEpochMillis < 1) {
      throw new IllegalArgumentException("deployment identity expiry must be positive");
    }
  }

  public DeploymentMemberConfiguration(String trustDomain, String tableGroupId, long memberId,
      long incarnation, String providerId, String backendIdentityDomain, String connectionProfileId,
      ByteKey datasetDigest, ByteKey instanceDigest, Set<String> permissions,
      List<URI> clientUrls, Optional<DeploymentBinding.OwnerRoute> ownerRoute,
      long bindingTtlMillis) {
    this(trustDomain, tableGroupId, memberId, incarnation, providerId, backendIdentityDomain,
        connectionProfileId, datasetDigest, instanceDigest, permissions, clientUrls, ownerRoute,
        bindingTtlMillis, Long.MAX_VALUE);
  }

  /** Preserves the existing static-peer member configuration. */
  public DeploymentMemberConfiguration(String trustDomain, String tableGroupId, long memberId,
      long incarnation, String providerId, String backendIdentityDomain, String connectionProfileId,
      ByteKey datasetDigest, ByteKey instanceDigest, Set<String> permissions,
      List<URI> clientUrls, long bindingTtlMillis) {
    this(trustDomain, tableGroupId, memberId, incarnation, providerId, backendIdentityDomain,
        connectionProfileId, datasetDigest, instanceDigest, permissions, clientUrls,
        Optional.empty(), bindingTtlMillis, Long.MAX_VALUE);
  }

  public DeploymentBinding.Key key() {
    return new DeploymentBinding.Key(trustDomain, tableGroupId, memberId);
  }

  public AuthenticationScope authenticationScope() {
    return new AuthenticationScope(tableGroupId, connectionProfileId);
  }

  DeploymentBinding binding(ByteKey backendIdentityDigest, long expiresAtEpochMillis,
      long version, DeploymentBinding.Phase phase) {
    return new DeploymentBinding(trustDomain, tableGroupId, memberId, incarnation,
        datasetDigest, backendIdentityDigest, instanceDigest, permissions, clientUrls, ownerRoute,
        expiresAtEpochMillis, version, phase);
  }

  @Override
  public String toString() {
    return "DeploymentMemberConfiguration[trustDomain=<redacted>, tableGroupId=<redacted>,"
        + " memberId=<redacted>, incarnation=" + incarnation + ", providerId=<redacted>,"
        + " backendIdentityDomain=<redacted>, connectionProfileId=<redacted>, digests=<redacted>,"
        + " permissions=<redacted>, clientUrls=<redacted>, ownerRoute=<redacted>, bindingTtlMillis=" + bindingTtlMillis
        + "]";
  }

  private static ByteKey copyDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != 32) {
      throw new IllegalArgumentException(name + " must contain a 32-byte SHA-256 digest");
    }
    return ByteKey.copyOf(value.bytes());
  }

  private static String requireIdentifier(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!IDENTIFIER.matcher(value).matches()) {
      throw new IllegalArgumentException(name + " must be a valid configured identifier");
    }
    return value;
  }
}
