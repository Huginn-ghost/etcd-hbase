package io.etcdhbase.server.auth;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.server.membership.DeploymentBindingAuthorizer;
import io.etcdhbase.server.membership.DeploymentMemberConfiguration;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Binds member lifecycle writes to a currently authorized J50 background identity. */
public final class J50DeploymentBindingAuthorizer implements DeploymentBindingAuthorizer {
  private final HBaseBackendIdentityProvider identities;

  public J50DeploymentBindingAuthorizer(HBaseBackendIdentityProvider identities) {
    this.identities = Objects.requireNonNull(identities, "identities");
  }

  @Override
  public CompletionStage<ByteKey> authorize(AuthorizedBackendIdentity identity,
      DeploymentMemberConfiguration configuration, RequestScope scope) {
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(configuration, "configuration");
    Objects.requireNonNull(scope, "scope");
    if (scope.isClosed() || scope.isDeadlineExceeded()) {
      return CompletableFuture.failedFuture(new IllegalStateException(
          "deployment binding request scope is unavailable"));
    }
    if (!identity.providerId().equals(configuration.providerId())
        || !identity.scope().equals(configuration.authenticationScope())
        || !identity.allowedTableGroupIds().equals(Set.of(configuration.tableGroupId()))) {
      return CompletableFuture.failedFuture(new SecurityException(
          "deployment binding authorization failed"));
    }

    try {
      return identities.verifyCurrentAccess(identity).thenApply(ignored ->
          SubjectIdentityDigests.family(configuration.trustDomain(),
              configuration.backendIdentityDomain(), identity));
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }
}
