package io.etcdhbase.server.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.concurrent.CompletionStage;

/** Authorizes the configured backend identity and returns its non-secret family digest. */
public interface DeploymentBindingAuthorizer {
  CompletionStage<ByteKey> authorize(
      AuthorizedBackendIdentity identity,
      DeploymentMemberConfiguration configuration,
      RequestScope scope);
}
