package io.etcdhbase.server.identity;

import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import java.util.Set;

/** Built-in development-only provider factory for the explicit no-auth mode. */
public final class DevelopmentNoAuthIdentityProviderFactory implements BackendIdentityProviderFactory {
  @Override
  public String providerId() {
    return BackendIdentityProvider.DEVELOPMENT_NO_AUTH_PROVIDER_ID;
  }

  @Override
  public Set<Capability> capabilities() {
    return Set.of(Capability.AUTHENTICATE, Capability.BORROW, Capability.RETIRE,
        Capability.CLOSE, Capability.DRAIN, Capability.CONNECTION_FACTORY);
  }

  @Override
  public BackendIdentityProvider create(ProviderContext context) {
    HBaseProviderConstruction construction = context.requireService(HBaseProviderConstruction.class);
    return new HBaseBackendIdentityProvider(context.providerId(), context.scope(),
        construction.configuration(), construction.authenticator(), construction.verifier(),
        construction.maximumContexts(), construction.authenticationWorkers(),
        construction.maximumAccessChecks(), construction.timeout());
  }
}
