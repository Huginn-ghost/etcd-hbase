package io.etcdhbase.server.identity;

import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import java.util.Set;

/** Built-in credentialed HBase provider factory. */
public final class HBaseBackendIdentityProviderFactory implements BackendIdentityProviderFactory {
  @Override
  public String providerId() {
    return "hbase";
  }

  @Override
  public Set<Capability> capabilities() {
    return Set.of(Capability.AUTHENTICATE, Capability.BORROW, Capability.RETIRE,
        Capability.CLOSE, Capability.DRAIN, Capability.CONNECTION_FACTORY,
        Capability.CURRENT_ACCESS_VERIFICATION, Capability.TRUSTED_AUTHENTICATION);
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
