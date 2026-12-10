package io.etcdhbase.example.minimal;

import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import java.util.Set;

/** SPI-only example factory that decorates a provider supplied by the host. */
public final class MinimalProviderFactory implements BackendIdentityProviderFactory {
  public static final String PROVIDER_ID = "minimal-example";
  public static final String DELEGATE_PROVIDER_ID = "hbase";

  private static final Set<Capability> CAPABILITIES = Set.of(
      Capability.AUTHENTICATE,
      Capability.BORROW,
      Capability.RETIRE,
      Capability.CLOSE,
      Capability.DRAIN,
      Capability.TRUSTED_AUTHENTICATION,
      Capability.CURRENT_ACCESS_VERIFICATION);

  @Override
  public String providerId() {
    return PROVIDER_ID;
  }

  @Override
  public Set<Capability> capabilities() {
    return CAPABILITIES;
  }

  @Override
  public BackendIdentityProvider create(ProviderContext context) {
    if (!PROVIDER_ID.equals(context.providerId())) {
      throw new IllegalArgumentException("minimal example provider ID does not match selection");
    }
    BackendIdentityProviderFactory delegateFactory =
        context.requireService(BackendIdentityProviderFactory.class);
    ProviderContext delegateContext = new ProviderContext(DELEGATE_PROVIDER_ID,
        context.scope(), context.configuration(), context.services());
    BackendIdentityProvider delegate = delegateFactory.create(delegateContext);
    if (delegate == null || !DELEGATE_PROVIDER_ID.equals(delegate.providerId())) {
      if (delegate != null) {
        delegate.close();
      }
      throw new IllegalStateException("host provider factory returned an unexpected provider");
    }
    return new MinimalProvider(delegate);
  }
}
