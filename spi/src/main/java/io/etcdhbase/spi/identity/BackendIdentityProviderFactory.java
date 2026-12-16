package io.etcdhbase.spi.identity;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Process-classpath factory for a configured backend identity provider. */
public interface BackendIdentityProviderFactory {
  /** Capabilities whose lifecycle promises are used by the runtime. */
  enum Capability {
    AUTHENTICATE,
    BORROW,
    RETIRE,
    CLOSE,
    DRAIN,
    CONNECTION_FACTORY,
    TRUSTED_AUTHENTICATION,
    CURRENT_ACCESS_VERIFICATION
  }

  /** Returns the stable ID selected by runtime configuration. */
  String providerId();

  /** Returns the capabilities implemented by every provider created by this factory. */
  Set<Capability> capabilities();

  /** Creates one runtime-owned provider using the supplied immutable startup context. */
  BackendIdentityProvider create(ProviderContext context);

  /** JDK-only data and startup services passed to a factory. */
  record ProviderContext(String providerId, AuthenticationScope scope,
      Map<String, String> configuration, Map<Class<?>, Object> services) {
    public ProviderContext {
      if (providerId == null || providerId.isBlank()) {
        throw new IllegalArgumentException("provider ID is required");
      }
      Objects.requireNonNull(scope, "scope");
      configuration = Map.copyOf(Objects.requireNonNull(configuration, "configuration"));
      services = Map.copyOf(Objects.requireNonNull(services, "services"));
    }

    /** Returns a host-provided, typed startup service or fails with a stable diagnostic. */
    public <T> T requireService(Class<T> serviceType) {
      Objects.requireNonNull(serviceType, "serviceType");
      Object service = services.get(serviceType);
      if (service == null) {
        throw new IllegalArgumentException("required provider startup service is unavailable");
      }
      return serviceType.cast(service);
    }
  }
}
