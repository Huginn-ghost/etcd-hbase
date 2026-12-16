package io.etcdhbase.server;

import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.ProviderContext;
import java.lang.reflect.Method;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Discovers provider factories once at process startup and validates configured identities. */
final class BackendIdentityProviderFactories {
  private final Map<String, BackendIdentityProviderFactory> factories;

  private BackendIdentityProviderFactories(Map<String, BackendIdentityProviderFactory> factories) {
    this.factories = Map.copyOf(factories);
  }

  static BackendIdentityProviderFactories discover() {
    try {
      return fromFactories(ServiceLoader.load(BackendIdentityProviderFactory.class,
          ClassLoader.getSystemClassLoader()));
    } catch (ServiceConfigurationError failure) {
      throw new IllegalStateException("backend identity provider factory discovery failed", failure);
    }
  }

  static BackendIdentityProviderFactories fromFactories(
      Iterable<? extends BackendIdentityProviderFactory> candidates) {
    Map<String, BackendIdentityProviderFactory> discovered = new LinkedHashMap<>();
    for (BackendIdentityProviderFactory factory : candidates) {
      String id = requireFactoryId(factory);
      if (discovered.containsKey(id)) {
        throw new IllegalStateException("duplicate backend identity provider factory ID: " + id);
      }
      Set<Capability> capabilities = requireCapabilities(factory);
      if (capabilities.isEmpty()) {
        throw new IllegalStateException("backend identity provider factory has no capabilities: " + id);
      }
      discovered.put(id, factory);
    }
    return new BackendIdentityProviderFactories(discovered);
  }

  void require(String providerId, Set<Capability> required) {
    BackendIdentityProviderFactory factory = factory(providerId);
    Set<Capability> available = requireCapabilities(factory);
    EnumSet<Capability> missing = EnumSet.noneOf(Capability.class);
    missing.addAll(required);
    missing.removeAll(available);
    if (!missing.isEmpty()) {
      throw new IllegalStateException("backend identity provider factory lacks required capabilities: "
          + providerId + " " + missing);
    }
  }

  BackendIdentityProvider create(String providerId, AuthenticationScope scope,
      Map<String, String> configuration, Map<Class<?>, Object> services,
      Set<Capability> required) {
    require(providerId, required);
    BackendIdentityProvider provider = factory(providerId).create(
        new ProviderContext(providerId, scope, configuration, services));
    if (provider == null) {
      throw new IllegalStateException("backend identity provider factory returned no instance: "
          + providerId);
    }
    String actualId;
    try {
      actualId = provider.providerId();
    } catch (RuntimeException | Error failure) {
      throw closeAndFail(provider, new IllegalStateException(
          "backend identity provider instance ID does not match selection: " + providerId, failure));
    }
    if (!providerId.equals(actualId)) {
      throw closeAndFail(provider, new IllegalStateException(
          "backend identity provider instance ID does not match selection: " + providerId));
    }
    verifyProviderCapabilities(providerId, provider, required);
    return provider;
  }

  private static void verifyProviderCapabilities(String providerId,
      BackendIdentityProvider provider, Set<Capability> required) {
    EnumSet<Capability> missing = EnumSet.noneOf(Capability.class);
    for (Capability capability : required) {
      if (!isImplemented(provider, capability)) missing.add(capability);
    }
    if (!missing.isEmpty()) {
      throw closeAndFail(provider, new IllegalStateException(
          "backend identity provider instance lacks declared capabilities: "
              + providerId + " " + missing));
    }
  }

  private static boolean isImplemented(BackendIdentityProvider provider, Capability capability) {
    return switch (capability) {
      case AUTHENTICATE, CLOSE -> true;
      case BORROW -> overrides(provider, "borrow", AuthorizedBackendIdentity.class);
      case RETIRE -> overrides(provider, "retire", AuthorizedBackendIdentity.class);
      case DRAIN -> overrides(provider, "drained");
      case CONNECTION_FACTORY -> provider instanceof io.etcdhbase.hbase.api.HBaseConnectionFactory;
      case TRUSTED_AUTHENTICATION -> overrides(provider, "authenticateTrusted",
          java.util.concurrent.Callable.class, AuthenticationScope.class);
      case CURRENT_ACCESS_VERIFICATION -> overrides(provider, "verifyCurrentAccess",
          AuthorizedBackendIdentity.class);
    };
  }

  private static boolean overrides(BackendIdentityProvider provider, String methodName,
      Class<?>... parameterTypes) {
    try {
      Method method = provider.getClass().getMethod(methodName, parameterTypes);
      return method.getDeclaringClass() != BackendIdentityProvider.class;
    } catch (NoSuchMethodException impossible) {
      return false;
    }
  }

  private BackendIdentityProviderFactory factory(String providerId) {
    BackendIdentityProviderFactory factory = factories.get(providerId);
    if (factory == null) {
      throw new IllegalStateException("backend identity provider factory is not available: " + providerId);
    }
    return factory;
  }

  private static String requireFactoryId(BackendIdentityProviderFactory factory) {
    String id = factory.providerId();
    if (id == null || !id.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalStateException("backend identity provider factory ID is invalid");
    }
    return id;
  }

  private static Set<Capability> requireCapabilities(BackendIdentityProviderFactory factory) {
    try {
      return Set.copyOf(Objects.requireNonNull(factory.capabilities(), "factory capabilities"));
    } catch (NullPointerException invalid) {
      throw new IllegalStateException("backend identity provider factory capabilities are invalid",
          invalid);
    }
  }

  static final class RejectedProviderException extends IllegalStateException
      implements io.etcdhbase.server.auth.RejectedProviderCleanup {
    private final CompletionStage<Void> cleanup;

    RejectedProviderException(IllegalStateException failure, CompletionStage<Void> cleanup) {
      super(failure.getMessage(), failure.getCause());
      for (Throwable suppressed : failure.getSuppressed()) addSuppressed(suppressed);
      this.cleanup = cleanup;
    }

    @Override public CompletionStage<Void> cleanup() { return cleanup; }
  }

  private static IllegalStateException closeAndFail(BackendIdentityProvider provider,
      IllegalStateException failure) {
    Throwable closeFailure = null;
    try {
      provider.close();
    } catch (RuntimeException | Error cleanup) {
      if (cleanup != failure) failure.addSuppressed(cleanup);
      closeFailure = cleanup;
    }
    CompletionStage<Void> drained;
    try {
      drained = Objects.requireNonNull(provider.drained(), "provider drain stage");
    } catch (RuntimeException | Error cleanup) {
      if (cleanup != failure) failure.addSuppressed(cleanup);
      drained = CompletableFuture.failedFuture(cleanup);
    }
    Throwable closeResult = closeFailure;
    CompletionStage<Void> cleanup = drained.handle((ignored, drainFailure) -> {
      if (closeResult != null) {
        if (drainFailure != null && drainFailure != closeResult) closeResult.addSuppressed(drainFailure);
        throw new java.util.concurrent.CompletionException(closeResult);
      }
      if (drainFailure != null) throw new java.util.concurrent.CompletionException(drainFailure);
      return null;
    });
    return new RejectedProviderException(failure, cleanup);
  }
}
