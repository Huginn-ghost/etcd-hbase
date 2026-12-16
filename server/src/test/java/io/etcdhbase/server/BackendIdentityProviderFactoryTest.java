package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.Capability;
import io.etcdhbase.spi.identity.BackendIdentityProviderFactory.ProviderContext;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class BackendIdentityProviderFactoryTest {
  @Test
  void rejectsDuplicateFactoryIdsDuringStartupDiscovery() {
    var failure = assertThrows(IllegalStateException.class,
        () -> BackendIdentityProviderFactories.fromFactories(List.of(
            new BackendIdentityProviderCapabilitiesTest.TestFactory(
                "duplicate", Set.of(Capability.AUTHENTICATE)),
            new BackendIdentityProviderCapabilitiesTest.TestFactory(
                "duplicate", Set.of(Capability.AUTHENTICATE)))));

    assertEquals("duplicate backend identity provider factory ID: duplicate", failure.getMessage());
  }

  @Test
  void checksFactoryDescriptorMatchesCreatedProviderAndClosesMismatch() {
    AtomicBoolean closed = new AtomicBoolean();
    BackendIdentityProviderFactory factory = new BackendIdentityProviderFactory() {
      @Override public String providerId() { return "selected"; }
      @Override public Set<Capability> capabilities() { return Set.of(Capability.AUTHENTICATE); }
      @Override public BackendIdentityProvider create(ProviderContext context) {
        return mismatchedProvider(closed);
      }
    };
    var factories = BackendIdentityProviderFactories.fromFactories(List.of(factory));

    var failure = assertThrows(IllegalStateException.class, () -> factories.create("selected",
        new AuthenticationScope("group", "profile"), Map.of(), Map.of(),
        Set.of(Capability.AUTHENTICATE)));

    assertEquals("backend identity provider instance ID does not match selection: selected",
        failure.getMessage());
    assertTrue(closed.get());
  }

  @Test
  void rejectedProviderReturnsWithoutWaitingAndKeepsCleanupForStartupRollback() throws Exception {
    var drain = new CompletableFuture<Void>();
    var closed = new AtomicBoolean();
    BackendIdentityProviderFactory factory = new BackendIdentityProviderFactory() {
      @Override public String providerId() { return "selected"; }
      @Override public Set<Capability> capabilities() { return Set.of(Capability.AUTHENTICATE); }
      @Override public BackendIdentityProvider create(ProviderContext context) {
        return (BackendIdentityProvider) Proxy.newProxyInstance(
            BackendIdentityProvider.class.getClassLoader(),
            new Class<?>[] {BackendIdentityProvider.class}, (proxy, method, arguments) -> {
              if (method.getName().equals("providerId")) return "wrong";
              if (method.getName().equals("close")) { closed.set(true); return null; }
              if (method.getName().equals("drained")) return drain;
              return null;
            });
      }
    };
    var factories = BackendIdentityProviderFactories.fromFactories(List.of(factory));
    var failure = assertTimeoutPreemptively(Duration.ofSeconds(2), () -> assertThrows(
        BackendIdentityProviderFactories.RejectedProviderException.class,
        () -> factories.create("selected", new AuthenticationScope("group", "profile"),
            Map.of(), Map.of(), Set.of(Capability.AUTHENTICATE))));
    assertEquals("backend identity provider instance ID does not match selection: selected", failure.getMessage());
    assertTrue(closed.get());
    var resources = new M3RuntimeGroups.GroupResources();
    var background = org.mockito.Mockito.mock(BackendIdentityProvider.class);
    var backgroundClosed = new java.util.concurrent.CountDownLatch(1);
    org.mockito.Mockito.doAnswer(call -> { backgroundClosed.countDown(); return null; })
        .when(background).close();
    org.mockito.Mockito.when(background.drained()).thenReturn(CompletableFuture.completedFuture(null));
    var field = M3RuntimeGroups.GroupResources.class.getDeclaredField("backendProvider");
    field.setAccessible(true);
    field.set(resources, background);
    var cleanup = M3RuntimeGroups.closeAfterRejectedProvider(failure.cleanup(), resources,
        CompletableFuture.completedFuture(null));
    assertTrue(backgroundClosed.await(2, java.util.concurrent.TimeUnit.SECONDS));
    assertFalse(cleanup.isDone());
    M3RuntimeGroups.awaitCleanup(cleanup, RuntimeShutdownDeadline.afterMillis(0), failure);
    assertTrue(java.util.Arrays.stream(failure.getSuppressed())
        .anyMatch(cause -> cause instanceof java.util.concurrent.TimeoutException));
    assertFalse(cleanup.isDone());
    drain.complete(null);
    cleanup.get(2, java.util.concurrent.TimeUnit.SECONDS);
  }

  private static BackendIdentityProvider mismatchedProvider(AtomicBoolean closed) {
    return (BackendIdentityProvider) Proxy.newProxyInstance(
        BackendIdentityProvider.class.getClassLoader(),
        new Class<?>[] {BackendIdentityProvider.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("providerId")) return "wrong";
          if (method.getName().equals("close")) {
            closed.set(true);
            return null;
          }
          if (method.getName().equals("drained")) {
            return CompletableFuture.completedFuture(null);
          }
          assertFalse(closed.get());
          return null;
        });
  }
}
