package io.etcdhbase.example.minimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityBorrow;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.Test;

class MinimalProviderTest {
  private static final AuthenticationScope SCOPE = new AuthenticationScope("group", "profile");

  @Test
  void cancelledAuthenticationRetiresLateIdentityWithoutClosingProvider() {
    for (boolean trusted : new boolean[] {false, true}) {
      Fake delegate = new Fake();
      MinimalProvider provider = new MinimalProvider(delegate);
      CompletableFuture<AuthorizedBackendIdentity> result = trusted
          ? provider.authenticateTrusted(() -> () -> {}, SCOPE).toCompletableFuture()
          : provider.authenticate(null, SCOPE).toCompletableFuture();
      assertTrue(result.cancel(false));
      delegate.authentication.complete(identity("first"));
      assertEquals(1, delegate.retired);
      assertFalse(provider.drained().toCompletableFuture().isDone());
      delegate.retirement.complete(null);
      delegate.drain.complete(null);
      provider.drained().toCompletableFuture().join();
      assertFalse(delegate.closed);
      assertTrue(result.isCancelled());
    }
  }

  @Test
  void oldDrainDoesNotForgetNewIdentity() throws Exception {
    Fake delegate = new Fake();
    MinimalProvider provider = new MinimalProvider(delegate);
    CompletableFuture<Void> oldDrain = provider.drained().toCompletableFuture();
    var authentication = provider.authenticate(null, SCOPE).toCompletableFuture();
    delegate.authentication.complete(identity("second"));
    var wrapped = authentication.join();
    delegate.drain.complete(null);
    oldDrain.join();
    assertSame(wrapped, provider.borrow(wrapped).identity());
  }

  @Test
  void closeBeforeLateAuthenticationRetiresAndWaits() {
    Fake delegate = new Fake();
    MinimalProvider provider = new MinimalProvider(delegate);
    var result = provider.authenticate(null, SCOPE).toCompletableFuture();
    provider.close();
    var drained = provider.drained().toCompletableFuture();
    delegate.authentication.complete(identity("late"));
    assertTrue(result.isCompletedExceptionally());
    assertEquals(1, delegate.retired);
    assertFalse(drained.isDone());
    delegate.retirement.complete(null);
    delegate.drain.complete(null);
    drained.join();
  }

  @Test
  void failedRetirementRemainsVisibleToDrain() {
    Fake delegate = new Fake();
    MinimalProvider provider = new MinimalProvider(delegate);
    var result = provider.authenticate(null, SCOPE).toCompletableFuture();
    result.cancel(false);
    delegate.authentication.complete(identity("orphan"));
    delegate.retirement.completeExceptionally(new IllegalStateException("retire failed"));
    assertThrows(java.util.concurrent.CompletionException.class,
        () -> provider.drained().toCompletableFuture().join());
  }

  private static AuthorizedBackendIdentity identity(String ref) {
    return new AuthorizedBackendIdentity("fake", "user", ref, SCOPE, Set.of("group"), 1);
  }

  private static final class Fake implements BackendIdentityProvider {
    final CompletableFuture<AuthorizedBackendIdentity> authentication = new CompletableFuture<>();
    final CompletableFuture<Void> retirement = new CompletableFuture<>();
    final CompletableFuture<Void> drain = new CompletableFuture<>();
    int retired;
    boolean closed;
    public String providerId() { return "fake"; }
    public CompletionStage<AuthorizedBackendIdentity> authenticate(BackendCredentials c,
        AuthenticationScope scope) { return authentication; }
    public CompletionStage<AuthorizedBackendIdentity> authenticateTrusted(
        Callable<? extends AutoCloseable> context, AuthenticationScope scope) {
      return authentication;
    }
    public CompletionStage<Void> retire(AuthorizedBackendIdentity identity) {
      retired++;
      return retirement;
    }
    public CompletionStage<Void> drained() { return drain; }
    public BackendIdentityBorrow borrow(AuthorizedBackendIdentity identity) {
      return new BackendIdentityBorrow() {
        public AuthorizedBackendIdentity identity() { return identity; }
        public CompletionStage<Void> release() { return CompletableFuture.completedFuture(null); }
      };
    }
    public void close() { closed = true; }
  }
}
