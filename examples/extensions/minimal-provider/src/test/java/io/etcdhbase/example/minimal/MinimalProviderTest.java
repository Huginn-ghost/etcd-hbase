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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
    var drained = provider.drained().toCompletableFuture();
    assertFalse(drained.isDone());
    delegate.drain.complete(null);
    assertThrows(java.util.concurrent.CompletionException.class,
        drained::join);
  }

  @Test
  void blockingResultCallbackDoesNotHoldProviderLock() throws Exception {
    Fake delegate = new Fake();
    MinimalProvider provider = new MinimalProvider(delegate);
    var result = provider.authenticate(null, SCOPE).toCompletableFuture();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    result.thenAccept(identity -> {
      entered.countDown();
      try {
        release.await();
      } catch (InterruptedException failure) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(failure);
      }
    });
    Thread publisher = Thread.startVirtualThread(() -> delegate.authentication.complete(identity("blocked")));
    try {
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      var concurrent = CompletableFuture.runAsync(() -> {
        try {
          provider.borrow(result.join());
          provider.authenticate(null, SCOPE);
          provider.close();
        } catch (Exception failure) {
          throw new IllegalStateException(failure);
        }
      });
      concurrent.get(5, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      publisher.join(5000);
    }
  }

  @Test
  void closeFailureDoesNotPreventPhysicalDrain() {
    Fake delegate = new Fake();
    delegate.closeFailure = new IllegalStateException("close failed");
    MinimalProvider provider = new MinimalProvider(delegate);
    assertSame(delegate.closeFailure, assertThrows(IllegalStateException.class, provider::close));
    var drained = provider.drained().toCompletableFuture();
    assertFalse(drained.isDone());
    delegate.drain.complete(null);
    drained.join();
  }

  @Test
  void fatalSynchronousAuthenticationFailurePropagates() {
    for (boolean trusted : new boolean[] {false, true}) {
      Fake delegate = new Fake();
      delegate.startFailure = new LinkageError("broken provider");
      MinimalProvider provider = new MinimalProvider(delegate);
      assertSame(delegate.startFailure, assertThrows(LinkageError.class, () -> {
        if (trusted) provider.authenticateTrusted(() -> () -> {}, SCOPE);
        else provider.authenticate(null, SCOPE);
      }));
    }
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
    IllegalStateException closeFailure;
    LinkageError startFailure;
    public String providerId() { return "fake"; }
    public CompletionStage<AuthorizedBackendIdentity> authenticate(BackendCredentials c,
        AuthenticationScope scope) {
      if (startFailure != null) throw startFailure;
      return authentication;
    }
    public CompletionStage<AuthorizedBackendIdentity> authenticateTrusted(
        Callable<? extends AutoCloseable> context, AuthenticationScope scope) {
      if (startFailure != null) throw startFailure;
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
    public void close() {
      closed = true;
      if (closeFailure != null) throw closeFailure;
    }
  }
}
