package io.etcdhbase.example.minimal;

import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityBorrow;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.etcdhbase.spi.identity.BackendIdentityException.Reason;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** Delegates backend work while issuing handles owned by this extension instance. */
final class MinimalProvider implements BackendIdentityProvider {
  private final BackendIdentityProvider delegate;
  private final Map<AuthorizedBackendIdentity, AuthorizedBackendIdentity> identities =
      new IdentityHashMap<>();
  private final Set<CompletableFuture<Void>> pending = new HashSet<>();
  private final CompletableFuture<Void> closeStarted = new CompletableFuture<>();
  private boolean closed;

  MinimalProvider(BackendIdentityProvider delegate) {
    this.delegate = delegate;
  }

  @Override
  public String providerId() {
    return MinimalProviderFactory.PROVIDER_ID;
  }

  @Override
  public CompletionStage<AuthorizedBackendIdentity> authenticate(
      BackendCredentials credentials, AuthenticationScope scope) {
    return authenticate(() -> delegate.authenticate(credentials, scope));
  }

  @Override
  public CompletionStage<AuthorizedBackendIdentity> authenticateTrusted(
      Callable<? extends AutoCloseable> context, AuthenticationScope scope) {
    return authenticate(() -> delegate.authenticateTrusted(context, scope));
  }

  @Override
  public BackendIdentityBorrow borrow(AuthorizedBackendIdentity identity)
      throws BackendIdentityException {
    AuthorizedBackendIdentity delegated = requireIdentity(identity);
    BackendIdentityBorrow borrow = delegate.borrow(delegated);
    return new BackendIdentityBorrow() {
      @Override
      public AuthorizedBackendIdentity identity() {
        return identity;
      }

      @Override
      public CompletionStage<Void> release() {
        return borrow.release();
      }
    };
  }

  @Override
  public CompletionStage<Void> retire(AuthorizedBackendIdentity identity) {
    AuthorizedBackendIdentity delegated;
    try {
      delegated = requireIdentity(identity);
    } catch (BackendIdentityException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return delegate.retire(delegated).thenRun(() -> removeIdentity(identity, delegated));
  }

  @Override
  public CompletionStage<Void> verifyCurrentAccess(AuthorizedBackendIdentity identity) {
    try {
      return delegate.verifyCurrentAccess(requireIdentity(identity));
    } catch (BackendIdentityException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  @Override
  public CompletionStage<Void> drained() {
    CompletableFuture<Void> accepted;
    boolean closing;
    synchronized (identities) {
      accepted = CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new));
      closing = closed;
    }
    CompletionStage<Void> closeGate = closing ? closeStarted : CompletableFuture.completedFuture(null);
    CompletionStage<Void> physicalDrain = closeGate.thenCompose(ignored ->
        accepted.handle((value, failure) -> null)).thenCompose(ignored -> delegate.drained());
    return CompletableFuture.allOf(accepted, physicalDrain.toCompletableFuture()).thenRun(() -> {
      synchronized (identities) {
        if (closing) identities.clear();
      }
    });
  }

  @Override
  public void close() {
    synchronized (identities) {
      if (closed) return;
      closed = true;
    }
    try {
      delegate.close();
    } finally {
      closeStarted.complete(null);
    }
  }

  private CompletionStage<AuthorizedBackendIdentity> authenticate(
      Supplier<CompletionStage<AuthorizedBackendIdentity>> start) {
    CompletableFuture<AuthorizedBackendIdentity> result = new CompletableFuture<>();
    CompletableFuture<Void> settled = new CompletableFuture<>();
    CompletionStage<AuthorizedBackendIdentity> source;
    synchronized (identities) {
      if (closed) return CompletableFuture.failedFuture(
          new BackendIdentityException(Reason.BACKEND_UNAVAILABLE));
      pending.add(settled);
      try {
        source = Objects.requireNonNull(start.get(), "delegate authentication stage");
      } catch (RuntimeException failure) {
        pending.remove(settled);
        return CompletableFuture.failedFuture(failure);
      } catch (Error fatal) {
        pending.remove(settled);
        throw fatal;
      }
    }
    source.whenComplete((identity, failure) -> {
      if (failure != null) {
        result.completeExceptionally(failure);
        settle(settled, null);
        return;
      }
      AuthorizedBackendIdentity wrapped = wrapIdentity(identity);
      boolean eligible;
      synchronized (identities) {
        eligible = !closed;
        if (!eligible) identities.remove(wrapped);
      }
      // Publication is reserved before close; completion may invoke arbitrary caller code.
      boolean published = eligible && result.complete(wrapped);
      if (published) {
        settle(settled, null);
      } else {
        synchronized (identities) {
          identities.remove(wrapped);
        }
        result.completeExceptionally(new BackendIdentityException(Reason.BACKEND_UNAVAILABLE));
        try {
          delegate.retire(identity).whenComplete((ignored, error) -> settle(settled, error));
        } catch (Throwable error) {
          settle(settled, error);
        }
      }
    });
    return result;
  }

  private void settle(CompletableFuture<Void> settled, Throwable failure) {
    synchronized (identities) {
      if (failure == null) {
        pending.remove(settled);
      }
    }
    if (failure == null) {
      settled.complete(null);
    } else {
      settled.completeExceptionally(failure);
    }
  }

  private AuthorizedBackendIdentity wrapIdentity(AuthorizedBackendIdentity delegated) {
    AuthorizedBackendIdentity wrapped = delegated.hasKnownCredentialGeneration()
        ? new AuthorizedBackendIdentity(providerId(), delegated.subject(), delegated.contextRef(),
            delegated.scope(), delegated.allowedTableGroupIds(), delegated.credentialGeneration())
        : AuthorizedBackendIdentity.withUnknownCredentialGeneration(providerId(),
            delegated.subject(), delegated.contextRef(), delegated.scope(),
            delegated.allowedTableGroupIds());
    synchronized (identities) {
      identities.put(wrapped, delegated);
    }
    return wrapped;
  }

  private AuthorizedBackendIdentity requireIdentity(AuthorizedBackendIdentity identity)
      throws BackendIdentityException {
    synchronized (identities) {
      AuthorizedBackendIdentity delegated = identities.get(identity);
      if (delegated != null) {
        return delegated;
      }
    }
    throw new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION);
  }

  private void removeIdentity(AuthorizedBackendIdentity wrapped,
      AuthorizedBackendIdentity delegated) {
    synchronized (identities) {
      identities.remove(wrapped, delegated);
    }
  }

}
