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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Delegates backend work while issuing handles owned by this extension instance. */
final class MinimalProvider implements BackendIdentityProvider {
  private final BackendIdentityProvider delegate;
  private final Map<AuthorizedBackendIdentity, AuthorizedBackendIdentity> identities =
      new IdentityHashMap<>();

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
    return delegate.authenticate(credentials, scope).thenApply(this::wrapIdentity);
  }

  @Override
  public CompletionStage<AuthorizedBackendIdentity> authenticateTrusted(
      Callable<? extends AutoCloseable> context, AuthenticationScope scope) {
    return delegate.authenticateTrusted(context, scope).thenApply(this::wrapIdentity);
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
    return delegate.drained().thenRun(this::clearIdentities);
  }

  @Override
  public void close() {
    delegate.close();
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

  private void clearIdentities() {
    synchronized (identities) {
      identities.clear();
    }
  }
}
