package io.etcdhbase.server.membership;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.DeploymentBinding;
import io.etcdhbase.core.membership.DeploymentBindingFence;
import io.etcdhbase.core.membership.DeploymentBindingStore;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.membership.DeploymentBindingLifecycleException.Reason;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Owns the durable register, renew, and revoke transitions for one trusted process configuration.
 *
 * <p>The J50 authorizer runs before any storage access. Every mutation compares the exact value it
 * read, and a failed write response is resolved with a strong read of that exact replacement.
 */
public final class DeploymentBindingLifecycle {
  private static final int MAX_CAS_ATTEMPTS = 16;

  private final DeploymentBindingStore store;
  private final DeploymentBindingAuthorizer authorizer;
  private final DeploymentMemberConfiguration configuration;
  private final LongSupplier currentTimeMillis;

  public DeploymentBindingLifecycle(DeploymentBindingStore store,
      DeploymentBindingAuthorizer authorizer, DeploymentMemberConfiguration configuration) {
    this(store, authorizer, configuration, System::currentTimeMillis);
  }

  DeploymentBindingLifecycle(DeploymentBindingStore store,
      DeploymentBindingAuthorizer authorizer, DeploymentMemberConfiguration configuration,
      LongSupplier currentTimeMillis) {
    this.store = Objects.requireNonNull(store, "store");
    this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
    this.configuration = Objects.requireNonNull(configuration, "configuration");
    this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis, "currentTimeMillis");
  }

  boolean usesConfiguration(DeploymentMemberConfiguration expected) {
    return configuration.equals(Objects.requireNonNull(expected, "expected"));
  }

  /** Creates the first active binding or a newer incarnation after the previous one is fenced. */
  public CompletionStage<DeploymentBindingFence> register(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    return authorized(identity, scope, digest -> registerAttempt(digest, scope, 0));
  }

  /** Extends only the live binding for this exact incarnation and immutable identity. */
  public CompletionStage<DeploymentBindingFence> renew(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    return authorized(identity, scope, digest -> renewAttempt(digest, scope, 0));
  }

  /** Persists the reject-new-operations phase and returns its exact version fence. */
  public CompletionStage<DeploymentBindingFence> beginRevocation(
      AuthorizedBackendIdentity identity, RequestScope scope) {
    return authorized(identity, scope, digest -> beginRevocationAttempt(digest, scope, 0));
  }

  /** Completes revocation only for the exact REVOKING version returned by beginRevocation. */
  public CompletionStage<DeploymentBindingFence> completeRevocation(
      AuthorizedBackendIdentity identity, DeploymentBindingFence revokingFence,
      RequestScope scope) {
    Objects.requireNonNull(revokingFence, "revokingFence");
    if (!revokingFence.key().equals(configuration.key())
        || revokingFence.incarnation() != configuration.incarnation()) {
      return failed(Reason.STALE_FENCE);
    }
    return authorized(identity, scope,
        digest -> completeRevocationAttempt(digest, revokingFence, scope, 0));
  }

  private CompletionStage<DeploymentBindingFence> authorized(AuthorizedBackendIdentity identity,
      RequestScope scope, Function<ByteKey, CompletionStage<DeploymentBindingFence>> operation) {
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(scope, "scope");
    if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);

    final CompletionStage<ByteKey> authorization;
    try {
      authorization = Objects.requireNonNull(
          authorizer.authorize(identity, configuration, scope), "authorization stage");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return authorization.thenCompose(digest -> {
      if (digest == null || digest.length() != 32) {
        return CompletableFuture.failedFuture(new SecurityException(
            "deployment binding authorization failed"));
      }
      if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
      return operation.apply(ByteKey.copyOf(digest.bytes()));
    });
  }

  private CompletionStage<DeploymentBindingFence> registerAttempt(
      ByteKey backendDigest, RequestScope scope, int attempt) {
    if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
    if (attempt >= MAX_CAS_ATTEMPTS) return failed(Reason.RETRY_LIMIT);
    return read(scope).thenCompose(observed -> {
      long now = now();
      if (observed.isEmpty()) {
        DeploymentBinding replacement = configuration.binding(
            backendDigest, expiryFrom(now), 1, DeploymentBinding.Phase.ACTIVE);
        return afterWrite(compareAndSet(Optional.empty(), replacement, scope), replacement,
            scope, attempt, () -> registerAttempt(backendDigest, scope, attempt + 1));
      }

      DeploymentBinding current = observed.orElseThrow();
      if (current.incarnation() > configuration.incarnation()) {
        return failed(Reason.STALE_INCARNATION);
      }
      if (current.incarnation() == configuration.incarnation()) {
        if (!sameConfiguredIdentity(current, backendDigest)) return failed(Reason.IDENTITY_MISMATCH);
        if (current.phase() == DeploymentBinding.Phase.REVOKING) {
          return failed(Reason.REVOCATION_IN_PROGRESS);
        }
        if (current.phase() == DeploymentBinding.Phase.REVOKED) return failed(Reason.REVOKED);
        if (current.isExpiredAt(now)) return failed(Reason.EXPIRED);
        return completed(current);
      }

      // A stalled withdrawal already fenced the old incarnation. Only a strictly newer,
      // authorized incarnation reaches this CAS, which also invalidates the old revocation fence.
      if (current.phase() == DeploymentBinding.Phase.ACTIVE && !current.isExpiredAt(now)) {
        return failed(Reason.ACTIVE_INCARNATION);
      }
      DeploymentBinding replacement = configuration.binding(backendDigest, expiryFrom(now),
          nextVersion(current), DeploymentBinding.Phase.ACTIVE);
      return afterWrite(compareAndSet(Optional.of(current), replacement, scope), replacement,
          scope, attempt, () -> registerAttempt(backendDigest, scope, attempt + 1));
    });
  }

  private CompletionStage<DeploymentBindingFence> renewAttempt(
      ByteKey backendDigest, RequestScope scope, int attempt) {
    if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
    if (attempt >= MAX_CAS_ATTEMPTS) return failed(Reason.RETRY_LIMIT);
    return read(scope).thenCompose(observed -> {
      if (observed.isEmpty()) return failed(Reason.NOT_FOUND);
      DeploymentBinding current = observed.orElseThrow();
      if (current.incarnation() != configuration.incarnation()) {
        return failed(current.incarnation() > configuration.incarnation()
            ? Reason.STALE_INCARNATION : Reason.NOT_REGISTERED);
      }
      if (!sameConfiguredIdentity(current, backendDigest)) return failed(Reason.IDENTITY_MISMATCH);
      if (current.phase() == DeploymentBinding.Phase.REVOKING) {
        return failed(Reason.REVOCATION_IN_PROGRESS);
      }
      if (current.phase() == DeploymentBinding.Phase.REVOKED) return failed(Reason.REVOKED);

      long now = now();
      if (current.isExpiredAt(now)) return failed(Reason.EXPIRED);
      long expiry = expiryFrom(now);
      if (expiry <= current.expiresAtEpochMillis()) return completed(current);
      DeploymentBinding replacement = current.renew(expiry);
      return afterWrite(compareAndSet(Optional.of(current), replacement, scope), replacement,
          scope, attempt, () -> renewAttempt(backendDigest, scope, attempt + 1));
    });
  }

  private CompletionStage<DeploymentBindingFence> beginRevocationAttempt(
      ByteKey backendDigest, RequestScope scope, int attempt) {
    if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
    if (attempt >= MAX_CAS_ATTEMPTS) return failed(Reason.RETRY_LIMIT);
    return read(scope).thenCompose(observed -> {
      if (observed.isEmpty()) return failed(Reason.NOT_FOUND);
      DeploymentBinding current = observed.orElseThrow();
      if (current.incarnation() != configuration.incarnation()) {
        return failed(current.incarnation() > configuration.incarnation()
            ? Reason.STALE_INCARNATION : Reason.NOT_REGISTERED);
      }
      if (!sameConfiguredIdentity(current, backendDigest)) return failed(Reason.IDENTITY_MISMATCH);
      if (current.phase() == DeploymentBinding.Phase.REVOKING) return completed(current);
      if (current.phase() == DeploymentBinding.Phase.REVOKED) return failed(Reason.REVOKED);

      DeploymentBinding replacement = current.beginRevocation();
      return afterWrite(compareAndSet(Optional.of(current), replacement, scope), replacement,
          scope, attempt, () -> beginRevocationAttempt(backendDigest, scope, attempt + 1));
    });
  }

  private CompletionStage<DeploymentBindingFence> completeRevocationAttempt(
      ByteKey backendDigest, DeploymentBindingFence fence, RequestScope scope, int attempt) {
    if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
    if (attempt >= MAX_CAS_ATTEMPTS) return failed(Reason.RETRY_LIMIT);
    return read(scope).thenCompose(observed -> {
      if (observed.isEmpty()) return failed(Reason.NOT_FOUND);
      DeploymentBinding current = observed.orElseThrow();
      if (!sameConfiguredIdentity(current, backendDigest)) return failed(Reason.IDENTITY_MISMATCH);
      if (current.phase() == DeploymentBinding.Phase.REVOKED
          && fence.version() < Long.MAX_VALUE
          && current.incarnation() == fence.incarnation()
          && current.version() == fence.version() + 1) {
        return completed(current);
      }
      if (!fence.matches(current) || current.phase() != DeploymentBinding.Phase.REVOKING) {
        return failed(Reason.STALE_FENCE);
      }

      DeploymentBinding replacement = current.completeRevocation();
      return afterWrite(compareAndSet(Optional.of(current), replacement, scope), replacement,
          scope, attempt, () -> completeRevocationAttempt(backendDigest, fence, scope, attempt + 1));
    });
  }

  private CompletionStage<DeploymentBindingFence> afterWrite(CompletionStage<CasResult> write,
      DeploymentBinding replacement, RequestScope scope, int attempt,
      Supplier<CompletionStage<DeploymentBindingFence>> retry) {
    return write.thenCompose(result -> {
      if (result.outcome() == CasOutcome.APPLIED) return completed(replacement);
      if (attempt + 1 >= MAX_CAS_ATTEMPTS) {
        if (result.outcome() == CasOutcome.RETRY_UNKNOWN) {
          return CompletableFuture.failedFuture(new DeploymentBindingLifecycleException(
              Reason.OUTCOME_UNKNOWN, result.failure()));
        }
        return failed(Reason.RETRY_LIMIT);
      }
      if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
      return retry.get();
    });
  }

  private CompletionStage<CasResult> compareAndSet(Optional<DeploymentBinding> expected,
      DeploymentBinding replacement, RequestScope scope) {
    if (!scopeAvailable(scope)) return failed(Reason.UNAVAILABLE);
    final CompletionStage<Boolean> write;
    try {
      write = Objects.requireNonNull(store.compareAndSet(
          configuration.key(), expected, replacement, scope), "deployment binding CAS stage");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return write.handle((applied, failure) -> {
      if (failure == null && Boolean.TRUE.equals(applied)) {
        return CompletableFuture.completedFuture(new CasResult(CasOutcome.APPLIED, null));
      }
      if (failure == null && Boolean.FALSE.equals(applied)) {
        return CompletableFuture.completedFuture(new CasResult(CasOutcome.CONFLICT, null));
      }
      Throwable cause = failure == null
          ? new IllegalStateException("deployment binding CAS returned no result")
          : unwrap(failure);
      if (!isUnknown(cause)) return CompletableFuture.<CasResult>failedFuture(cause);
      return resolveUnknown(expected, replacement, cause, scope);
    }).thenCompose(Function.identity());
  }

  private CompletionStage<CasResult> resolveUnknown(Optional<DeploymentBinding> expected,
      DeploymentBinding replacement, Throwable writeFailure, RequestScope scope) {
    return read(scope).handle((observed, readFailure) -> {
      if (readFailure != null) {
        DeploymentBindingLifecycleException unknown = new DeploymentBindingLifecycleException(
            Reason.OUTCOME_UNKNOWN, unwrap(writeFailure));
        unknown.addSuppressed(unwrap(readFailure));
        return CompletableFuture.<CasResult>failedFuture(unknown);
      }
      if (observed.filter(replacement::equals).isPresent()) {
        return CompletableFuture.completedFuture(new CasResult(CasOutcome.APPLIED, null));
      }
      if (observed.equals(expected)) {
        return CompletableFuture.completedFuture(new CasResult(CasOutcome.RETRY_UNKNOWN,
            unwrap(writeFailure)));
      }
      return CompletableFuture.completedFuture(new CasResult(CasOutcome.CONFLICT, null));
    }).thenCompose(Function.identity());
  }

  private CompletionStage<Optional<DeploymentBinding>> read(RequestScope scope) {
    if (!scopeAvailable(scope)) return CompletableFuture.failedFuture(exception(Reason.UNAVAILABLE));
    try {
      return Objects.requireNonNull(store.read(configuration.key(), scope),
          "deployment binding read stage");
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  private boolean sameConfiguredIdentity(DeploymentBinding binding, ByteKey backendDigest) {
    return binding.key().equals(configuration.key())
        && binding.incarnation() == configuration.incarnation()
        && binding.datasetDigest().equals(configuration.datasetDigest())
        && binding.backendIdentityDigest().equals(backendDigest)
        && binding.instanceDigest().equals(configuration.instanceDigest())
        && binding.permissions().equals(configuration.permissions())
        && binding.clientUrls().equals(configuration.clientUrls())
        && binding.ownerRoute().equals(configuration.ownerRoute());
  }

  private long now() {
    long value = currentTimeMillis.getAsLong();
    if (value < 1) throw new IllegalStateException("deployment binding clock is invalid");
    return value;
  }

  private long expiryFrom(long now) {
    try {
      long requested = Math.addExact(now, configuration.bindingTtlMillis());
      long bounded = Math.min(requested, configuration.identityExpiresAtEpochMillis());
      if (bounded <= now) {
        throw new IllegalStateException("deployment identity assertion has expired");
      }
      return bounded;
    } catch (ArithmeticException overflow) {
      throw new IllegalStateException("deployment binding expiry is outside its range");
    }
  }

  private static long nextVersion(DeploymentBinding binding) {
    if (binding.version() == Long.MAX_VALUE) {
      throw new IllegalStateException("deployment binding version is exhausted");
    }
    return binding.version() + 1;
  }

  private static boolean scopeAvailable(RequestScope scope) {
    return !scope.isClosed() && !scope.isDeadlineExceeded();
  }

  private static CompletionStage<DeploymentBindingFence> completed(DeploymentBinding binding) {
    return CompletableFuture.completedFuture(DeploymentBindingFence.from(binding));
  }

  private static <T> CompletionStage<T> failed(Reason reason) {
    return CompletableFuture.failedFuture(exception(reason));
  }

  private static DeploymentBindingLifecycleException exception(Reason reason) {
    return new DeploymentBindingLifecycleException(reason);
  }

  private static Throwable unwrap(Throwable failure) {
    Throwable result = failure;
    while ((result instanceof CompletionException
        || result instanceof java.util.concurrent.ExecutionException) && result.getCause() != null) {
      result = result.getCause();
    }
    return result;
  }

  private static boolean isUnknown(Throwable failure) {
    if (!(failure instanceof BackendFailure backend)) return false;
    return switch (backend.category()) {
      case TIMEOUT, CANCELLED, UNAVAILABLE, UNKNOWN -> true;
      default -> false;
    };
  }

  private enum CasOutcome { APPLIED, CONFLICT, RETRY_UNKNOWN }

  private record CasResult(CasOutcome outcome, Throwable failure) {}
}
