package io.etcdhbase.server.auth;

import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.auth.AuthSessionRuntimeLease;
import io.etcdhbase.core.auth.AuthSessionStore;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Owns one server runtime's durable lease, local admission state, and request borrow scopes. */
final class AuthRuntimeLeaseCoordinator implements AutoCloseable {
  private static final int MAX_RUNTIME_LEASE_CAS_RETRIES = 3;
  private static final long RUNTIME_LEASE_TTL_MILLIS = Duration.ofMinutes(2).toMillis();
  private static final long RUNTIME_LEASE_RENEW_AHEAD_MILLIS = Duration.ofSeconds(30).toMillis();
  private static final Duration RUNTIME_LEASE_CLOSE_TIMEOUT = Duration.ofSeconds(10);
  private static final Executor RUNTIME_CLEANUP = task ->
      Thread.ofVirtual().name("auth-session-runtime-cleanup").start(task);

  private final AuthSessionStore store;
  private final Clock clock;
  private final ByteKey runtimeInstanceId;
  private final AtomicReference<AuthSessionRuntimeLease> runtimeLease = new AtomicReference<>();
  private final AtomicReference<CompletableFuture<Void>> runtimeLeaseRefresh = new AtomicReference<>();
  private final AtomicBoolean runtimeLeaseAvailable = new AtomicBoolean();
  private final AtomicBoolean runtimeLeaseFenced = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final ConcurrentHashMap<ByteKey, RequestScope> activeBorrowScopes =
      new ConcurrentHashMap<>();
  private volatile boolean closeComplete;

  AuthRuntimeLeaseCoordinator(AuthSessionStore store, Clock clock, SecureRandom random) {
    this(store, clock, newRuntimeInstanceId(random));
  }

  AuthRuntimeLeaseCoordinator(AuthSessionStore store, Clock clock, ByteKey runtimeInstanceId) {
    this.store = Objects.requireNonNull(store, "store");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.runtimeInstanceId = Objects.requireNonNull(runtimeInstanceId, "runtimeInstanceId");
  }

  private static ByteKey newRuntimeInstanceId(SecureRandom random) {
    byte[] runtimeIdentity = new byte[16];
    Objects.requireNonNull(random, "random").nextBytes(runtimeIdentity);
    return ByteKey.copyOf(runtimeIdentity);
  }

  ByteKey runtimeInstanceId() {
    return runtimeInstanceId;
  }

  CompletionStage<Void> ensureAvailable(RequestScope requestScope, boolean forceRead) {
    if (closed.get() || runtimeLeaseFenced.get()
        || requestScope.isClosed() || requestScope.isDeadlineExceeded()) {
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    CompletableFuture<Void> inFlight = runtimeLeaseRefresh.get();
    if (inFlight != null) return inFlight.minimalCompletionStage();

    AuthSessionRuntimeLease known = runtimeLease.get();
    long now = clock.millis();
    if (!forceRead && runtimeLeaseAvailable.get() && known != null
        && known.state() == AuthSessionRuntimeLease.State.ACTIVE
        && known.leaseExpiresAtEpochMillis() > saturatingAdd(now,
            RUNTIME_LEASE_RENEW_AHEAD_MILLIS)) {
      return CompletableFuture.completedFuture(null);
    }

    CompletableFuture<Void> refresh = new CompletableFuture<>();
    if (!runtimeLeaseRefresh.compareAndSet(null, refresh)) {
      CompletableFuture<Void> raced = runtimeLeaseRefresh.get();
      return raced == null ? ensureAvailable(requestScope, forceRead)
          : raced.minimalCompletionStage();
    }
    if (closed.get() || runtimeLeaseFenced.get()) {
      runtimeLeaseRefresh.compareAndSet(refresh, null);
      refresh.completeExceptionally(dependencyUnavailable(null));
      return refresh.minimalCompletionStage();
    }

    startRefresh(requestScope, refresh);
    return refresh.minimalCompletionStage();
  }

  private void startRefresh(RequestScope requestScope, CompletableFuture<Void> refresh) {
    CompletionStage<Void> operation;
    try {
      operation = refreshRuntimeLease(requestScope, 0);
    } catch (RuntimeException failure) {
      operation = CompletableFuture.failedFuture(failure);
    }
    operation.whenComplete((ignored, failure) -> completeRefresh(refresh, failure));
  }

  private void completeRefresh(CompletableFuture<Void> refresh, Throwable failure) {
    Throwable cause = failure == null ? null : unwrap(failure);
    if (cause == null && !closed.get() && !runtimeLeaseFenced.get()) {
      runtimeLeaseAvailable.set(true);
    } else if (cause != null) {
      markRuntimeLeaseUnavailable();
    }
    runtimeLeaseRefresh.compareAndSet(refresh, null);
    if (cause == null) refresh.complete(null);
    else refresh.completeExceptionally(cause);
  }

  private CompletionStage<Void> refreshRuntimeLease(RequestScope requestScope, int attempt) {
    if (runtimeLeaseFenced.get()) {
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    if (runtimeLease.get() == null) return createInitialRuntimeLease(requestScope, attempt);
    return readAndRefreshRuntimeLease(requestScope, attempt);
  }

  private CompletionStage<Void> createInitialRuntimeLease(RequestScope requestScope, int attempt) {
    long now = clock.millis();
    if (now <= 0) return CompletableFuture.failedFuture(dependencyUnavailable(null));
    AuthSessionRuntimeLease initial = AuthSessionRuntimeLease.start(runtimeInstanceId,
        saturatingAdd(now, RUNTIME_LEASE_TTL_MILLIS));
    CompletionStage<Boolean> created;
    try {
      created = store.createRuntimeLeaseIfAbsent(initial, requestScope);
    } catch (RuntimeException failure) {
      created = CompletableFuture.failedFuture(failure);
    }
    return created.handle((inserted, failure) ->
        resolveInitialLeaseWrite(initial, requestScope, attempt, inserted, failure))
        .thenCompose(stage -> stage);
  }

  private CompletionStage<Void> resolveInitialLeaseWrite(AuthSessionRuntimeLease initial,
      RequestScope requestScope, int attempt, Boolean inserted, Throwable writeFailure) {
    if (writeFailure == null && Boolean.TRUE.equals(inserted)) {
      runtimeLease.set(initial);
      return CompletableFuture.completedFuture(null);
    }
    return confirmInitialLeaseWrite(requestScope, attempt, writeFailure);
  }

  private CompletionStage<Void> confirmInitialLeaseWrite(RequestScope requestScope, int attempt,
      Throwable writeFailure) {
    return readRuntimeLease(requestScope).handle((found, readFailure) -> {
      if (readFailure != null || found.isEmpty()) {
        return CompletableFuture.<Void>failedFuture(
            dependencyUnavailable(combineFailures(writeFailure, readFailure)));
      }
      return acceptRuntimeLease(found.orElseThrow(), requestScope, attempt);
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Void> readAndRefreshRuntimeLease(RequestScope requestScope, int attempt) {
    return readRuntimeLease(requestScope).thenCompose(found -> {
      if (found.isEmpty()) {
        markRuntimeFenced();
        return CompletableFuture.failedFuture(dependencyUnavailable(null));
      }
      return acceptRuntimeLease(found.orElseThrow(), requestScope, attempt);
    });
  }

  private CompletionStage<Void> acceptRuntimeLease(
      AuthSessionRuntimeLease current, RequestScope requestScope, int attempt) {
    if (!runtimeInstanceId.equals(current.runtimeInstanceId())) {
      markRuntimeFenced();
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    if (current.state() == AuthSessionRuntimeLease.State.FENCED) {
      runtimeLease.set(current);
      markRuntimeFenced();
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    AuthSessionRuntimeLease previous = runtimeLease.get();
    if (previous != null && (current.generation() < previous.generation()
        || current.generation() == previous.generation()
            && current.leaseExpiresAtEpochMillis() != previous.leaseExpiresAtEpochMillis()
        || current.generation() > previous.generation()
            && current.leaseExpiresAtEpochMillis() < previous.leaseExpiresAtEpochMillis())) {
      markRuntimeFenced();
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    runtimeLease.set(current);
    return refreshRuntimeLeaseFrom(current, requestScope, attempt);
  }

  private CompletionStage<Void> refreshRuntimeLeaseFrom(
      AuthSessionRuntimeLease observed, RequestScope requestScope, int attempt) {
    if (observed.state() == AuthSessionRuntimeLease.State.FENCED) {
      runtimeLease.set(observed);
      markRuntimeFenced();
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    long now = clock.millis();
    if (now <= 0) return CompletableFuture.failedFuture(dependencyUnavailable(null));
    if (observed.leaseExpiresAtEpochMillis() > saturatingAdd(
        now, RUNTIME_LEASE_RENEW_AHEAD_MILLIS)) {
      runtimeLease.set(observed);
      return CompletableFuture.completedFuture(null);
    }

    long renewedUntil = saturatingAdd(now, RUNTIME_LEASE_TTL_MILLIS);
    if (renewedUntil <= observed.leaseExpiresAtEpochMillis()) {
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    AuthSessionRuntimeLease renewed;
    try {
      renewed = observed.renewed(renewedUntil);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(dependencyUnavailable(failure));
    }
    return persistRenewedRuntimeLease(observed, renewed, requestScope, attempt);
  }

  private CompletionStage<Void> persistRenewedRuntimeLease(AuthSessionRuntimeLease observed,
      AuthSessionRuntimeLease renewed, RequestScope requestScope, int attempt) {
    CompletionStage<Boolean> changed;
    try {
      changed = store.compareAndSetRuntimeLease(observed, renewed, requestScope);
    } catch (RuntimeException failure) {
      changed = CompletableFuture.failedFuture(failure);
    }
    return changed.handle((updated, failure) ->
        resolveRenewalWrite(renewed, requestScope, attempt, updated, failure))
        .thenCompose(stage -> stage);
  }

  private CompletionStage<Void> resolveRenewalWrite(AuthSessionRuntimeLease renewed,
      RequestScope requestScope, int attempt, Boolean updated, Throwable writeFailure) {
    if (writeFailure == null && Boolean.TRUE.equals(updated)) {
      runtimeLease.set(renewed);
      return CompletableFuture.completedFuture(null);
    }
    if (attempt >= MAX_RUNTIME_LEASE_CAS_RETRIES) {
      return CompletableFuture.failedFuture(dependencyUnavailable(writeFailure));
    }
    return confirmRenewalWrite(requestScope, attempt + 1, writeFailure);
  }

  private CompletionStage<Void> confirmRenewalWrite(
      RequestScope requestScope, int attempt, Throwable writeFailure) {
    // A failed CAS response can still mean the renewal committed; confirm it with the store's strong read.
    return readRuntimeLease(requestScope).handle((found, readFailure) -> {
      if (readFailure != null || found.isEmpty()) {
        return CompletableFuture.<Void>failedFuture(
            dependencyUnavailable(combineFailures(writeFailure, readFailure)));
      }
      return acceptRuntimeLease(found.orElseThrow(), requestScope, attempt);
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Void> fenceRuntimeLease(RequestScope requestScope, int attempt) {
    return readRuntimeLease(requestScope).thenCompose(found ->
        fenceObservedRuntimeLease(found, requestScope, attempt));
  }

  private CompletionStage<Void> fenceObservedRuntimeLease(Optional<AuthSessionRuntimeLease> found,
      RequestScope requestScope, int attempt) {
    if (found.isEmpty()) {
      if (runtimeLease.get() == null) return CompletableFuture.completedFuture(null);
      markRuntimeFenced();
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    AuthSessionRuntimeLease current = found.orElseThrow();
    if (!runtimeInstanceId.equals(current.runtimeInstanceId())) {
      markRuntimeFenced();
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    if (current.state() == AuthSessionRuntimeLease.State.FENCED) {
      runtimeLease.set(current);
      markRuntimeFenced();
      return CompletableFuture.completedFuture(null);
    }
    AuthSessionRuntimeLease fenced;
    try {
      fenced = current.fenced();
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(dependencyUnavailable(failure));
    }
    return persistRuntimeFence(current, fenced, requestScope, attempt);
  }

  private CompletionStage<Void> persistRuntimeFence(AuthSessionRuntimeLease current,
      AuthSessionRuntimeLease fenced, RequestScope requestScope, int attempt) {
    CompletionStage<Boolean> changed;
    try {
      changed = store.compareAndSetRuntimeLease(current, fenced, requestScope);
    } catch (RuntimeException failure) {
      changed = CompletableFuture.failedFuture(failure);
    }
    return changed.handle((updated, failure) ->
        resolveFenceWrite(fenced, requestScope, attempt, updated, failure))
        .thenCompose(stage -> stage);
  }

  private CompletionStage<Void> resolveFenceWrite(AuthSessionRuntimeLease fenced,
      RequestScope requestScope, int attempt, Boolean updated, Throwable writeFailure) {
    if (writeFailure == null && Boolean.TRUE.equals(updated)) {
      runtimeLease.set(fenced);
      markRuntimeFenced();
      return CompletableFuture.completedFuture(null);
    }
    if (attempt >= MAX_RUNTIME_LEASE_CAS_RETRIES) {
      return CompletableFuture.failedFuture(dependencyUnavailable(writeFailure));
    }
    // Re-enter through a strong read: an unknown ACK must never let close assume the fence failed.
    return fenceRuntimeLease(requestScope, attempt + 1);
  }

  private CompletionStage<Optional<AuthSessionRuntimeLease>> readRuntimeLease(
      RequestScope requestScope) {
    try {
      return store.readRuntimeLease(runtimeInstanceId, requestScope);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(failure);
    }
  }

  private void markRuntimeLeaseUnavailable() {
    runtimeLeaseAvailable.set(false);
    cancelTrackedBorrowScopes();
  }

  private void markRuntimeFenced() {
    runtimeLeaseFenced.set(true);
    markRuntimeLeaseUnavailable();
  }

  private void cancelTrackedBorrowScopes() {
    activeBorrowScopes.values().forEach(scope -> scope.cancelAsync(RUNTIME_CLEANUP));
  }

  boolean isUsable() {
    return !closed.get() && !runtimeLeaseFenced.get() && runtimeLeaseAvailable.get();
  }

  void trackBorrowScope(ByteKey borrowId, RequestScope requestScope) {
    Objects.requireNonNull(borrowId, "borrowId");
    if (closed.get() || runtimeLeaseFenced.get() || !runtimeLeaseAvailable.get()
        || requestScope.isClosed() || requestScope.isDeadlineExceeded()) {
      requestScope.cancelAsync(RUNTIME_CLEANUP);
      throw dependencyUnavailable(null);
    }
    RequestScope previous = activeBorrowScopes.putIfAbsent(borrowId, requestScope);
    if (previous != null && previous != requestScope) {
      throw dependencyUnavailable(null);
    }
    if (closed.get() || runtimeLeaseFenced.get() || !runtimeLeaseAvailable.get()) {
      activeBorrowScopes.remove(borrowId, requestScope);
      requestScope.cancelAsync(RUNTIME_CLEANUP);
      throw dependencyUnavailable(null);
    }
  }

  void untrackBorrowScope(ByteKey borrowId) {
    if (borrowId != null) activeBorrowScopes.remove(borrowId);
  }

  @Override
  public synchronized void close() {
    if (closeComplete) return;
    closed.set(true);
    runtimeLeaseAvailable.set(false);
    cancelTrackedBorrowScopes();
    RequestScope cleanupScope = RequestScope.withTimeout(RUNTIME_LEASE_CLOSE_TIMEOUT);
    try {
      awaitRefreshBeforeFencing();
      fenceRuntimeLease(cleanupScope, 0).toCompletableFuture()
          .get(RUNTIME_LEASE_CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      closeComplete = true;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("authentication runtime lease fencing was interrupted", interrupted);
    } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
      throw new IllegalStateException("authentication runtime lease could not be durably fenced",
          unwrap(failure));
    } finally {
      cleanupScope.close();
    }
  }

  private void awaitRefreshBeforeFencing() throws InterruptedException {
    CompletableFuture<Void> refresh = runtimeLeaseRefresh.get();
    if (refresh == null) return;
    try {
      refresh.get(RUNTIME_LEASE_CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException ignored) {
      // Still try to persist the fence after an uncertain renewal result.
    }
  }

  private static Throwable unwrap(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null) {
      failure = failure.getCause();
    }
    return failure;
  }

  private static Throwable combineFailures(Throwable first, Throwable second) {
    Throwable primary = first == null ? null : unwrap(first);
    Throwable additional = second == null ? null : unwrap(second);
    if (primary == null) return additional;
    if (additional != null && additional != primary) primary.addSuppressed(additional);
    return primary;
  }

  private static AuthSessionException dependencyUnavailable(Throwable failure) {
    AuthSessionException unavailable = new AuthSessionException(
        AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
    if (failure != null && failure != unavailable) unavailable.addSuppressed(unwrap(failure));
    return unavailable;
  }

  private static long saturatingAdd(long value, long increment) {
    try {
      return Math.addExact(value, increment);
    } catch (ArithmeticException overflow) {
      return Long.MAX_VALUE;
    }
  }
}
