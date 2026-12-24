package io.etcdhbase.server.auth;

import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.connection.HBaseConnectionRouter;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.spi.identity.BackendIdentityProvider;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendIdentityBorrow;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.etcdhbase.spi.identity.BackendIdentityException.Reason;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Owns isolated authentication providers and reusable providers for matching session identities. */
public final class ProviderSessionIdentityManager implements SessionIdentityManager {
  private static final long NEGATIVE_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(1);
  private static final int MAX_NEGATIVE_CACHE_ENTRIES = 1024;
  private static final int MAX_CLEANUP_ATTEMPTS = 3;
  private static final long CLEANUP_RETRY_DELAY_MILLIS = 25;

  private final Object gate = new Object();
  private final Supplier<? extends BackendIdentityProvider> providerFactory;
  private final HBaseConnectionRouter connections;
  private final AuthenticationScope scope;
  private final String providerId;
  private final int maximumContainers;
  private final int maximumIdleActivations;
  // Release order is LRU because borrowing removes an entry before it becomes active.
  private final LinkedHashMap<ActivationKey, ActivationEntry> idle = new LinkedHashMap<>();
  private BackendIdentityProvider pressureVictim;
  private long opened;
  private long reused;
  private long evicted;
  private long retired;
  private final Set<BackendIdentityProvider> containers =
      Collections.newSetFromMap(new IdentityHashMap<>());
  private final Set<CompletableFuture<Void>> rejectedProviderDrains =
      Collections.newSetFromMap(new IdentityHashMap<>());
  private final Map<BackendIdentityProvider, CompletableFuture<Void>> closingProviders =
      new IdentityHashMap<>();
  private final Map<String, OwnedIdentity> unpublished = new java.util.HashMap<>();
  private final Map<String, OwnedIdentity> active = new java.util.HashMap<>();
  private final Map<ActivationKey, ActivationEntry> activations = new HashMap<>();
  private final LinkedHashMap<ActivationKey, NegativeActivation> negativeActivations =
      new LinkedHashMap<>(16, 0.75f, true);
  private final int maximumNegativeEntries;
  private boolean closed;

  public ProviderSessionIdentityManager(Supplier<? extends BackendIdentityProvider> providerFactory,
      HBaseConnectionRouter connections, AuthenticationScope scope, String providerId,
      int maximumContainers) {
    this(providerFactory, connections, scope, providerId, maximumContainers, 0);
  }

  public ProviderSessionIdentityManager(Supplier<? extends BackendIdentityProvider> providerFactory,
      HBaseConnectionRouter connections, AuthenticationScope scope, String providerId,
      int maximumContainers, int maximumIdleActivations) {
    this.providerFactory = Objects.requireNonNull(providerFactory, "providerFactory");
    this.connections = Objects.requireNonNull(connections, "connections");
    this.scope = Objects.requireNonNull(scope, "scope");
    if (providerId == null || !providerId.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalArgumentException("backend provider ID must be a configured identifier");
    }
    this.providerId = providerId;
    if (maximumContainers < 1 || maximumContainers > 100_000) {
      throw new IllegalArgumentException("session identity container limit is outside its range");
    }
    this.maximumContainers = maximumContainers;
    this.maximumNegativeEntries = Math.min(maximumContainers, MAX_NEGATIVE_CACHE_ENTRIES);
    if (maximumIdleActivations < 0 || maximumIdleActivations > maximumContainers) {
      throw new IllegalArgumentException("idle identity limit exceeds container capacity");
    }
    this.maximumIdleActivations = maximumIdleActivations;
  }

  /** Local session providers only. Counters exclude login probes and underlying socket reconnects. */
  public record ConnectionStats(long opened, long reused, long evicted, long retired, int idle) {}

  public ConnectionStats connectionStats() {
    synchronized (gate) {
      return new ConnectionStats(opened, reused, evicted, retired, idle.size());
    }
  }

  @Override
  public CompletionStage<AuthorizedBackendIdentity> authenticate(
      BackendCredentials credentials, AuthenticationScope requestedScope) {
    if (!scope.equals(requestedScope)) return rejected(Reason.INSUFFICIENT_PERMISSION);
    BackendIdentityProvider provider = acquireContainer();
    if (provider == null) return rejected(Reason.RESOURCE_LIMIT);
    CompletionStage<AuthorizedBackendIdentity> authentication;
    try {
      authentication = provider.authenticate(credentials, scope);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(provider, failure);
      if (failure instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(failure);
    }
    return authentication.handle((identity, failure) -> {
      if (failure != null) {
        Throwable cause = unwrap(failure);
        return closeAfterFailure(provider, cause)
            .thenCompose(ignored -> CompletableFuture.<AuthorizedBackendIdentity>failedFuture(cause));
      }
      BackendIdentityException rejection = null;
      synchronized (gate) {
        if (closed) rejection = new BackendIdentityException(Reason.CANCELLED);
        else if (identity != null && !identity.hasKnownCredentialGeneration()) {
          rejection = new BackendIdentityException(Reason.BACKEND_UNAVAILABLE);
        } else if (!validIdentity(identity)
            || unpublished.containsKey(identity.contextRef())
            || active.containsKey(identity.contextRef())) {
          rejection = new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION);
        } else {
          unpublished.put(identity.contextRef(), new OwnedIdentity(identity, provider));
          return CompletableFuture.completedFuture(identity);
        }
      }
      return this.<AuthorizedBackendIdentity>closeThenFail(provider, rejection);
    }).thenCompose(stage -> stage);
  }

  @Override
  public CompletionStage<Void> verifyRestorable(
      BackendCredentials credentials, AuthorizedBackendIdentity authenticatedIdentity) {
    Objects.requireNonNull(authenticatedIdentity, "authenticatedIdentity");
    BackendIdentityProvider provider = acquireContainer();
    if (provider == null) return rejected(Reason.RESOURCE_LIMIT);
    CompletionStage<AuthorizedBackendIdentity> authentication;
    try {
      authentication = provider.authenticate(credentials, scope);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(provider, failure);
      if (failure instanceof Error fatal) throw fatal;
      return CompletableFuture.failedFuture(failure);
    }
    return authentication.handle((restored, failure) -> {
      if (failure != null) return closeAfterFailure(provider, unwrap(failure))
          .thenCompose(ignored -> CompletableFuture.<Void>failedFuture(unwrap(failure)));
      if (restored == null) {
        return closeProviderWithRetry(provider).thenCompose(ignored ->
            CompletableFuture.<Void>failedFuture(
                new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION)));
      }
      CompletionStage<Void> cleanup = retireAndCloseWithRetry(new OwnedIdentity(restored, provider));
      if (sameAuthorization(authenticatedIdentity, restored)) return cleanup;
      return cleanup.thenCompose(ignored -> CompletableFuture.<Void>failedFuture(
          new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION)));
    }).thenCompose(stage -> stage);
  }

  @Override
  public CompletionStage<SessionIdentityLease> activate(
      AuthSession session, BackendCredentials credentials) {
    Objects.requireNonNull(session, "session");
    Objects.requireNonNull(credentials, "credentials");
    if (!session.providerId().equals(providerId) || !session.scope().equals(scope)) {
      return rejected(Reason.INSUFFICIENT_PERMISSION);
    }
    ActivationKey key = ActivationKey.from(session);
    ActivationEntry entry;
    BorrowRequest borrow;
    boolean startActivation;
    boolean triedEviction = false;
    while (true) {
      ActivationEntry victim;
      synchronized (gate) {
        if (closed) return rejected(Reason.CANCELLED);
        NegativeActivation negative = negativeActivationLocked(key, System.nanoTime());
        if (negative != null) return rejected(negative.reason());

        entry = activations.get(key);
        startActivation = entry == null;
        if (startActivation) {
          BackendIdentityProvider provider = acquireContainerLocked();
          if (provider != null) {
            entry = new ActivationEntry(key, provider);
            activations.put(key, entry);
          }
        } else if (entry.state != ActivationState.ACTIVE && entry.state != ActivationState.LOADING) {
          return rejected(Reason.RESOURCE_LIMIT);
        }
        if (entry != null) {
          idle.remove(key);
          entry.pendingBorrowers++;
          borrow = new BorrowRequest(entry);
          break;
        }
        if (triedEviction || (victim = selectPressureVictimLocked()) == null) {
          return rejected(Reason.RESOURCE_LIMIT);
        }
      }
      retireEntry(victim);
      triedEviction = true;
    }
    return awaitBorrow(entry, borrow, credentials, startActivation);
  }

  private CompletionStage<SessionIdentityLease> awaitBorrow(ActivationEntry entry,
      BorrowRequest borrow, BackendCredentials credentials, boolean startActivation) {
    entry.activation.whenComplete((owned, failure) ->
        completeBorrow(borrow, owned, failure));
    borrow.result.whenComplete((ignored, failure) -> {
      if (borrow.result.isCancelled()) cancelBorrow(borrow);
    });
    if (startActivation) startActivation(entry, credentials);
    return borrow.result;
  }

  @Override
  public CompletionStage<Void> discardUnpublished(AuthorizedBackendIdentity identity) {
    Objects.requireNonNull(identity, "identity");
    OwnedIdentity owned;
    synchronized (gate) {
      owned = unpublished.get(identity.contextRef());
      if (owned == null) return CompletableFuture.completedFuture(null);
      if (owned.identity() != identity) {
        return rejected(Reason.INSUFFICIENT_PERMISSION);
      }
    }
    return retireAndCloseWithRetry(owned).thenRun(() -> {
      synchronized (gate) {
        unpublished.remove(identity.contextRef(), owned);
      }
    });
  }

  /** Closes only containers owned by this session manager; the runtime owns its base provider. */
  @Override
  public void close() {
    ArrayList<BackendIdentityProvider> snapshot;
    ArrayList<OwnedIdentity> ownedIdentities;
    ArrayList<CompletableFuture<Void>> rejectedDrains;
    synchronized (gate) {
      closed = true;
      idle.clear();
      snapshot = new ArrayList<>(containers);
      ownedIdentities = new ArrayList<>(active.values());
      rejectedDrains = new ArrayList<>(rejectedProviderDrains);
    }
    Set<OwnedIdentity> unrouted = Collections.newSetFromMap(new IdentityHashMap<>());
    Throwable first = null;
    for (OwnedIdentity publishedIdentity : ownedIdentities) {
      try {
        connections.unregister(publishedIdentity.identity(), publishedIdentity.provider())
            .toCompletableFuture().join();
        unrouted.add(publishedIdentity);
      } catch (RuntimeException | Error failure) {
        first = appendFailure(first, unwrap(failure));
      }
    }
    for (BackendIdentityProvider provider : snapshot) {
      boolean providerClosed = false;
      try {
        closeProviderWithRetry(provider).toCompletableFuture().join();
        providerClosed = true;
      } catch (RuntimeException | Error failure) {
        first = appendFailure(first, unwrap(failure));
      }
      ArrayList<ActivationEntry> settledActivations = new ArrayList<>();
      synchronized (gate) {
        if (providerClosed) {
          active.values().removeIf(value -> value.provider() == provider
              && unrouted.contains(value));
          activations.values().removeIf(entry -> {
            if (entry.provider != provider) return false;
            entry.state = ActivationState.CLOSED;
            settledActivations.add(entry);
            return true;
          });
        } else {
          activations.values().stream().filter(entry -> entry.provider == provider)
              .forEach(entry -> {
                entry.state = ActivationState.CLOSE_FAILED;
                settledActivations.add(entry);
              });
        }
      }
      for (ActivationEntry entry : settledActivations) {
        entry.activation.completeExceptionally(new BackendIdentityException(Reason.CANCELLED));
      }
    }
    for (CompletableFuture<Void> rejected : rejectedDrains) {
      try { rejected.join(); }
      catch (RuntimeException | Error failure) { first = appendFailure(first, unwrap(failure)); }
    }
    if (first instanceof Error fatal) throw fatal;
    if (first instanceof RuntimeException failure) throw failure;
  }

  // Try one eviction outside the lock. If physical cleanup is still in progress,
  // admission fails fast instead of queuing credentials or exceeding the hard limit.
  private ActivationEntry selectPressureVictimLocked() {
    if (closed || pressureVictim != null || idle.isEmpty()) return null;
    ActivationEntry victim = evictOldestLocked();
    pressureVictim = victim.provider;
    return victim;
  }

  private ActivationEntry evictOldestLocked() {
    ActivationEntry victim = idle.pollFirstEntry().getValue();
    victim.state = ActivationState.RETIRING;
    evicted++;
    return victim;
  }

  private BackendIdentityProvider acquireContainer() {
    ActivationEntry victim;
    synchronized (gate) {
      BackendIdentityProvider provider = acquireContainerLocked();
      if (provider != null) return provider;
      victim = selectPressureVictimLocked();
      if (victim == null) return null;
    }
    retireEntry(victim);
    synchronized (gate) {
      return acquireContainerLocked();
    }
  }

  private BackendIdentityProvider acquireContainerLocked() {
    if (closed || containers.size() + rejectedProviderDrains.size() >= maximumContainers) return null;
    BackendIdentityProvider provider;
    try {
      provider = Objects.requireNonNull(providerFactory.get(), "identity provider factory result");
    } catch (RuntimeException failure) {
      if (failure instanceof RejectedProviderCleanup rejected) trackRejectedProvider(rejected);
      throw failure;
    }
    if (!(provider instanceof HBaseConnectionFactory)) {
      provider.close();
      throw new IllegalStateException("backend identity provider lacks HBase connection support");
    }
    containers.add(provider);
    return provider;
  }

  /** Called with gate held; retain a distinct slot until the rejected instance really drains. */
  private void trackRejectedProvider(RejectedProviderCleanup rejected) {
    var drain = new CompletableFuture<Void>();
    rejectedProviderDrains.add(drain);
    try {
      Objects.requireNonNull(rejected.cleanup(), "rejected provider cleanup")
          .whenComplete((ignored, failure) -> {
            if (failure == null) {
              synchronized (gate) { rejectedProviderDrains.remove(drain); }
              drain.complete(null);
            } else {
              drain.completeExceptionally(failure);
            }
          });
    } catch (RuntimeException | Error failure) {
      drain.completeExceptionally(failure);
    }
  }

  private void startActivation(ActivationEntry entry, BackendCredentials credentials) {
    BackendCredentials ownedCredentials;
    try {
      ownedCredentials = copyCredentials(credentials);
    } catch (RuntimeException failure) {
      failActivation(entry, failure);
      return;
    } catch (Error fatal) {
      failActivation(entry, fatal);
      throw fatal;
    }
    CompletionStage<AuthorizedBackendIdentity> authentication;
    try {
      authentication = Objects.requireNonNull(
          entry.provider.authenticate(ownedCredentials, scope), "identity activation stage");
    } catch (RuntimeException failure) {
      ownedCredentials.close();
      failActivation(entry, failure);
      return;
    } catch (Error fatal) {
      ownedCredentials.close();
      failActivation(entry, fatal);
      throw fatal;
    }
    authentication.whenComplete((identity, failure) -> {
      ownedCredentials.close();
      if (failure != null) failActivation(entry, unwrap(failure));
      else completeActivation(entry, identity);
    });
  }

  private static BackendCredentials copyCredentials(BackendCredentials credentials) {
    char[] secret = credentials.copySecret();
    try {
      return new BackendCredentials(credentials.principal(), secret);
    } finally {
      Arrays.fill(secret, '\0');
    }
  }

  private void completeActivation(ActivationEntry entry, AuthorizedBackendIdentity identity) {
    Throwable rejection = null;
    OwnedIdentity owned = null;
    boolean abandon = false;
    synchronized (gate) {
      if (entry.state != ActivationState.LOADING) return;
      if (closed) {
        rejection = new BackendIdentityException(Reason.CANCELLED);
      } else if (entry.pendingBorrowers == 0) {
        entry.state = ActivationState.RETIRING;
        abandon = true;
      } else if (identity != null && !identity.hasKnownCredentialGeneration()) {
        rejection = new BackendIdentityException(Reason.BACKEND_UNAVAILABLE);
      } else if (!validIdentity(identity)
          || active.containsKey(identity.contextRef())
          || unpublished.containsKey(identity.contextRef())) {
        rejection = new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION);
      } else {
        try {
          OwnedIdentity candidate = new OwnedIdentity(identity, entry.provider);
          entry.owned = candidate;
          connections.register(identity, entry.provider, (HBaseConnectionFactory) entry.provider);
          owned = candidate;
          active.put(identity.contextRef(), owned);
          entry.state = ActivationState.ACTIVE;
          opened++;
        } catch (RuntimeException | Error registrationFailure) {
          rejection = registrationFailure;
        }
      }
    }
    if (owned != null) {
      entry.activation.complete(owned);
      return;
    }
    if (rejection == null && abandon) {
      finishUnusedActivation(entry, identity, new BackendIdentityException(Reason.CANCELLED));
      return;
    }
    failActivation(entry, rejection == null
        ? new BackendIdentityException(Reason.BACKEND_UNAVAILABLE) : rejection);
  }

  private void finishUnusedActivation(ActivationEntry entry, AuthorizedBackendIdentity identity,
      Throwable failure) {
    CompletionStage<Void> cleanup = identity == null
        ? closeProviderWithRetry(entry.provider)
        : retireAndCloseWithRetry(new OwnedIdentity(identity, entry.provider));
    cleanup
        .whenComplete((ignored, closeFailure) -> {
      if (closeFailure != null) failure.addSuppressed(unwrap(closeFailure));
      synchronized (gate) {
        entry.state = closeFailure == null ? ActivationState.CLOSED : ActivationState.CLOSE_FAILED;
        if (closeFailure == null) activations.remove(entry.key, entry);
      }
      entry.activation.completeExceptionally(failure);
    });
  }

  private void failActivation(ActivationEntry entry, Throwable failure) {
    OwnedIdentity owned;
    synchronized (gate) {
      if (entry.state != ActivationState.LOADING) return;
      entry.state = ActivationState.RETIRING;
      owned = entry.owned;
    }
    CompletionStage<Void> cleanup = owned == null
        ? closeProviderWithRetry(entry.provider) : retireAndCloseWithRetry(owned);
    cleanup.whenComplete((ignored, closeFailure) -> {
      if (closeFailure != null && closeFailure != failure) {
        failure.addSuppressed(unwrap(closeFailure));
      }
      synchronized (gate) {
        entry.state = closeFailure == null ? ActivationState.CLOSED : ActivationState.CLOSE_FAILED;
        if (closeFailure == null) activations.remove(entry.key, entry);
        cacheNegativeActivationLocked(entry.key, failure, System.nanoTime());
      }
      entry.activation.completeExceptionally(failure);
    });
  }

  private void completeBorrow(BorrowRequest borrow, OwnedIdentity owned, Throwable loadFailure) {
    if (!borrow.pending.compareAndSet(true, false)) return;
    ActivationEntry entry = borrow.entry;
    Throwable failure = loadFailure == null ? null : unwrap(loadFailure);
    SessionIdentityLease lease = null;
    BackendIdentityBorrow providerBorrow = null;
    boolean retire = false;
    synchronized (gate) {
      entry.pendingBorrowers--;
      if (failure == null && entry.state == ActivationState.ACTIVE && !closed) {
        OwnedIdentity selected = owned;
        try {
          providerBorrow = Objects.requireNonNull(
              selected.provider().borrow(selected.identity()), "identity provider borrow");
          if (providerBorrow.identity() != selected.identity()) {
            failure = new BackendIdentityException(Reason.INSUFFICIENT_PERMISSION);
          }
        } catch (BackendIdentityException | RuntimeException borrowFailure) {
          failure = borrowFailure;
        }
        if (failure == null) {
          if (entry.borrowedBefore) reused++;
          entry.borrowedBefore = true;
          entry.borrowers++;
          BackendIdentityBorrow selectedBorrow = providerBorrow;
          lease = new SessionIdentityLease(selected.identity(),
              () -> releaseBorrow(entry, selected, selectedBorrow),
              () -> retireBorrowedIdentity(entry, selected),
              () -> verifyManagedAccess(entry, selected));
        }
      } else if (failure == null) {
        failure = new BackendIdentityException(Reason.CANCELLED);
      }
      if (entry.state == ActivationState.ACTIVE
          && entry.pendingBorrowers == 0 && entry.borrowers == 0) {
        entry.state = ActivationState.RETIRING;
        retire = true;
      }
    }
    if (lease == null) {
      if (providerBorrow != null) providerBorrow.release();
      borrow.result.completeExceptionally(Objects.requireNonNull(failure));
    }
    else verifyBorrow(borrow, owned, lease);
    if (retire) retireEntry(entry);
  }

  private void verifyBorrow(BorrowRequest borrow, OwnedIdentity owned, SessionIdentityLease lease) {
    borrow.result.whenComplete((ignored, failure) -> {
      if (borrow.result.isCancelled()) lease.release();
    });
    verifyManagedAccess(borrow.entry, owned).whenComplete((ignored, failure) -> {
      if (failure != null) {
        lease.release();
        borrow.result.completeExceptionally(unwrap(failure));
      } else if (!borrow.result.complete(lease)) {
        lease.release();
      }
    });
  }

  private CompletionStage<Void> verifyManagedAccess(ActivationEntry entry, OwnedIdentity owned) {
    CompletionStage<Void> verification;
    try {
      verification = Objects.requireNonNull(
          owned.provider().verifyCurrentAccess(owned.identity()), "backend access verification stage");
    } catch (RuntimeException failure) {
      verification = CompletableFuture.failedFuture(failure);
    }
    return verification.handle((ignored, verificationFailure) -> {
      Throwable failure = verificationFailure == null ? null : unwrap(verificationFailure);
      boolean retire = false;
      synchronized (gate) {
        if (failure == null && (closed || entry.state != ActivationState.ACTIVE)) {
          failure = new BackendIdentityException(Reason.CANCELLED);
        }
        if (failure != null && !(failure instanceof BackendIdentityException backend
            && backend.reason() == Reason.RESOURCE_LIMIT) && entry.state == ActivationState.ACTIVE) {
          idle.remove(entry.key, entry);
          entry.state = ActivationState.RETIRING;
          retire = true;
        }
      }
      // An in-use borrow can keep retirement pending until after the caller receives this failure.
      if (retire) retireEntry(entry);
      if (failure != null) throw new CompletionException(failure);
      return null;
    });
  }

  private void cancelBorrow(BorrowRequest borrow) {
    if (!borrow.pending.compareAndSet(true, false)) return;
    ActivationEntry entry = borrow.entry;
    boolean retire = false;
    synchronized (gate) {
      entry.pendingBorrowers--;
      if (entry.state == ActivationState.ACTIVE
          && entry.pendingBorrowers == 0 && entry.borrowers == 0) {
        entry.state = ActivationState.RETIRING;
        retire = true;
      }
    }
    if (retire) retireEntry(entry);
  }

  private CompletionStage<Void> releaseBorrow(ActivationEntry entry, OwnedIdentity owned,
      BackendIdentityBorrow providerBorrow) {
    CompletionStage<Void> providerRelease;
    try {
      providerRelease = Objects.requireNonNull(providerBorrow.release(), "identity borrow release");
    } catch (RuntimeException | Error failure) {
      return CompletableFuture.failedFuture(failure);
    }
    return providerRelease.thenCompose(ignored -> releaseManagedBorrow(entry, owned));
  }

  private CompletionStage<Void> retireBorrowedIdentity(ActivationEntry entry, OwnedIdentity owned) {
    synchronized (gate) {
      if (entry.owned != owned) return rejected(Reason.INSUFFICIENT_PERMISSION);
      if (entry.state == ActivationState.CLOSED) return CompletableFuture.completedFuture(null);
      if (entry.state == ActivationState.ACTIVE) {
        idle.remove(entry.key, entry);
        entry.state = ActivationState.RETIRING;
      }
      if (entry.state != ActivationState.RETIRING && entry.state != ActivationState.CLOSE_FAILED) {
        return rejected(Reason.CANCELLED);
      }
    }
    return retireEntry(entry);
  }

  private CompletionStage<Void> releaseManagedBorrow(ActivationEntry entry, OwnedIdentity owned) {
    ActivationEntry retire = null;
    synchronized (gate) {
      if (entry.state == ActivationState.CLOSED) return CompletableFuture.completedFuture(null);
      if (entry.owned != owned || entry.borrowers <= 0) {
        return CompletableFuture.failedFuture(new BackendIdentityException(Reason.CANCELLED));
      }
      entry.borrowers--;
      if (entry.state == ActivationState.ACTIVE
          && entry.pendingBorrowers == 0 && entry.borrowers == 0) {
        if (!closed && maximumIdleActivations > 0) {
          idle.put(entry.key, entry);
          if (idle.size() > maximumIdleActivations) retire = evictOldestLocked();
        } else {
          entry.state = ActivationState.RETIRING;
          retire = entry;
        }
      } else if (closed && entry.state == ActivationState.CLOSE_FAILED
          && entry.pendingBorrowers == 0 && entry.borrowers == 0) {
        entry.state = ActivationState.RETIRING;
        retire = entry;
      }
    }
    if (retire == null) return CompletableFuture.completedFuture(null);
    CompletionStage<Void> cleanup = retireEntry(retire);
    // A previous idle identity's cleanup does not belong to this caller.
    return retire == entry ? cleanup : CompletableFuture.completedFuture(null);
  }

  private CompletionStage<Void> retireEntry(ActivationEntry entry) {
    OwnedIdentity owned = entry.owned;
    if (owned == null) return CompletableFuture.completedFuture(null);
    CompletableFuture<Void> retirement;
    synchronized (gate) {
      idle.remove(entry.key, entry);
      if (entry.retirement != null) return entry.retirement.minimalCompletionStage();
      retirement = new CompletableFuture<>();
      entry.retirement = retirement;
    }
    retireAndCloseWithRetry(owned).whenComplete((ignored, failure) -> {
      Throwable cause = failure == null ? null : unwrap(failure);
      synchronized (gate) {
        if (cause == null) {
          retired++;
          active.remove(owned.identity().contextRef(), owned);
          activations.remove(entry.key, entry);
          entry.state = ActivationState.CLOSED;
        } else {
          entry.state = ActivationState.CLOSE_FAILED;
          if (pressureVictim == entry.provider) pressureVictim = null;
        }
      }
      if (cause == null) retirement.complete(null);
      else retirement.completeExceptionally(cause);
    });
    return retirement.minimalCompletionStage();
  }

  private NegativeActivation negativeActivationLocked(ActivationKey key, long nowNanos) {
    NegativeActivation negative = negativeActivations.get(key);
    if (negative == null) return null;
    if (nowNanos - negative.expiresAtNanos() >= 0) {
      negativeActivations.remove(key);
      return null;
    }
    return negative;
  }

  private void cacheNegativeActivationLocked(
      ActivationKey key, Throwable failure, long nowNanos) {
    Throwable cause = unwrap(failure);
    if (!(cause instanceof BackendIdentityException backendFailure)
        || (backendFailure.reason() != Reason.INVALID_CREDENTIALS
            && backendFailure.reason() != Reason.INSUFFICIENT_PERMISSION)) return;
    negativeActivations.put(key,
        new NegativeActivation(backendFailure.reason(), nowNanos + NEGATIVE_CACHE_TTL_NANOS));
    while (negativeActivations.size() > maximumNegativeEntries) {
      ActivationKey eldest = negativeActivations.keySet().iterator().next();
      negativeActivations.remove(eldest);
    }
  }

  private CompletionStage<Void> closeProvider(BackendIdentityProvider provider) {
    CompletableFuture<Void> closing;
    try {
      synchronized (gate) {
        if (!containers.contains(provider)) return CompletableFuture.completedFuture(null);
        CompletableFuture<Void> existing = closingProviders.get(provider);
        if (existing != null) return existing.minimalCompletionStage();
        closing = new CompletableFuture<>();
        closingProviders.put(provider, closing);
      }
    } catch (RuntimeException | Error failure) {
      return CompletableFuture.failedFuture(failure);
    }
    try {
      provider.close();
    } catch (RuntimeException | Error failure) {
      finishProviderClose(provider, closing, failure);
      return closing.minimalCompletionStage();
    }
    if (provider instanceof HBaseBackendIdentityProvider hbaseProvider) {
      return closeHBaseProvider(provider, hbaseProvider, closing);
    }
    return closeGenericProvider(provider, closing);
  }

  private CompletionStage<Void> closeHBaseProvider(BackendIdentityProvider provider,
      HBaseBackendIdentityProvider hbaseProvider, CompletableFuture<Void> closing) {
    try {
      if (!hbaseProvider.isFullyDrained()) {
        throw new IllegalStateException("identity provider cleanup remains outstanding");
      }
      hbaseProvider.accessChecksDrained().whenComplete((ignored, failure) -> {
        if (failure == null) releaseProviderReservation(provider);
      });
    } catch (RuntimeException | Error failure) {
      finishProviderClose(provider, closing, failure);
      return closing.minimalCompletionStage();
    }
    finishProviderClose(provider, closing, null);
    return closing.minimalCompletionStage();
  }

  private CompletionStage<Void> closeGenericProvider(BackendIdentityProvider provider,
      CompletableFuture<Void> closing) {
    CompletionStage<Void> providerDrain;
    try {
      providerDrain = Objects.requireNonNull(provider.drained(), "provider drain stage");
      providerDrain.whenComplete((ignored, failure) -> {
        Throwable cause = failure == null ? null : unwrap(failure);
        if (cause == null) releaseProviderReservation(provider);
        finishProviderClose(provider, closing, cause);
      });
    } catch (RuntimeException | Error failure) {
      finishProviderClose(provider, closing, failure);
    }
    return closing.minimalCompletionStage();
  }

  private void finishProviderClose(BackendIdentityProvider provider,
      CompletableFuture<Void> closing, Throwable failure) {
    if (failure == null) closing.complete(null);
    else closing.completeExceptionally(failure);
    synchronized (gate) {
      closingProviders.remove(provider, closing);
    }
  }

  private void releaseProviderReservation(BackendIdentityProvider provider) {
    synchronized (gate) {
      containers.remove(provider);
      if (pressureVictim == provider) pressureVictim = null;
      unpublished.values().removeIf(value -> value.provider() == provider);
    }
  }

  private CompletionStage<Void> retireAndCloseWithRetry(OwnedIdentity owned) {
    return retryCleanup(() -> connections.unregister(owned.identity(), owned.provider())
        .thenCompose(ignored -> owned.provider().retire(owned.identity()))
        .thenCompose(ignored -> closeProvider(owned.provider())), 1);
  }

  private CompletionStage<Void> closeProviderWithRetry(BackendIdentityProvider provider) {
    return retryCleanup(() -> closeProvider(provider), 1);
  }

  private CompletionStage<Void> retryCleanup(
      Supplier<? extends CompletionStage<Void>> cleanup, int attempt) {
    CompletableFuture<Void> result = new CompletableFuture<>();
    CompletionStage<Void> stage;
    try {
      stage = Objects.requireNonNull(cleanup.get(), "identity cleanup stage");
    } catch (RuntimeException | Error failure) {
      stage = CompletableFuture.failedFuture(failure);
    }
    stage.whenComplete((ignored, failure) -> {
      if (failure == null) {
        result.complete(null);
        return;
      }
      Throwable cause = unwrap(failure);
      if (attempt >= MAX_CLEANUP_ATTEMPTS || cause instanceof Error) {
        result.completeExceptionally(cause);
        return;
      }
      CompletableFuture.delayedExecutor(
          CLEANUP_RETRY_DELAY_MILLIS * attempt, TimeUnit.MILLISECONDS).execute(() ->
              retryCleanup(cleanup, attempt + 1).whenComplete((retried, retryFailure) -> {
                if (retryFailure == null) result.complete(null);
                else result.completeExceptionally(unwrap(retryFailure));
              }));
    });
    return result.minimalCompletionStage();
  }

  private CompletionStage<Void> closeAfterFailure(
      BackendIdentityProvider provider, Throwable failure) {
    return closeProviderWithRetry(provider).handle((ignored, closeFailure) -> {
      if (closeFailure != null && closeFailure != failure) failure.addSuppressed(unwrap(closeFailure));
      return null;
    });
  }

  private <T> CompletionStage<T> closeThenFail(
      BackendIdentityProvider provider, BackendIdentityException failure) {
    CompletionStage<Void> cleanup = closeProviderWithRetry(provider).handle((ignored, closeFailure) -> {
      if (closeFailure != null) failure.addSuppressed(unwrap(closeFailure));
      return null;
    });
    return cleanup.thenCompose(ignored -> CompletableFuture.<T>failedFuture(failure));
  }

  private static Throwable appendFailure(Throwable first, Throwable failure) {
    if (first == null) return failure;
    if (first != failure) first.addSuppressed(failure);
    return first;
  }

  private static boolean sameAuthorization(AuthorizedBackendIdentity expected,
      AuthorizedBackendIdentity actual) {
    return expected.hasKnownCredentialGeneration() && actual.hasKnownCredentialGeneration()
        && expected.providerId().equals(actual.providerId())
        && expected.subject().equals(actual.subject())
        && expected.scope().equals(actual.scope())
        && expected.allowedTableGroupIds().equals(actual.allowedTableGroupIds())
        && expected.credentialGeneration() == actual.credentialGeneration();
  }

  private boolean validIdentity(AuthorizedBackendIdentity identity) {
    return identity != null && identity.hasKnownCredentialGeneration()
        && identity.providerId().equals(providerId)
        && identity.scope().equals(scope)
        && identity.allowedTableGroupIds().contains(scope.tableGroupId());
  }

  private static Throwable unwrap(Throwable failure) {
    while ((failure instanceof CompletionException)
        && failure.getCause() != null) failure = failure.getCause();
    return failure;
  }

  private static <T> CompletableFuture<T> rejected(Reason reason) {
    return CompletableFuture.failedFuture(new BackendIdentityException(reason));
  }

  private record ActivationKey(String trustDomain, String providerId, AuthenticationScope scope,
      ByteKey datasetDigest, ByteKey subjectDigest, long credentialGeneration,
      long authorizationGeneration) {
    private static ActivationKey from(AuthSession session) {
      return new ActivationKey(session.trustDomain(), session.providerId(), session.scope(),
          session.datasetDigest(), session.subjectDigest(), session.credentialGeneration(),
          session.authorizationGeneration());
    }
  }

  private static final class ActivationEntry {
    private final ActivationKey key;
    private final BackendIdentityProvider provider;
    private final CompletableFuture<OwnedIdentity> activation = new CompletableFuture<>();
    private ActivationState state = ActivationState.LOADING;
    private int pendingBorrowers;
    private int borrowers;
    private OwnedIdentity owned;
    private boolean borrowedBefore;
    private CompletableFuture<Void> retirement;

    private ActivationEntry(ActivationKey key, BackendIdentityProvider provider) {
      this.key = key;
      this.provider = provider;
    }
  }

  private static final class BorrowRequest {
    private final ActivationEntry entry;
    private final CompletableFuture<SessionIdentityLease> result = new CompletableFuture<>();
    private final AtomicBoolean pending = new AtomicBoolean(true);

    private BorrowRequest(ActivationEntry entry) {
      this.entry = entry;
    }
  }

  private record NegativeActivation(Reason reason, long expiresAtNanos) {}

  private enum ActivationState {
    LOADING,
    ACTIVE,
    RETIRING,
    CLOSE_FAILED,
    CLOSED
  }

  private record OwnedIdentity(
      AuthorizedBackendIdentity identity, BackendIdentityProvider provider) {}

}
