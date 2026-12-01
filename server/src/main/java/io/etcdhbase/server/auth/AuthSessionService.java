package io.etcdhbase.server.auth;

import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.AuthSessionBorrow;
import io.etcdhbase.core.auth.AuthConfigurationRecord;
import io.etcdhbase.core.auth.AuthConfigurationStore;
import io.etcdhbase.core.auth.AuthDeploymentRegistryStore;
import io.etcdhbase.core.auth.AuthConfigurationUpdateExecutor;
import io.etcdhbase.core.auth.AuthorizationRevocationExecutor;
import io.etcdhbase.core.auth.RegistryAuthConfigurationStore;
import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.auth.AuthSessionRuntimeLease;
import io.etcdhbase.core.auth.AuthSessionStore;
import io.etcdhbase.core.auth.AuthSlot;
import io.etcdhbase.core.auth.AuthToken;
import io.etcdhbase.core.auth.CredentialEnvelope;
import io.etcdhbase.core.auth.CredentialEnvelopeContext;
import io.etcdhbase.core.auth.CredentialEnvelopeProtector;
import io.etcdhbase.core.auth.SubjectAuthority;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** Persistent Authenticate/session service; the returned token is never written to auth-control. */
public final class AuthSessionService implements AutoCloseable {
  public static final int MAX_SESSION_SLOTS = 1024;
  public static final int MAX_PRINCIPAL_CODE_POINTS = 256;
  public static final int MAX_SECRET_CHARACTERS = CredentialMaterialCodec.MAX_SECRET_CHARS;
  private static final int MAX_TOKEN_COLLISIONS = 4;
  private static final int SESSION_ID_BYTES = 16;
  private static final int OPERATION_ID_BYTES = 16;
  private static final int MAX_RUNTIME_LEASE_CAS_RETRIES = 3;
  private static final long RUNTIME_LEASE_TTL_MILLIS = Duration.ofMinutes(2).toMillis();
  private static final long RUNTIME_LEASE_RENEW_AHEAD_MILLIS = Duration.ofSeconds(30).toMillis();
  private static final Duration RUNTIME_LEASE_CLOSE_TIMEOUT = Duration.ofSeconds(10);
  private static final Executor RUNTIME_CLEANUP = task ->
      Thread.ofVirtual().name("auth-session-runtime-cleanup").start(task);

  private final AuthSessionStore store;
  private final AuthSessionGarbageCollector sessionGarbageCollector;
  private final CredentialEnvelopeProtector protector;
  private final SessionIdentityManager identities;
  private final String trustDomain;
  private final String providerId;
  private final String backendIdentityDomain;
  private final AuthenticationScope scope;
  private final ByteKey datasetDigest;
  private final Duration sessionTtl;
  private final int sessionSlots;
  private final Clock clock;
  private final SecureRandom random;
  private final AuthConfigurationStore configurationStore;
  private final ByteKey configurationDigest;
  private final DeploymentRevocationCoordinator deploymentCoordinator;
  private final DeploymentAuthorizationAdmission deploymentAdmission;
  private final ByteKey runtimeInstanceId;
  private final AtomicReference<AuthSessionRuntimeLease> runtimeLease = new AtomicReference<>();
  private final AtomicReference<CompletableFuture<Void>> runtimeLeaseRefresh = new AtomicReference<>();
  private final AtomicBoolean runtimeLeaseAvailable = new AtomicBoolean();
  private final AtomicBoolean runtimeLeaseFenced = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final ConcurrentHashMap<ByteKey, RequestScope> activeBorrowScopes = new ConcurrentHashMap<>();
  private volatile boolean closeComplete;

  /** Creates an all-target worker backed by the pre-provisioned deployment registry. */
  public AuthSessionService(AuthSessionStore store, CredentialEnvelopeProtector protector,
      SessionIdentityManager identities, String trustDomain, String providerId,
      AuthenticationScope scope, ByteKey datasetDigest, Duration sessionTtl, int sessionSlots,
      Clock clock, SecureRandom random, AuthDeploymentRegistryStore registry,
      AuthorizationRevocationExecutor.Barriers barriers, String backendIdentityDomain,
      ByteKey configurationDigest) {
    this(store, protector, identities, trustDomain, providerId, scope, datasetDigest, sessionTtl,
        sessionSlots, clock, random, registry, backendIdentityDomain, configurationDigest,
        new DeploymentRevocationCoordinator(registry, store, barriers, trustDomain,
            backendIdentityDomain, datasetDigest, configurationDigest, random));
  }

  /** Creates a worker that recovers only its own group's authorization and configuration fences. */
  public AuthSessionService(AuthSessionStore store, CredentialEnvelopeProtector protector,
      SessionIdentityManager identities, String trustDomain, String providerId,
      AuthenticationScope scope, ByteKey datasetDigest, Duration sessionTtl, int sessionSlots,
      Clock clock, SecureRandom random, AuthDeploymentRegistryStore registry,
      AuthorizationRevocationExecutor.Barriers barriers, String backendIdentityDomain,
      ByteKey configurationDigest, Set<String> availableGroups,
      AuthConfigurationUpdateExecutor.Barriers configurationBarriers) {
    this(store, protector, identities, trustDomain, providerId, scope, datasetDigest, sessionTtl,
        sessionSlots, clock, random, registry, backendIdentityDomain, configurationDigest,
        new DeploymentRevocationCoordinator(registry, store, barriers, trustDomain,
            backendIdentityDomain, datasetDigest, configurationDigest, random,
            Set.copyOf(Objects.requireNonNull(availableGroups, "availableGroups")),
            Objects.requireNonNull(configurationBarriers, "configurationBarriers")));
    if (!availableGroups.equals(Set.of(scope.tableGroupId()))) {
      throw new IllegalArgumentException("recovery worker must be bound to its own table group");
    }
  }

  private AuthSessionService(AuthSessionStore store, CredentialEnvelopeProtector protector,
      SessionIdentityManager identities, String trustDomain, String providerId,
      AuthenticationScope scope, ByteKey datasetDigest, Duration sessionTtl, int sessionSlots,
      Clock clock, SecureRandom random, AuthDeploymentRegistryStore registry,
      String backendIdentityDomain, ByteKey configurationDigest,
      DeploymentRevocationCoordinator deploymentCoordinator) {
    this.store = Objects.requireNonNull(store, "store");
    this.protector = Objects.requireNonNull(protector, "protector");
    this.identities = Objects.requireNonNull(identities, "identities");
    this.trustDomain = requireId(trustDomain, "trustDomain");
    this.providerId = requireId(providerId, "providerId");
    this.backendIdentityDomain = requireId(backendIdentityDomain, "backendIdentityDomain");
    this.scope = Objects.requireNonNull(scope, "scope");
    this.datasetDigest = requireDigest(datasetDigest, "datasetDigest");
    this.sessionTtl = Objects.requireNonNull(sessionTtl, "sessionTtl");
    if (sessionTtl.compareTo(Duration.ofSeconds(1)) < 0
        || sessionTtl.compareTo(Duration.ofDays(30)) > 0
        || sessionSlots < 1 || sessionSlots > MAX_SESSION_SLOTS) {
      throw new IllegalArgumentException("authentication session limits are outside their range");
    }
    this.sessionSlots = sessionSlots;
    this.clock = Objects.requireNonNull(clock, "clock");
    this.random = Objects.requireNonNull(random, "random");
    this.sessionGarbageCollector = new AuthSessionGarbageCollector(store, this.clock);
    byte[] runtimeIdentity = new byte[16];
    this.random.nextBytes(runtimeIdentity);
    this.runtimeInstanceId = ByteKey.copyOf(runtimeIdentity);
    this.configurationStore = new RegistryAuthConfigurationStore(registry);
    this.configurationDigest = requireDigest(configurationDigest, "configurationDigest");
    this.deploymentCoordinator = Objects.requireNonNull(deploymentCoordinator, "deploymentCoordinator");
    this.deploymentAdmission = new DeploymentAuthorizationAdmission(registry, trustDomain, providerId,
        this.backendIdentityDomain, scope, datasetDigest,
        this.configurationDigest);
  }

  private CompletionStage<Void> ensureRuntimeLease(RequestScope requestScope, boolean forceRead) {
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
      return raced == null ? ensureRuntimeLease(requestScope, forceRead)
          : raced.minimalCompletionStage();
    }
    if (closed.get() || runtimeLeaseFenced.get()) {
      runtimeLeaseRefresh.compareAndSet(refresh, null);
      refresh.completeExceptionally(dependencyUnavailable(null));
      return refresh.minimalCompletionStage();
    }

    CompletionStage<Void> operation;
    try {
      operation = refreshRuntimeLease(requestScope, 0);
    } catch (RuntimeException failure) {
      operation = CompletableFuture.failedFuture(failure);
    }
    operation.whenComplete((ignored, failure) -> {
      Throwable cause = failure == null ? null : unwrap(failure);
      if (cause == null && !closed.get() && !runtimeLeaseFenced.get()) {
        runtimeLeaseAvailable.set(true);
      } else if (cause != null) {
        markRuntimeLeaseUnavailable();
      }
      runtimeLeaseRefresh.compareAndSet(refresh, null);
      if (cause == null) refresh.complete(null);
      else refresh.completeExceptionally(cause);
    });
    return refresh.minimalCompletionStage();
  }

  private CompletionStage<Void> refreshRuntimeLease(RequestScope requestScope, int attempt) {
    if (runtimeLeaseFenced.get()) {
      return CompletableFuture.failedFuture(dependencyUnavailable(null));
    }
    AuthSessionRuntimeLease known = runtimeLease.get();
    if (known == null) {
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
      return created.handle((inserted, failure) -> {
        if (failure == null && Boolean.TRUE.equals(inserted)) {
          runtimeLease.set(initial);
          return CompletableFuture.<Void>completedFuture(null);
        }
        return store.readRuntimeLease(runtimeInstanceId, requestScope).handle((found, readFailure) -> {
          if (readFailure != null || found.isEmpty()) {
            return CompletableFuture.<Void>failedFuture(
                dependencyUnavailable(combineFailures(failure, readFailure)));
          }
          return acceptRuntimeLease(found.orElseThrow(), requestScope, attempt);
        }).thenCompose(Function.identity());
      }).thenCompose(Function.identity());
    }

    CompletionStage<Optional<AuthSessionRuntimeLease>> read;
    try {
      read = store.readRuntimeLease(runtimeInstanceId, requestScope);
    } catch (RuntimeException failure) {
      read = CompletableFuture.failedFuture(failure);
    }
    return read.thenCompose(found -> {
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
    CompletionStage<Boolean> changed;
    try {
      changed = store.compareAndSetRuntimeLease(observed, renewed, requestScope);
    } catch (RuntimeException failure) {
      changed = CompletableFuture.failedFuture(failure);
    }
    return changed.handle((updated, writeFailure) -> {
      if (writeFailure == null && Boolean.TRUE.equals(updated)) {
        runtimeLease.set(renewed);
        return CompletableFuture.<Void>completedFuture(null);
      }
      if (attempt >= MAX_RUNTIME_LEASE_CAS_RETRIES) {
        return CompletableFuture.<Void>failedFuture(dependencyUnavailable(writeFailure));
      }
      return store.readRuntimeLease(runtimeInstanceId, requestScope).handle((found, readFailure) -> {
        if (readFailure != null || found.isEmpty()) {
          return CompletableFuture.<Void>failedFuture(
              dependencyUnavailable(combineFailures(writeFailure, readFailure)));
        }
        return acceptRuntimeLease(found.orElseThrow(), requestScope, attempt + 1);
      }).thenCompose(Function.identity());
    }).thenCompose(Function.identity());
  }

  private CompletionStage<Void> fenceRuntimeLease(RequestScope requestScope, int attempt) {
    CompletionStage<Optional<AuthSessionRuntimeLease>> read;
    try {
      read = store.readRuntimeLease(runtimeInstanceId, requestScope);
    } catch (RuntimeException failure) {
      read = CompletableFuture.failedFuture(failure);
    }
    return read.thenCompose(found -> {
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
      CompletionStage<Boolean> changed;
      try {
        changed = store.compareAndSetRuntimeLease(current, fenced, requestScope);
      } catch (RuntimeException failure) {
        changed = CompletableFuture.failedFuture(failure);
      }
      return changed.handle((updated, failure) -> {
        if (failure == null && Boolean.TRUE.equals(updated)) {
          runtimeLease.set(fenced);
          markRuntimeFenced();
          return CompletableFuture.<Void>completedFuture(null);
        }
        if (attempt >= MAX_RUNTIME_LEASE_CAS_RETRIES) {
          return CompletableFuture.<Void>failedFuture(dependencyUnavailable(failure));
        }
        return fenceRuntimeLease(requestScope, attempt + 1);
      }).thenCompose(Function.identity());
    });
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

  public boolean runtimeLeaseUsable() {
    return !closed.get() && !runtimeLeaseFenced.get() && runtimeLeaseAvailable.get();
  }

  @Override
  public synchronized void close() {
    if (closeComplete) return;
    closed.set(true);
    runtimeLeaseAvailable.set(false);
    cancelTrackedBorrowScopes();
    RequestScope cleanupScope = RequestScope.withTimeout(RUNTIME_LEASE_CLOSE_TIMEOUT);
    try {
      CompletableFuture<Void> refresh = runtimeLeaseRefresh.get();
      if (refresh != null) {
        try {
          refresh.get(RUNTIME_LEASE_CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException ignored) {
          // Still try to persist the fence after an uncertain renewal result.
        }
      }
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

  /** Advances deployment recovery and one bounded session-retirement page for this group. */
  public CompletionStage<Void> resumePendingDeploymentRevocation(RequestScope requestScope) {
    Objects.requireNonNull(requestScope, "requestScope");
    return ensureRuntimeLease(requestScope, true).thenCompose(ignored -> {
      CompletionStage<Void> deploymentRecovery;
      try {
        deploymentRecovery = Objects.requireNonNull(
            deploymentCoordinator.resumePending(providerId, scope, requestScope),
            "deployment recovery stage");
      } catch (RuntimeException failure) {
        deploymentRecovery = CompletableFuture.failedFuture(failure);
      }
      return deploymentRecovery.handle((unused, failure) -> failure)
          .thenCompose(deploymentFailure -> sessionGarbageCollector.runOnePage(requestScope)
              .handle((unused, gcFailure) -> {
                Throwable combined = combineFailures(deploymentFailure, gcFailure);
                if (combined != null) throw new CompletionException(combined);
                return null;
              }));
    }).thenCompose(ignored -> ensureRuntimeLease(requestScope, true));
  }

  /** Reads the exact persisted bridge configuration; absence or a stale runtime is unavailable. */
  public CompletionStage<AuthConfigurationRecord> readAuthConfiguration(RequestScope requestScope) {
    Objects.requireNonNull(requestScope, "requestScope");
    return configurationStore.readConfiguration(scope.tableGroupId(), requestScope).thenApply(found -> {
      AuthConfigurationRecord record = found.orElseThrow(() -> new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
      if (!record.trustDomain().equals(trustDomain) || !record.tableGroupId().equals(scope.tableGroupId())
          || !record.configurationDigest().equals(configurationDigest)) {
        throw new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
      }
      return record;
    });
  }

  /** Reserves persistent capacity before performing any backend authentication work. */
  public CompletionStage<IssuedToken> authenticate(
      BackendCredentials credentials, RequestScope requestScope) {
    Objects.requireNonNull(credentials, "credentials");
    Objects.requireNonNull(requestScope, "requestScope");
    try {
      validateCredentials(credentials);
    } catch (RuntimeException invalid) {
      return CompletableFuture.failedFuture(invalid);
    }
    return ensureRuntimeLease(requestScope, true)
        .thenCompose(ignored -> reserveSlot(requestScope).thenCompose(reservation ->
            authenticateReserved(credentials, requestScope, reservation)))
        .thenCompose(issued -> ensureRuntimeLease(requestScope, true)
            .handle((ignored, failure) -> {
              if (failure == null) return CompletableFuture.completedFuture(issued);
              AuthSessionException unavailable = dependencyUnavailable(unwrap(failure));
              return discardUndelivered(issued).handle((unused, cleanupFailure) -> {
                if (cleanupFailure != null) unavailable.addSuppressed(unwrap(cleanupFailure));
                return CompletableFuture.<IssuedToken>failedFuture(unavailable);
              }).thenCompose(Function.identity());
            }).thenCompose(Function.identity()));
  }

  /**
   * Retires a successfully created session whose token was not handed to the RPC response.
   * The exact session and slot generation are carried privately by the issued token; a stale
   * cleanup therefore cannot release a later login that reused the slot.
   */
  public CompletionStage<Void> discardUndelivered(IssuedToken issued) {
    Objects.requireNonNull(issued, "issued");
    if (issued.owner != this) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "issued token belongs to another authentication service"));
    }
    RequestScope cleanupScope = RequestScope.withTimeout(Duration.ofSeconds(10));
    CompletionStage<Void> cleanup;
    try {
      cleanup = cleanupUndelivered(issued.session, new Reservation(issued.slot), cleanupScope);
    } catch (RuntimeException failure) {
      cleanupScope.close();
      return CompletableFuture.failedFuture(failure);
    } catch (Error fatal) {
      cleanupScope.close();
      throw fatal;
    }
    return cleanup.whenComplete((ignored, failure) -> cleanupScope.close());
  }

  /** Strongly checks session, authority and slot generations before local identity activation. */
  public CompletionStage<ResolvedIdentity> resolve(String encodedToken, RequestScope requestScope) {
    Objects.requireNonNull(requestScope, "requestScope");
    AuthToken token;
    try {
      token = AuthToken.parse(encodedToken);
    } catch (RuntimeException malformed) {
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.INVALID_TOKEN));
    }
    ByteKey digest;
    try (token) {
      digest = token.digest();
    }
    return resolveByDigest(digest, requestScope);
  }

  /**
   * Resolves a session from a trusted internal reference after the receiver authenticates its
   * mTLS peer. The reference is not a client bearer token; the durable session fences still apply.
   */
  public CompletionStage<ResolvedIdentity> resolveByDigest(
      ByteKey digest, RequestScope requestScope) {
    Objects.requireNonNull(digest, "digest");
    Objects.requireNonNull(requestScope, "requestScope");
    if (digest.length() != AuthToken.DIGEST_BYTES) {
      return CompletableFuture.failedFuture(invalidToken());
    }
    return ensureRuntimeLease(requestScope, true).thenCompose(leaseReady ->
        store.readSession(digest, requestScope).thenCompose(found -> {
      AuthSession session = found.orElseThrow(() -> invalidToken());
      long now = clock.millis();
      if (!session.trustDomain().equals(trustDomain) || !session.providerId().equals(providerId)
          || !session.scope().equals(scope) || !session.datasetDigest().equals(datasetDigest)
          || !session.isActiveAt(now)) return CompletableFuture.failedFuture(invalidToken());
      return store.readAuthority(session.subjectDigest(), requestScope).thenCombine(
          store.readSlot(session.slotIndex(), requestScope), (authority, slot) -> {
            SubjectAuthority current = authority.orElseThrow(AuthSessionService::invalidToken);
            AuthSlot currentSlot = slot.orElseThrow(AuthSessionService::invalidToken);
            if (!current.trustDomain().equals(trustDomain)
                || !current.providerId().equals(providerId) || !current.scope().equals(scope)
                || current.state() != SubjectAuthority.State.ACTIVE
                || current.credentialGeneration() != session.credentialGeneration()
                || current.authorizationGeneration() != session.authorizationGeneration()
                || currentSlot.state() != AuthSlot.State.ACTIVE
                || !session.sessionId().equals(currentSlot.sessionId())
                || session.slotGeneration() != currentSlot.generation()) {
              throw invalidToken();
            }
            return current;
          }).thenCompose(authority -> checkDeploymentAdmission(session.subjectDigest(),
              authority.revocationConfigurationGeneration(), requestScope))
          .thenCompose(ignored -> beginDurableBorrow(session, requestScope)
              .thenCompose(borrow -> activate(session, requestScope, borrow)));
    }));
  }

  private CompletionStage<AuthSessionBorrow> beginDurableBorrow(
      AuthSession session, RequestScope requestScope) {
    AuthSessionBorrow pending;
    try {
      byte[] borrowId = new byte[16];
      random.nextBytes(borrowId);
      long createdAt = clock.millis();
      if (createdAt <= 0) throw new IllegalStateException("auth session clock is invalid");
      pending = new AuthSessionBorrow(session.tokenDigest(), session.sessionId(),
          session.slotIndex(), session.slotGeneration(), ByteKey.copyOf(borrowId),
          runtimeInstanceId, createdAt, AuthSessionBorrow.State.PENDING);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    AuthSessionBorrow expected = pending;
    return ensureRuntimeLease(requestScope, false)
        .thenCompose(ignored -> createPendingBorrow(expected, requestScope))
        .thenCompose(stored -> {
          trackBorrowScope(stored, requestScope);
          return verifyResolvedSessionStillActive(session, requestScope)
              .thenCompose(ignored -> admitPendingBorrow(stored, requestScope))
              .thenCompose(active -> verifyResolvedSessionStillActive(session, requestScope)
                  .thenApply(ignored -> active));
        }).exceptionallyCompose(failure -> failBorrowAdmission(expected, unwrap(failure))
            .whenComplete((ignored, cleanupFailure) -> {
              if (cleanupFailure == null) untrackBorrowScope(expected);
            }));
  }

  private CompletionStage<AuthSessionBorrow> createPendingBorrow(AuthSessionBorrow pending,
      RequestScope requestScope) {
    CompletionStage<Boolean> created;
    try {
      created = store.createBorrowIfAbsent(pending, requestScope);
    } catch (RuntimeException failure) {
      created = CompletableFuture.failedFuture(failure);
    }
    return created.handle((inserted, failure) -> {
      if (failure == null && Boolean.TRUE.equals(inserted)) {
        return CompletableFuture.completedFuture(pending);
      }
      return store.readBorrow(pending.tokenDigest(), pending.borrowId(), requestScope)
          .handle((found, readFailure) -> {
            if (readFailure == null && found.filter(pending::equals).isPresent()) {
              return CompletableFuture.completedFuture(pending);
            }
            return CompletableFuture.<AuthSessionBorrow>failedFuture(
                unavailableWithSuppressed(failure, readFailure));
          }).thenCompose(Function.identity());
    }).thenCompose(Function.identity());
  }

  private CompletionStage<AuthSessionBorrow> admitPendingBorrow(AuthSessionBorrow pending,
      RequestScope requestScope) {
    AuthSessionBorrow active = pending.admitted();
    CompletionStage<Boolean> admitted;
    try {
      admitted = store.compareAndSetBorrow(pending, active, requestScope);
    } catch (RuntimeException failure) {
      admitted = CompletableFuture.failedFuture(failure);
    }
    return admitted.handle((changed, failure) -> {
      if (failure == null && Boolean.TRUE.equals(changed)) {
        return CompletableFuture.completedFuture(active);
      }
      return store.readBorrow(pending.tokenDigest(), pending.borrowId(), requestScope)
          .handle((found, readFailure) -> {
            if (readFailure == null && found.filter(active::equals).isPresent()) {
              return CompletableFuture.completedFuture(active);
            }
            return CompletableFuture.<AuthSessionBorrow>failedFuture(
                unavailableWithSuppressed(failure, readFailure));
          }).thenCompose(Function.identity());
    }).thenCompose(Function.identity());
  }

  private CompletionStage<AuthSessionBorrow> failBorrowAdmission(
      AuthSessionBorrow pending, Throwable failure) {
    return discardBorrowAfterNoActiveIdentity(pending).handle((ignored, cleanupFailure) -> {
      if (cleanupFailure == null) {
        return CompletableFuture.<AuthSessionBorrow>failedFuture(failure);
      }
      AuthSessionException unavailable = new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
      unavailable.addSuppressed(failure);
      unavailable.addSuppressed(unwrap(cleanupFailure));
      return CompletableFuture.<AuthSessionBorrow>failedFuture(unavailable);
    }).thenCompose(Function.identity());
  }

  private CompletionStage<ResolvedIdentity> activate(AuthSession session,
      RequestScope requestScope, AuthSessionBorrow borrow) {
    CredentialEnvelopeContext context = envelopeContext(session.sessionId(),
        session.credentialGeneration(), session.expiresAtEpochMillis());
    byte[] plaintext;
    try {
      plaintext = protector.decrypt(session.credentialEnvelope(), context);
    } catch (RuntimeException failure) {
      return failBeforeIdentityActivation(borrow, failure);
    }
    BackendCredentials credentials;
    try {
      credentials = CredentialMaterialCodec.decode(plaintext);
    } catch (RuntimeException malformed) {
      Arrays.fill(plaintext, (byte) 0);
      return failBeforeIdentityActivation(borrow, new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    Arrays.fill(plaintext, (byte) 0);
    CompletionStage<SessionIdentityLease> activated;
    try {
      activated = identities.activate(session, credentials);
    } catch (RuntimeException failure) {
      credentials.close();
      return failBeforeIdentityActivation(borrow, failure);
    }
    return activated.handle((identity, failure) -> {
      credentials.close();
      if (failure != null) {
        Throwable cause = unwrap(failure);
        if (cause instanceof Error fatal) throw fatal;
        return failBeforeIdentityActivation(borrow, mapIdentityFailure(cause));
      }
      if (identity == null) {
        return failBeforeIdentityActivation(borrow, new AuthSessionException(
            AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
      }
      if (!identityMatches(identity.identity(), session)) {
        return discardResolvedIdentity(identity, borrow, new AuthSessionException(
            AuthSessionException.Reason.PERMISSION_DENIED));
      }
      return verifyResolvedSessionStillActive(session, requestScope)
          .handle((ignored, verificationFailure) -> verificationFailure == null
              ? CompletableFuture.completedFuture(new ResolvedIdentity(this, session, identity, borrow))
              : discardResolvedIdentity(identity, borrow,
                  mapIdentityFailure(unwrap(verificationFailure))))
          .thenCompose(stage -> stage);
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<ResolvedIdentity> failBeforeIdentityActivation(
      AuthSessionBorrow borrow, Throwable failure) {
    Throwable cause = unwrap(failure);
    if (borrow == null) return CompletableFuture.failedFuture(cause);
    return discardBorrowAfterNoActiveIdentity(borrow).handle((ignored, cleanupFailure) -> {
      if (cleanupFailure == null) return CompletableFuture.<ResolvedIdentity>failedFuture(cause);
      AuthSessionException unavailable = new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
      unavailable.addSuppressed(cause);
      unavailable.addSuppressed(unwrap(cleanupFailure));
      return CompletableFuture.<ResolvedIdentity>failedFuture(unavailable);
    }).thenCompose(Function.identity());
  }

  /** Rechecks persistent fences after asynchronous activation, before exposing the local identity. */
  private CompletionStage<Void> verifyResolvedSessionStillActive(
      AuthSession expected, RequestScope requestScope) {
    if (requestScope.isClosed() || requestScope.isDeadlineExceeded()) {
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    return store.readSession(expected.tokenDigest(), requestScope).thenCombine(
        store.readAuthority(expected.subjectDigest(), requestScope), (session, authority) ->
            new ActiveSessionState(session, authority))
        .thenCombine(store.readSlot(expected.slotIndex(), requestScope), (state, slot) -> {
          long now = clock.millis();
          AuthSession currentSession = state.session().orElseThrow(AuthSessionService::invalidToken);
          SubjectAuthority currentAuthority = state.authority()
              .orElseThrow(AuthSessionService::invalidToken);
          AuthSlot currentSlot = slot.orElseThrow(AuthSessionService::invalidToken);
          if (requestScope.isClosed() || requestScope.isDeadlineExceeded()
              || !currentSession.equals(expected)
              || !currentSession.isActiveAt(now)
              || currentAuthority.state() != SubjectAuthority.State.ACTIVE
              || !currentAuthority.trustDomain().equals(trustDomain)
              || !currentAuthority.providerId().equals(providerId)
              || !currentAuthority.scope().equals(scope)
              || currentAuthority.credentialGeneration() != expected.credentialGeneration()
              || currentAuthority.authorizationGeneration() != expected.authorizationGeneration()
              || currentSlot.state() != AuthSlot.State.ACTIVE
              || currentSlot.generation() != expected.slotGeneration()
              || !expected.sessionId().equals(currentSlot.sessionId())) {
            throw invalidToken();
          }
          return currentAuthority;
        }).thenCompose(authority -> checkDeploymentAdmission(expected.subjectDigest(),
            authority.revocationConfigurationGeneration(), requestScope))
        .thenCompose(ignored -> ensureRuntimeLease(requestScope, true));
  }

  /** An activated handle is not published to the request until all durable fences are rechecked. */
  private CompletionStage<ResolvedIdentity> discardResolvedIdentity(
      SessionIdentityLease lease, AuthSessionBorrow borrow, RuntimeException failure) {
    if (lease == null) return CompletableFuture.failedFuture(failure);
    CompletionStage<Void> released;
    try {
      released = lease.release();
    } catch (RuntimeException cleanupFailure) {
      failure.addSuppressed(cleanupFailure);
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    return released.handle((ignored, cleanupFailure) -> {
      if (cleanupFailure != null) {
        AuthSessionException unavailable = new AuthSessionException(
            AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
        unavailable.addSuppressed(failure);
        unavailable.addSuppressed(unwrap(cleanupFailure));
        return CompletableFuture.<ResolvedIdentity>failedFuture(unavailable);
      }
      return releaseBorrowAfterPhysicalDrain(borrow).handle((releasedBorrow, borrowFailure) -> {
        if (borrowFailure != null) {
          AuthSessionException unavailable = new AuthSessionException(
              AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
          unavailable.addSuppressed(failure);
          unavailable.addSuppressed(unwrap(borrowFailure));
          return CompletableFuture.<ResolvedIdentity>failedFuture(unavailable);
        }
        return CompletableFuture.<ResolvedIdentity>failedFuture(failure);
      }).thenCompose(Function.identity());
    }).thenCompose(stage -> stage);
  }

  private CompletionStage<Void> discardBorrowAfterNoActiveIdentity(AuthSessionBorrow expected) {
    if (expected == null) return CompletableFuture.completedFuture(null);
    return withBorrowCleanupScope(cleanupScope ->
        store.readBorrow(expected.tokenDigest(), expected.borrowId(), cleanupScope)
            .thenCompose(found -> {
              if (found.isEmpty()) return CompletableFuture.completedFuture(null);
              AuthSessionBorrow current = found.orElseThrow();
              if (!sameBorrowMetadata(expected, current)) {
                return CompletableFuture.failedFuture(new AuthSessionException(
                    AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
              }
              return current.state() == AuthSessionBorrow.State.PENDING
                  ? deletePendingBorrow(current, cleanupScope, 0)
                  : releaseActiveBorrow(current, cleanupScope, 0);
            })).whenComplete((ignored, failure) -> {
              if (failure == null) untrackBorrowScope(expected);
            });
  }

  /** Called only after the request identity lease reports that its physical work has drained. */
  private CompletionStage<Void> releaseBorrowAfterPhysicalDrain(AuthSessionBorrow borrow) {
    if (borrow == null) return CompletableFuture.completedFuture(null);
    if (borrow.state() != AuthSessionBorrow.State.ACTIVE) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "only an active request borrow can be released after drain"));
    }
    untrackBorrowScope(borrow);
    return withBorrowCleanupScope(cleanupScope -> releaseActiveBorrow(borrow, cleanupScope, 0));
  }

  private CompletionStage<Void> deletePendingBorrow(AuthSessionBorrow pending,
      RequestScope cleanupScope, int attempt) {
    if (pending.state() != AuthSessionBorrow.State.PENDING) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "only a pending request borrow can be discarded without an active identity"));
    }
    CompletionStage<Boolean> deletion;
    try {
      deletion = store.deletePendingBorrowIfUnchanged(pending, cleanupScope);
    } catch (RuntimeException failure) {
      deletion = CompletableFuture.failedFuture(failure);
    }
    return deletion.handle((deleted, failure) -> {
      if (failure == null && Boolean.TRUE.equals(deleted)) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      return store.readBorrow(pending.tokenDigest(), pending.borrowId(), cleanupScope)
          .thenCompose(found -> {
            if (found.isEmpty()) return CompletableFuture.completedFuture(null);
            AuthSessionBorrow current = found.orElseThrow();
            if (!sameBorrowMetadata(pending, current)) {
              return CompletableFuture.failedFuture(unavailableWithSuppressed(failure, null));
            }
            if (current.state() == AuthSessionBorrow.State.ACTIVE) {
              // No backend identity has escaped resolveByDigest at this point.
              return releaseActiveBorrow(current, cleanupScope, 0);
            }
            if (attempt == 0) return deletePendingBorrow(pending, cleanupScope, 1);
            return CompletableFuture.failedFuture(unavailableWithSuppressed(failure, null));
          }).exceptionallyCompose(readFailure -> CompletableFuture.failedFuture(
              unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(Function.identity());
  }

  private CompletionStage<Void> releaseActiveBorrow(AuthSessionBorrow active,
      RequestScope cleanupScope, int attempt) {
    if (active.state() != AuthSessionBorrow.State.ACTIVE) {
      return CompletableFuture.failedFuture(new IllegalArgumentException(
          "only an active request borrow can be released"));
    }
    CompletionStage<Boolean> release;
    try {
      release = store.releaseBorrowIfUnchanged(active, cleanupScope);
    } catch (RuntimeException failure) {
      release = CompletableFuture.failedFuture(failure);
    }
    return release.handle((released, failure) -> {
      if (failure == null && Boolean.TRUE.equals(released)) {
        return CompletableFuture.<Void>completedFuture(null);
      }
      return store.readBorrow(active.tokenDigest(), active.borrowId(), cleanupScope)
          .thenCompose(found -> {
            if (found.isEmpty()) return CompletableFuture.completedFuture(null);
            AuthSessionBorrow current = found.orElseThrow();
            if (!active.equals(current)) {
              return CompletableFuture.failedFuture(unavailableWithSuppressed(failure, null));
            }
            if (attempt == 0) return releaseActiveBorrow(active, cleanupScope, 1);
            return CompletableFuture.failedFuture(unavailableWithSuppressed(failure, null));
          }).exceptionallyCompose(readFailure -> CompletableFuture.failedFuture(
              unavailableWithSuppressed(failure, unwrap(readFailure))));
    }).thenCompose(Function.identity());
  }

  private CompletionStage<Void> withBorrowCleanupScope(
      Function<RequestScope, CompletionStage<Void>> cleanup) {
    RequestScope cleanupScope = RequestScope.withTimeout(Duration.ofSeconds(10));
    CompletionStage<Void> stage;
    try {
      stage = Objects.requireNonNull(cleanup.apply(cleanupScope), "borrow cleanup stage");
    } catch (RuntimeException failure) {
      cleanupScope.close();
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    } catch (Error fatal) {
      cleanupScope.close();
      throw fatal;
    }
    return stage.whenComplete((ignored, failure) -> cleanupScope.close());
  }

  private void trackBorrowScope(AuthSessionBorrow borrow, RequestScope requestScope) {
    if (closed.get() || runtimeLeaseFenced.get() || !runtimeLeaseAvailable.get()
        || requestScope.isClosed() || requestScope.isDeadlineExceeded()) {
      requestScope.cancelAsync(RUNTIME_CLEANUP);
      throw dependencyUnavailable(null);
    }
    RequestScope previous = activeBorrowScopes.putIfAbsent(borrow.borrowId(), requestScope);
    if (previous != null && previous != requestScope) {
      throw dependencyUnavailable(null);
    }
    if (closed.get() || runtimeLeaseFenced.get() || !runtimeLeaseAvailable.get()) {
      activeBorrowScopes.remove(borrow.borrowId(), requestScope);
      requestScope.cancelAsync(RUNTIME_CLEANUP);
      throw dependencyUnavailable(null);
    }
  }

  private void untrackBorrowScope(AuthSessionBorrow borrow) {
    if (borrow != null) activeBorrowScopes.remove(borrow.borrowId());
  }

  private static boolean sameBorrowMetadata(AuthSessionBorrow left, AuthSessionBorrow right) {
    return left.tokenDigest().equals(right.tokenDigest())
        && left.sessionId().equals(right.sessionId())
        && left.slotIndex() == right.slotIndex()
        && left.slotGeneration() == right.slotGeneration()
        && left.borrowId().equals(right.borrowId())
        && left.runtimeInstanceId().equals(right.runtimeInstanceId())
        && left.createdAtEpochMillis() == right.createdAtEpochMillis();
  }

  private static AuthSessionException unavailableWithSuppressed(
      Throwable writeFailure, Throwable readFailure) {
    AuthSessionException unavailable = new AuthSessionException(
        AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
    if (writeFailure != null) unavailable.addSuppressed(unwrap(writeFailure));
    if (readFailure != null) unavailable.addSuppressed(unwrap(readFailure));
    return unavailable;
  }

  private CompletionStage<IssuedToken> authenticateReserved(BackendCredentials credentials,
      RequestScope requestScope, Reservation reservation) {
    CompletionStage<AuthorizedBackendIdentity> authentication;
    try {
      authentication = identities.authenticate(credentials, scope);
    } catch (RuntimeException failure) {
      return failAndRelease(reservation, requestScope, failure);
    }
    return authentication.handle((identity, failure) -> failure != null
        ? failAndRelease(reservation, requestScope, mapIdentityFailure(unwrap(failure)))
        : authenticateIdentity(credentials, requestScope, reservation, identity))
        .thenCompose(stage -> stage);
  }

  private CompletionStage<IssuedToken> authenticateIdentity(BackendCredentials credentials,
      RequestScope requestScope, Reservation reservation, AuthorizedBackendIdentity identity) {
    if (!identityMatchesScope(identity)) {
      CompletionStage<Void> discarded;
      try {
        discarded = identities.discardUnpublished(identity);
      } catch (RuntimeException failure) {
        return failAndRelease(reservation, requestScope, failure);
      }
      return discarded.thenCompose(ignored -> failAndRelease(reservation, requestScope,
          new AuthSessionException(AuthSessionException.Reason.PERMISSION_DENIED)));
    }
    if (!identity.hasKnownCredentialGeneration()) {
      return discardAndRelease(identity, reservation, requestScope,
          new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    CompletionStage<Void> restorable;
    try {
      restorable = identities.verifyRestorable(credentials, identity);
    } catch (RuntimeException failure) {
      return discardAndRelease(identity, reservation, requestScope, failure);
    }
    return restorable.thenCompose(ignored -> deploymentCoordinator.ensureCurrent(identity, requestScope))
        .thenCompose(authority -> checkDeploymentAdmission(authority.subjectDigest(),
            authority.revocationConfigurationGeneration(), requestScope).thenCompose(ignored ->
            discardAuthenticatedIdentity(identity)
            .thenCompose(released -> createSession(credentials, identity, authority, reservation,
                requestScope))))
        .exceptionallyCompose(failure -> isUnresolved(unwrap(failure))
            ? discardWithoutRelease(identity, unwrap(failure))
            : discardAndRelease(identity, reservation, requestScope,
                mapIdentityFailure(unwrap(failure))));
  }

  private CompletionStage<Void> discardAuthenticatedIdentity(AuthorizedBackendIdentity identity) {
    try {
      return identities.discardUnpublished(identity);
    } catch (RuntimeException failure) {
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
  }

  private CompletionStage<IssuedToken> createSession(BackendCredentials credentials,
      AuthorizedBackendIdentity identity, SubjectAuthority authority, Reservation reservation,
      RequestScope requestScope) {
    long createdAt = clock.millis();
    long expiresAt;
    try {
      expiresAt = Math.addExact(createdAt, sessionTtl.toMillis());
    } catch (ArithmeticException overflow) {
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    CredentialEnvelopeContext envelopeContext = envelopeContext(reservation.slot().sessionId(),
        identity.credentialGeneration(), expiresAt);
    byte[] plaintext;
    try {
      plaintext = CredentialMaterialCodec.encode(credentials);
    } catch (RuntimeException invalid) {
      return CompletableFuture.failedFuture(invalid);
    }
    CredentialEnvelope envelope;
    try {
      envelope = protector.encrypt(plaintext, envelopeContext);
    } finally {
      Arrays.fill(plaintext, (byte) 0);
    }
    return persistWithFreshToken(identity, authority, reservation, envelope, createdAt, expiresAt,
        requestScope, 0);
  }

  private CompletionStage<IssuedToken> persistWithFreshToken(AuthorizedBackendIdentity identity,
      SubjectAuthority authority, Reservation reservation, CredentialEnvelope envelope,
      long createdAt, long expiresAt, RequestScope requestScope, int collision) {
    if (collision >= MAX_TOKEN_COLLISIONS) {
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    AuthSession preparing;
    String responseToken;
    try (AuthToken token = AuthToken.generate(random)) {
      responseToken = token.valueForResponse();
      preparing = new AuthSession(reservation.slot().sessionId(), token.digest(),
          subjectDigest(identity.subject()), trustDomain, providerId, scope, datasetDigest,
          identity.credentialGeneration(), authority.authorizationGeneration(), createdAt, expiresAt,
          reservation.slot().index(), reservation.slot().generation(), AuthSession.Status.PREPARING,
          envelope, AuthSession.DURABLE_BORROW_PROTOCOL_VERSION);
    }
    AuthSession attempt = preparing;
    String issuedValue = responseToken;
    CompletionStage<IssuedToken> operation = store.createSessionIfAbsent(attempt, requestScope).thenCompose(created -> {
      if (!created) {
        return store.readSession(attempt.tokenDigest(), requestScope).thenCompose(found -> {
          if (found.isPresent() && found.orElseThrow().sessionId().equals(attempt.sessionId())) {
            return activateSession(attempt, authority, reservation, issuedValue, requestScope);
          }
          return persistWithFreshToken(identity, authority, reservation, envelope, createdAt,
              expiresAt, requestScope, collision + 1);
        });
      }
      return activateSession(attempt, authority, reservation, issuedValue, requestScope);
    }).exceptionallyCompose(failure -> resolveUnknownSessionCreate(attempt, authority,
        reservation, issuedValue, requestScope, unwrap(failure)));
    return operation.exceptionallyCompose(failure -> isUnresolved(unwrap(failure))
        ? CompletableFuture.failedFuture(unwrap(failure))
        : cleanupUndelivered(attempt, reservation, requestScope).handle((ignored, cleanupFailure) -> {
          if (cleanupFailure != null) failure.addSuppressed(unwrap(cleanupFailure));
          throw new CompletionException(unwrap(failure));
        }));
  }

  private CompletionStage<IssuedToken> resolveUnknownSessionCreate(AuthSession preparing,
      SubjectAuthority authority, Reservation reservation, String token,
      RequestScope requestScope, Throwable original) {
    return store.readSession(preparing.tokenDigest(), requestScope).thenCompose(found -> {
      if (found.isPresent() && found.orElseThrow().sessionId().equals(preparing.sessionId())) {
        return activateSession(preparing, authority, reservation, token, requestScope);
      }
      if (found.isEmpty()) return CompletableFuture.failedFuture(new UnresolvedAuthSessionWrite());
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }).exceptionallyCompose(readFailure -> CompletableFuture.failedFuture(
        new UnresolvedAuthSessionWrite()));
  }

  private CompletionStage<IssuedToken> activateSession(AuthSession preparing,
      SubjectAuthority authority, Reservation reservation, String token, RequestScope requestScope) {
    AuthSlot activeSlot = new AuthSlot(reservation.slot().index(), reservation.slot().generation(),
        reservation.slot().sessionId(), reservation.slot().operationId(), AuthSlot.State.ACTIVE);
    AuthSession activeSession = withStatus(preparing, AuthSession.Status.ACTIVE);
    return store.compareAndSetSlot(reservation.slot(), activeSlot, requestScope)
        .thenCompose(slotUpdated -> {
          if (!slotUpdated) return CompletableFuture.failedFuture(new AuthSessionException(
              AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
          return store.compareAndSetSession(preparing, activeSession, requestScope);
        }).thenCompose(sessionUpdated -> {
          if (!sessionUpdated) return CompletableFuture.failedFuture(new AuthSessionException(
              AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
          if (requestScope.isClosed() || requestScope.isDeadlineExceeded()) {
            return CompletableFuture.failedFuture(new AuthSessionException(
                AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
          }
          return verifyPublished(activeSession, activeSlot, authority, requestScope)
              .thenApply(ignored -> new IssuedToken(this, token,
                  activeSession.expiresAtEpochMillis(), activeSession, activeSlot));
        });
  }

  private CompletionStage<Void> verifyPublished(AuthSession session, AuthSlot slot,
      SubjectAuthority expectedAuthority, RequestScope requestScope) {
    return store.readSession(session.tokenDigest(), requestScope).thenCombine(
        store.readAuthority(session.subjectDigest(), requestScope), (current, authority) -> {
          AuthSession currentSession = current.orElseThrow(AuthSessionService::invalidToken);
          SubjectAuthority currentAuthority = authority.orElseThrow(AuthSessionService::invalidToken);
          if (currentSession.status() != AuthSession.Status.ACTIVE
              || !currentSession.sessionId().equals(session.sessionId())
              || currentAuthority.state() != SubjectAuthority.State.ACTIVE
              || currentAuthority.authorizationGeneration()
                  != expectedAuthority.authorizationGeneration()
              || currentAuthority.credentialGeneration() != session.credentialGeneration()) {
            throw invalidToken();
          }
          return currentAuthority;
        }).thenCombine(store.readSlot(slot.index(), requestScope), (currentAuthority, currentSlot) -> {
          AuthSlot value = currentSlot.orElseThrow(AuthSessionService::invalidToken);
          if (value.state() != AuthSlot.State.ACTIVE
              || value.generation() != session.slotGeneration()
              || !value.sessionId().equals(session.sessionId())) throw invalidToken();
          return currentAuthority;
        }).thenCompose(currentAuthority -> checkDeploymentAdmission(session.subjectDigest(),
            currentAuthority.revocationConfigurationGeneration(), requestScope));
  }

  private CompletionStage<Void> checkDeploymentAdmission(ByteKey subject, long configurationGeneration,
      RequestScope requestScope) {
    return deploymentAdmission.check(subject, configurationGeneration, requestScope);
  }

  private CompletionStage<Reservation> reserveSlot(RequestScope requestScope) {
    int start = random.nextInt(sessionSlots);
    CompletableFuture<Optional<Reservation>> result = CompletableFuture.completedFuture(Optional.empty());
    for (int offset = 0; offset < sessionSlots; offset++) {
      int index = (start + offset) % sessionSlots;
      result = result.thenCompose(found -> found.isPresent()
          ? CompletableFuture.completedFuture(found)
          : reserveOne(index, requestScope));
    }
    return result.thenApply(found -> found.orElseThrow(() -> new AuthSessionException(
        AuthSessionException.Reason.RESOURCE_LIMIT)));
  }

  private CompletionStage<Optional<Reservation>> reserveOne(int index, RequestScope requestScope) {
    return store.readSlot(index, requestScope).thenCompose(found -> {
      if (found.isEmpty()) {
        AuthSlot initial = new AuthSlot(index, 0, null, null, AuthSlot.State.EMPTY);
        return store.createSlotIfAbsent(initial, requestScope).thenCompose(created -> created
            ? reserveEmpty(initial, requestScope)
            : store.readSlot(index, requestScope).thenCompose(current -> current.isEmpty()
                ? CompletableFuture.failedFuture(new AuthSessionException(
                    AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE))
                : reserveObserved(current.orElseThrow(), requestScope)));
      }
      return reserveObserved(found.orElseThrow(), requestScope);
    });
  }

  private CompletionStage<Optional<Reservation>> reserveObserved(
      AuthSlot observed, RequestScope requestScope) {
    if (observed.state() != AuthSlot.State.EMPTY) return CompletableFuture.completedFuture(Optional.empty());
    return reserveEmpty(observed, requestScope);
  }

  private CompletionStage<Optional<Reservation>> reserveEmpty(
      AuthSlot empty, RequestScope requestScope) {
    long generation;
    try {
      generation = Math.addExact(empty.generation(), 1);
    } catch (ArithmeticException exhausted) {
      return CompletableFuture.completedFuture(Optional.empty());
    }
    byte[] sessionIdBytes = new byte[SESSION_ID_BYTES];
    byte[] operationIdBytes = new byte[OPERATION_ID_BYTES];
    random.nextBytes(sessionIdBytes);
    random.nextBytes(operationIdBytes);
    String operationId = Base64.getUrlEncoder().withoutPadding().encodeToString(operationIdBytes);
    Arrays.fill(operationIdBytes, (byte) 0);
    AuthSlot reserved = new AuthSlot(empty.index(), generation,
        ByteKey.copyOf(sessionIdBytes), operationId, AuthSlot.State.RESERVED);
    Arrays.fill(sessionIdBytes, (byte) 0);
    return store.compareAndSetSlot(empty, reserved, requestScope)
        .thenApply(success -> success ? Optional.of(new Reservation(reserved)) : Optional.empty());
  }

  private CompletionStage<IssuedToken> discardAndRelease(AuthorizedBackendIdentity identity,
      Reservation reservation, RequestScope requestScope, Throwable failure) {
    CompletionStage<Void> discarded;
    try {
      discarded = identities.discardUnpublished(identity);
    } catch (RuntimeException cleanup) {
      failure.addSuppressed(cleanup);
      return failAndRelease(reservation, requestScope, failure);
    }
    return discarded.handle((ignored, cleanupFailure) -> {
      if (cleanupFailure != null) failure.addSuppressed(unwrap(cleanupFailure));
      return null;
    }).thenCompose(ignored -> failAndRelease(reservation, requestScope, failure));
  }

  private CompletionStage<IssuedToken> discardWithoutRelease(
      AuthorizedBackendIdentity identity, Throwable failure) {
    CompletionStage<Void> discarded;
    try {
      discarded = identities.discardUnpublished(identity);
    } catch (RuntimeException cleanup) {
      failure.addSuppressed(cleanup);
      return CompletableFuture.failedFuture(new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
    }
    return discarded.handle((ignored, cleanupFailure) -> {
      if (cleanupFailure != null) failure.addSuppressed(unwrap(cleanupFailure));
      return null;
    }).thenCompose(ignored -> CompletableFuture.failedFuture(new AuthSessionException(
        AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE)));
  }

  private CompletionStage<IssuedToken> failAndRelease(
      Reservation reservation, RequestScope requestScope, Throwable failure) {
    return cleanupUndelivered(null, reservation, requestScope)
        .handle((ignored, cleanupFailure) -> {
          if (cleanupFailure != null) failure.addSuppressed(unwrap(cleanupFailure));
          throw new CompletionException(failure);
        });
  }

  private CompletionStage<Void> cleanupUndelivered(AuthSession expectedSession,
      Reservation reservation, RequestScope requestScope) {
    boolean ownedScope = requestScope.isClosed() || requestScope.isDeadlineExceeded();
    RequestScope cleanupScope = ownedScope
        ? RequestScope.withTimeout(Duration.ofSeconds(10)) : requestScope;
    CompletionStage<Void> safeToInspect = ownedScope
        ? requestScope.physicalProducersCompletion().toCompletableFuture().orTimeout(
            10, TimeUnit.SECONDS).thenApply(ignored -> null)
        : CompletableFuture.completedFuture(null);
    CompletionStage<Void> cleanup = safeToInspect.thenCompose(ignored ->
        store.readSlot(reservation.slot().index(), cleanupScope))
        .thenCompose(found -> cleanupReservedSlot(found, expectedSession, reservation, cleanupScope));
    if (ownedScope) cleanup = cleanup.whenComplete((ignored, failure) -> cleanupScope.close());
    return cleanup;
  }

  private CompletionStage<Void> cleanupReservedSlot(Optional<AuthSlot> found,
      AuthSession expectedSession, Reservation reservation, RequestScope cleanupScope) {
    if (found.isEmpty()) return CompletableFuture.completedFuture(null);
    AuthSlot current = found.orElseThrow();
    if (current.generation() != reservation.slot().generation()
        || !reservation.slot().sessionId().equals(current.sessionId())) {
      return CompletableFuture.completedFuture(null);
    }
    if (current.state() == AuthSlot.State.EMPTY) return CompletableFuture.completedFuture(null);
    return retireUndeliveredSlot(current, cleanupScope).thenCompose(retiring ->
        removeSessionAndReleaseSlot(expectedSession, reservation, retiring, cleanupScope));
  }

  private CompletionStage<AuthSlot> retireUndeliveredSlot(
      AuthSlot current, RequestScope cleanupScope) {
    if (current.state() == AuthSlot.State.RETIRING) {
      return CompletableFuture.completedFuture(current);
    }
    AuthSlot retiring = new AuthSlot(current.index(), current.generation(), current.sessionId(),
        current.operationId(), AuthSlot.State.RETIRING);
    return store.compareAndSetSlot(current, retiring, cleanupScope).thenCompose(changed ->
        changed ? CompletableFuture.completedFuture(retiring)
            : CompletableFuture.failedFuture(new AuthSessionException(
                AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE)));
  }

  private CompletionStage<Void> removeSessionAndReleaseSlot(AuthSession expectedSession,
      Reservation reservation, AuthSlot retiring, RequestScope cleanupScope) {
    return removeUndeliveredSession(expectedSession, reservation, cleanupScope)
        .thenCompose(ignored -> releaseUndeliveredSlot(retiring, cleanupScope));
  }

  private CompletionStage<Void> releaseUndeliveredSlot(AuthSlot retiring, RequestScope cleanupScope) {
    AuthSlot empty = new AuthSlot(retiring.index(), retiring.generation(), null, null,
        AuthSlot.State.EMPTY);
    return store.compareAndSetSlot(retiring, empty, cleanupScope).thenApply(released -> {
      if (!released) throw new AuthSessionException(
          AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
      return null;
    });
  }

  private CompletionStage<Void> removeUndeliveredSession(AuthSession expectedSession,
      Reservation reservation, RequestScope cleanupScope) {
    if (expectedSession == null) return CompletableFuture.completedFuture(null);
    return store.readSession(expectedSession.tokenDigest(), cleanupScope).thenCompose(found -> {
      if (found.isEmpty()) return CompletableFuture.completedFuture(null);
      AuthSession current = found.orElseThrow();
      if (!current.sessionId().equals(reservation.slot().sessionId())
          || current.slotIndex() != reservation.slot().index()
          || current.slotGeneration() != reservation.slot().generation()
          || !current.tokenDigest().equals(expectedSession.tokenDigest())
          || !current.sessionId().equals(expectedSession.sessionId())
          || current.slotIndex() != expectedSession.slotIndex()
          || current.slotGeneration() != expectedSession.slotGeneration()) {
        return CompletableFuture.failedFuture(new AuthSessionException(
            AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE));
      }
      if (current.status() == AuthSession.Status.PREPARING
          || current.status() == AuthSession.Status.ACTIVE) {
        AuthSession retiring = withStatus(current, AuthSession.Status.RETIRING);
        return store.compareAndSetSession(current, retiring, cleanupScope).thenCompose(changed ->
            changed ? store.deleteSessionIfUnchanged(retiring, cleanupScope).thenApply(deleted -> {
              if (!deleted) throw new AuthSessionException(
                  AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
              return null;
            }) : CompletableFuture.failedFuture(new AuthSessionException(
                AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE)));
      }
      return store.deleteSessionIfUnchanged(current, cleanupScope).thenApply(deleted -> {
        if (!deleted) throw new AuthSessionException(
            AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
        return null;
      });
    });
  }

  private CredentialEnvelopeContext envelopeContext(
      ByteKey sessionId, long credentialGeneration, long expiresAt) {
    return new CredentialEnvelopeContext(trustDomain, sessionId, providerId, scope,
        credentialGeneration, expiresAt);
  }

  private ByteKey subjectDigest(String subject) {
    return SubjectIdentityDigests.scoped(trustDomain, providerId, backendIdentityDomain, scope, subject);
  }

  private boolean identityMatchesScope(AuthorizedBackendIdentity identity) {
    return identity != null && identity.providerId().equals(providerId)
        && identity.scope().equals(scope)
        && identity.allowedTableGroupIds().contains(scope.tableGroupId());
  }

  private boolean identityMatches(AuthorizedBackendIdentity identity, AuthSession session) {
    return identityMatchesScope(identity) && identity.hasKnownCredentialGeneration()
        && identity.credentialGeneration() == session.credentialGeneration()
        && subjectDigest(identity.subject()).equals(session.subjectDigest());
  }

  private static void validateCredentials(BackendCredentials credentials) {
    String principal = credentials.principal();
    if (principal.isBlank() || principal.codePointCount(0, principal.length()) > MAX_PRINCIPAL_CODE_POINTS
        || principal.codePoints().anyMatch(Character::isISOControl)) {
      throw new IllegalArgumentException("authentication principal is outside its size limit");
    }
    char[] secret = credentials.copySecret(MAX_SECRET_CHARACTERS);
    try {
      if (secret.length == 0) throw new IllegalArgumentException("authentication secret is empty");
    } finally {
      Arrays.fill(secret, '\0');
    }
  }

  private static AuthSession withStatus(AuthSession session, AuthSession.Status status) {
    return session.withStatus(status);
  }

  private static ByteKey requireDigest(ByteKey value, String name) {
    Objects.requireNonNull(value, name);
    if (value.length() != 32) throw new IllegalArgumentException(name + " must be SHA-256");
    return value;
  }

  private static String requireId(String value, String name) {
    Objects.requireNonNull(value, name);
    if (!value.matches("[A-Za-z][A-Za-z0-9._-]{0,63}")) {
      throw new IllegalArgumentException(name + " must be a bounded configured identifier");
    }
    return value;
  }

  private static Throwable unwrap(Throwable failure) {
    while ((failure instanceof CompletionException) && failure.getCause() != null) {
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

  private static RuntimeException mapIdentityFailure(Throwable failure) {
    if (isUnresolved(failure)) {
      return new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
    }
    if (failure instanceof AuthSessionException auth) return auth;
    if (failure instanceof io.etcdhbase.spi.identity.BackendIdentityException backend) {
      return switch (backend.reason()) {
        case INVALID_CREDENTIALS -> new AuthSessionException(
            AuthSessionException.Reason.INVALID_CREDENTIALS);
        case INSUFFICIENT_PERMISSION -> new AuthSessionException(
            AuthSessionException.Reason.PERMISSION_DENIED);
        case RESOURCE_LIMIT -> new AuthSessionException(AuthSessionException.Reason.RESOURCE_LIMIT);
        case TIMEOUT, CANCELLED, BACKEND_UNAVAILABLE -> new AuthSessionException(
            AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
      };
    }
    return new AuthSessionException(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
  }

  private static AuthSessionException invalidToken() {
    return new AuthSessionException(AuthSessionException.Reason.INVALID_TOKEN);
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

  private static boolean isUnresolved(Throwable failure) {
    return failure instanceof UnresolvedAuthSessionWrite;
  }

  private record Reservation(AuthSlot slot) {}

  private record ActiveSessionState(
      Optional<AuthSession> session, Optional<SubjectAuthority> authority) {}

  public static final class ResolvedIdentity {
    private final AuthSessionService owner;
    private final AuthSession session;
    private final SessionIdentityLease identityLease;
    private final AuthSessionBorrow borrow;
    private final AtomicReference<CompletableFuture<Void>> release = new AtomicReference<>();

    private ResolvedIdentity(AuthSessionService owner, AuthSession session,
        SessionIdentityLease identityLease, AuthSessionBorrow borrow) {
      this.owner = Objects.requireNonNull(owner, "owner");
      this.session = Objects.requireNonNull(session, "session");
      this.identityLease = Objects.requireNonNull(identityLease, "identityLease");
      this.borrow = borrow;
    }

    public AuthSession session() { return session; }
    public AuthorizedBackendIdentity identity() { return identityLease.identity(); }
    public CompletionStage<Void> release() {
      CompletableFuture<Void> completion = release.get();
      if (completion == null) {
        CompletableFuture<Void> created = new CompletableFuture<>();
        if (release.compareAndSet(null, created)) {
          completion = created;
          CompletionStage<Void> released;
          try {
            released = identityLease.release().thenCompose(ignored ->
                owner.releaseBorrowAfterPhysicalDrain(borrow));
          } catch (RuntimeException failure) {
            released = CompletableFuture.failedFuture(failure);
          } catch (Error fatal) {
            created.completeExceptionally(fatal);
            throw fatal;
          }
          released.whenComplete((ignored, failure) -> {
            if (failure == null) created.complete(null);
            else created.completeExceptionally(failure);
          });
        } else {
          completion = release.get();
        }
      }
      return completion.minimalCompletionStage();
    }
    public CompletionStage<Void> retire() { return identityLease.retire(); }
  }

  /** Response token has a redacted diagnostic representation and is not a persistent object. */
  public static final class IssuedToken {
    private final AuthSessionService owner;
    private final String token;
    private final long expiresAtEpochMillis;
    private final AuthSession session;
    private final AuthSlot slot;
    private IssuedToken(AuthSessionService owner, String token, long expiresAtEpochMillis,
        AuthSession session, AuthSlot slot) {
      this.owner = Objects.requireNonNull(owner, "owner");
      this.token = Objects.requireNonNull(token, "token");
      this.expiresAtEpochMillis = expiresAtEpochMillis;
      this.session = Objects.requireNonNull(session, "session");
      this.slot = Objects.requireNonNull(slot, "slot");
    }
    public String tokenForResponse() { return token; }
    public long expiresAtEpochMillis() { return expiresAtEpochMillis; }
    @Override public String toString() { return "IssuedToken[token=redacted]"; }
  }
}
