package io.etcdhbase.server.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import etcdserverpb.Rpc;
import io.etcdhbase.core.auth.AuthSession;
import io.etcdhbase.core.auth.AuthSessionBorrow;
import io.etcdhbase.core.auth.AuthSessionBorrowPage;
import io.etcdhbase.core.auth.AuthSessionGcCheckpoint;
import io.etcdhbase.core.auth.AuthSessionPage;
import io.etcdhbase.core.auth.AuthSessionRetirementTodo;
import io.etcdhbase.core.auth.AuthSessionRuntimeLease;
import io.etcdhbase.core.auth.AuthSessionScanCursor;
import io.etcdhbase.core.auth.AuthDeploymentRegistry;
import io.etcdhbase.core.auth.AuthorizationRevocation;
import io.etcdhbase.core.auth.AuthDeploymentRegistryStore;
import io.etcdhbase.core.auth.AuthDeploymentRegistryAdmin;
import io.etcdhbase.core.auth.AuthConfigurationUpdateExecutor;
import io.etcdhbase.core.auth.TargetAuthorizationBarriers;
import io.etcdhbase.core.auth.TargetConfigurationBarriers;
import io.etcdhbase.core.auth.AuthSessionException;
import io.etcdhbase.core.auth.AuthSessionStore;
import io.etcdhbase.core.auth.AuthSlot;
import io.etcdhbase.core.auth.AuthToken;
import io.etcdhbase.core.auth.CredentialEnvelope;
import io.etcdhbase.core.auth.SubjectAuthority;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuthorizationBarrierInstaller;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AuthSessionServiceTest {
  private static final AuthenticationScope SCOPE = new AuthenticationScope("group", "profile");
  private static final ByteKey DATASET = key(32, 9);
  private static final ByteKey CONFIGURATION = key(32, 77);
  private static final ByteKey REPLACEMENT_CONFIGURATION = key(32, 78);

  @TempDir Path temporary;

  @Test
  void unknownRuntimeLeaseCreateIsConfirmedByStrongRead() throws Exception {
    FakeStore store = new FakeStore();
    ByteKey runtimeInstanceId = key(16, 31);
    store.failRuntimeLeaseCreateAfterWrite = true;

    try (AuthRuntimeLeaseCoordinator leases = new AuthRuntimeLeaseCoordinator(store,
            Clock.fixed(Instant.ofEpochMilli(1_000), ZoneOffset.UTC), runtimeInstanceId);
        RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      leases.ensureAvailable(request, true).toCompletableFuture().get();

      assertTrue(leases.isUsable());
      assertEquals(AuthSessionRuntimeLease.start(runtimeInstanceId, 121_000),
          store.runtimeLeases.get(runtimeInstanceId));
    }
  }

  @Test
  void unknownRuntimeLeaseRenewalIsConfirmedByStrongRead() throws Exception {
    FakeStore store = new FakeStore();
    ByteKey runtimeInstanceId = key(16, 32);
    AuthSessionRuntimeLease current = AuthSessionRuntimeLease.start(runtimeInstanceId, 120_000);
    store.runtimeLeases.put(runtimeInstanceId, current);
    store.failRuntimeLeaseCasAfterWrite = true;

    try (AuthRuntimeLeaseCoordinator leases = new AuthRuntimeLeaseCoordinator(store,
            Clock.fixed(Instant.ofEpochMilli(90_000), ZoneOffset.UTC), runtimeInstanceId);
        RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      leases.ensureAvailable(request, true).toCompletableFuture().get();

      assertTrue(leases.isUsable());
      assertEquals(new AuthSessionRuntimeLease(runtimeInstanceId, 2, 210_000,
          AuthSessionRuntimeLease.State.ACTIVE), store.runtimeLeases.get(runtimeInstanceId));
    }
  }

  @Test
  void unknownRuntimeLeaseFenceIsConfirmedByStrongRead() {
    FakeStore store = new FakeStore();
    ByteKey runtimeInstanceId = key(16, 33);
    store.runtimeLeases.put(runtimeInstanceId,
        AuthSessionRuntimeLease.start(runtimeInstanceId, 120_000));
    store.failRuntimeLeaseCasAfterWrite = true;

    try (AuthRuntimeLeaseCoordinator leases = new AuthRuntimeLeaseCoordinator(store,
        Clock.fixed(Instant.ofEpochMilli(90_000), ZoneOffset.UTC), runtimeInstanceId)) {
      leases.close();

      assertEquals(new AuthSessionRuntimeLease(runtimeInstanceId, 2, 120_000,
          AuthSessionRuntimeLease.State.FENCED), store.runtimeLeases.get(runtimeInstanceId));
    }
  }

  @Test
  void failedRuntimeLeaseRenewalClosesAdmissionAndCancelsBorrowScopes() throws Exception {
    FakeStore store = new FakeStore();
    ByteKey runtimeInstanceId = key(16, 34);
    MutableClock clock = new MutableClock(1_000);
    store.runtimeLeases.put(runtimeInstanceId,
        AuthSessionRuntimeLease.start(runtimeInstanceId, 121_000));

    try (AuthRuntimeLeaseCoordinator leases =
            new AuthRuntimeLeaseCoordinator(store, clock, runtimeInstanceId);
        RequestScope refreshRequest = RequestScope.withTimeout(Duration.ofSeconds(10));
        RequestScope borrowRequest = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      leases.ensureAvailable(refreshRequest, true).toCompletableFuture().get();
      assertTrue(leases.isUsable());
      leases.trackBorrowScope(key(16, 35), borrowRequest);

      clock.setMillis(92_000);
      store.failRuntimeLeaseCasWithoutWriteCount = 4;
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> leases.ensureAvailable(refreshRequest, true).toCompletableFuture().get());

      assertFalse(leases.isUsable());
      assertTrue(borrowRequest.isCancelled());
    }
  }

  @Test
  void expiredSessionRetirementFollowsAConcurrentTerminalRevocation() throws Exception {
    FakeStore store = new FakeStore();
    AuthSession session = gcSession(AuthSession.DURABLE_BORROW_PROTOCOL_VERSION);
    seedGcSession(store, session);
    store.beforeNextSessionCas = () ->
        store.sessions.put(session.tokenDigest(), session.withStatus(AuthSession.Status.REVOKED));
    Clock clock = Clock.fixed(Instant.ofEpochMilli(300), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      runGcPageAtSessionBucket(store, session, clock, request);
      assertEquals(AuthSession.Status.REVOKED,
          store.retirementTodos.get(session.tokenDigest()).terminalStatus());

      for (int attempt = 0; attempt < 8 && !store.retirementTodos.isEmpty(); attempt++) {
        runGcPageAtSessionBucket(store, session, clock, request);
      }
    }

    AuthSession retired = store.sessions.get(session.tokenDigest());
    assertEquals(AuthSession.Status.REVOKED, retired.status());
    assertTrue(retired.isTombstone());
    assertEquals(AuthSlot.State.EMPTY, store.slots.get(session.slotIndex()).state());
    assertTrue(store.retirementTodos.isEmpty());
  }

  @Test
  void expiredSessionWaitsForAnActiveBorrowToDrainBeforeTombstoning() throws Exception {
    FakeStore store = new FakeStore();
    AuthSession session = gcSession(AuthSession.DURABLE_BORROW_PROTOCOL_VERSION);
    seedGcSession(store, session);
    AuthSessionBorrow borrow = gcBorrow(session, AuthSessionBorrow.State.ACTIVE);
    FakeStore.BorrowKey borrowKey = new FakeStore.BorrowKey(
        borrow.tokenDigest(), borrow.borrowId());
    store.borrows.put(borrowKey, borrow);
    AuthSessionRuntimeLease liveLease = AuthSessionRuntimeLease.start(
        borrow.runtimeInstanceId(), 20_000);
    store.runtimeLeases.put(liveLease.runtimeInstanceId(), liveLease);
    Clock clock = Clock.fixed(Instant.ofEpochMilli(10_000), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      runGcPageAtSessionBucket(store, session, clock, request);
      runGcPageAtSessionBucket(store, session, clock, request);
      assertEquals(AuthSessionRetirementTodo.Phase.WAITING_FOR_BORROWS,
          store.retirementTodos.get(session.tokenDigest()).phase());
      assertEquals(AuthSession.Status.RETIRING,
          store.sessions.get(session.tokenDigest()).status());
      assertNotNull(store.sessions.get(session.tokenDigest()).credentialEnvelope());
      assertEquals(AuthSlot.State.RETIRING, store.slots.get(session.slotIndex()).state());
      assertEquals(borrow, store.borrows.get(borrowKey));
      assertEquals(liveLease, store.runtimeLeases.get(liveLease.runtimeInstanceId()));

      store.borrows.remove(borrowKey);
      for (int attempt = 0; attempt < 8 && !store.retirementTodos.isEmpty(); attempt++) {
        runGcPageAtSessionBucket(store, session, clock, request);
      }
    }

    assertTrue(store.sessions.get(session.tokenDigest()).isTombstone());
    assertEquals(AuthSlot.State.EMPTY, store.slots.get(session.slotIndex()).state());
    assertTrue(store.retirementTodos.isEmpty());
  }

  @Test
  void expiredLegacySessionWithoutBorrowsCanReleaseItsSlot() throws Exception {
    FakeStore store = new FakeStore();
    AuthSession session = gcSession(0);
    seedGcSession(store, session);
    Clock clock = Clock.fixed(Instant.ofEpochMilli(10_000), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      for (int attempt = 0; attempt < 8; attempt++) {
        runGcPageAtSessionBucket(store, session, clock, request);
        if (store.retirementTodos.isEmpty()) break;
      }
    }

    assertTrue(store.sessions.get(session.tokenDigest()).isTombstone());
    assertEquals(AuthSlot.State.EMPTY, store.slots.get(session.slotIndex()).state());
    assertTrue(store.retirementTodos.isEmpty());
  }

  @Test
  void unexpiredSessionDoesNotCreateRetirementTodo() throws Exception {
    FakeStore store = new FakeStore();
    AuthSession session = gcSession(AuthSession.DURABLE_BORROW_PROTOCOL_VERSION);
    seedGcSession(store, session);
    Clock clock = Clock.fixed(Instant.ofEpochMilli(150), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      runGcPageAtSessionBucket(store, session, clock, request);
    }

    assertEquals(AuthSession.Status.ACTIVE, store.sessions.get(session.tokenDigest()).status());
    assertNotNull(store.sessions.get(session.tokenDigest()).credentialEnvelope());
    assertEquals(AuthSlot.State.ACTIVE, store.slots.get(session.slotIndex()).state());
    assertTrue(store.retirementTodos.isEmpty());
  }

  @Test
  void persistedRuntimeFenceWaitResumesAndCompletesRetirement() throws Exception {
    FakeStore store = new FakeStore();
    AuthSession session = gcSession(0);
    AuthSession retiring = session.withStatus(AuthSession.Status.RETIRING);
    store.sessions.put(session.tokenDigest(), retiring);
    store.slots.put(session.slotIndex(), new AuthSlot(session.slotIndex(), session.slotGeneration(),
        session.sessionId(), "A".repeat(22), AuthSlot.State.RETIRING));
    AuthSessionRetirementTodo waiting = AuthSessionRetirementTodo.start(
        session, AuthSession.Status.EXPIRED)
        .withPhase(AuthSessionRetirementTodo.Phase.WAITING_FOR_RUNTIME_FENCE);
    store.retirementTodos.put(session.tokenDigest(), waiting);
    Clock clock = Clock.fixed(Instant.ofEpochMilli(10_000), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      for (int attempt = 0; attempt < 8 && !store.retirementTodos.isEmpty(); attempt++) {
        runGcPageAtSessionBucket(store, session, clock, request);
      }
    }

    assertTrue(store.sessions.get(session.tokenDigest()).isTombstone());
    assertEquals(AuthSlot.State.EMPTY, store.slots.get(session.slotIndex()).state());
    assertTrue(store.retirementTodos.isEmpty());
  }

  @Test
  void tombstonesDoNotStarveLaterSessionsWhenTheRetirementBudgetIsReached() throws Exception {
    FakeStore store = new FakeStore();
    for (int tokenIndex = 1; tokenIndex <= 5; tokenIndex++) {
      AuthSession session = gcSessionForPage(tokenIndex);
      seedGcSession(store, session);
      AuthSession tombstone = session.asTombstone(AuthSession.Status.EXPIRED);
      store.sessions.put(tombstone.tokenDigest(), tombstone);
      store.slots.put(tombstone.slotIndex(), new AuthSlot(tombstone.slotIndex(),
          tombstone.slotGeneration(), tombstone.sessionId(), "A".repeat(22),
          AuthSlot.State.RETIRING));
    }
    AuthSession laterSession = gcSessionForPage(6);
    seedGcSession(store, laterSession);
    int bucket = FakeStore.sessionBucket(gcSessionForPage(1).tokenDigest());
    store.sessionGcCheckpoint = new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(bucket, Optional.empty()), 0, 0);
    Clock clock = Clock.fixed(Instant.ofEpochMilli(300), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      AuthSessionGarbageCollector collector = new AuthSessionGarbageCollector(store, clock);
      collector.runOnePage(request).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertEquals(gcSessionForPage(4).tokenDigest(),
          store.sessionGcCheckpoint.cursor().afterTokenDigest().orElseThrow());
      collector.runOnePage(request).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS);
    }

    assertEquals(AuthSession.Status.RETIRING,
        store.sessions.get(laterSession.tokenDigest()).status());
  }

  @Test
  void expiredRuntimeFenceRetainsBorrowUntilActivationPhysicallyDrains() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    var physicalProducer = new CompletableFuture<Void>();
    var activation = new CompletableFuture<SessionIdentityLease>();
    try (var keys = keyProvider("key-1", temporary.resolve("expiry-key.bin"));
        var auth = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()),
            identities, 1);
        var login = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credentials = credentials();
        var request = RequestScope.withTimeout(Duration.ofSeconds(30));
        var gcRequest = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      var issued = auth.authenticate(credentials, login).toCompletableFuture().get();
      AuthSession session = store.sessions.values().iterator().next();
      identities.activation = activation;
      request.trackPhysicalProducer(physicalProducer);
      var resolving = auth.resolve(issued.tokenForResponse(), request).toCompletableFuture();
      assertFalse(resolving.isDone());
      AuthSessionBorrow borrow = store.borrows.values().iterator().next();
      assertEquals(AuthSessionBorrow.State.ACTIVE, borrow.state());
      AuthSessionRuntimeLease lease = store.runtimeLeases.get(borrow.runtimeInstanceId());
      Clock clock = Clock.fixed(Instant.ofEpochMilli(Math.max(session.expiresAtEpochMillis(),
          lease.leaseExpiresAtEpochMillis() + 5_001)), ZoneOffset.UTC);

      assertTrue(request.cancel());
      for (int attempt = 0; attempt < 6; attempt++) {
        runGcPageAtSessionBucket(store, session, clock, gcRequest);
      }
      assertEquals(AuthSessionRuntimeLease.State.FENCED,
          store.runtimeLeases.get(borrow.runtimeInstanceId()).state());
      assertFalse(physicalProducer.isDone());
      assertFalse(resolving.isDone());
      assertTrue(store.borrows.containsValue(borrow));
      assertEquals(AuthSessionRetirementTodo.Phase.WAITING_FOR_BORROWS,
          store.retirementTodos.get(session.tokenDigest()).phase());
      assertNotNull(store.sessions.get(session.tokenDigest()).credentialEnvelope());
      assertEquals(AuthSlot.State.RETIRING, store.slots.get(session.slotIndex()).state());

      physicalProducer.complete(null);
      activation.completeExceptionally(new IllegalStateException("activation stopped"));
      assertThrows(java.util.concurrent.ExecutionException.class, () -> resolving.get());
      assertTrue(store.borrows.isEmpty());
      for (int attempt = 0; attempt < 8 && !store.retirementTodos.isEmpty(); attempt++) {
        runGcPageAtSessionBucket(store, session, clock, gcRequest);
      }
      assertTrue(store.sessions.get(session.tokenDigest()).isTombstone());
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(session.slotIndex()).state());
      assertTrue(store.retirementTodos.isEmpty());
    } finally {
      physicalProducer.complete(null);
      activation.completeExceptionally(new IllegalStateException("test cleanup"));
    }
  }

  @Test
  void latePendingBorrowIsRevisitedAfterTheSessionTombstone() throws Exception {
    FakeStore store = new FakeStore();
    AuthSession session = gcSession(AuthSession.DURABLE_BORROW_PROTOCOL_VERSION);
    seedGcSession(store, session);
    AuthSessionBorrow latePending = gcBorrow(session, AuthSessionBorrow.State.PENDING);
    FakeStore.BorrowKey borrowKey = new FakeStore.BorrowKey(
        latePending.tokenDigest(), latePending.borrowId());
    Clock clock = Clock.fixed(Instant.ofEpochMilli(300), ZoneOffset.UTC);

    try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      runGcPageAtSessionBucket(store, session, clock, request);
      store.afterNextBorrowScan = () -> store.borrows.put(borrowKey, latePending);
      runGcPageAtSessionBucket(store, session, clock, request);
      assertEquals(AuthSessionRetirementTodo.Phase.BORROWS_DRAINED,
          store.retirementTodos.get(session.tokenDigest()).phase());
      runGcPageAtSessionBucket(store, session, clock, request);
      runGcPageAtSessionBucket(store, session, clock, request);
      assertTrue(store.sessions.get(session.tokenDigest()).isTombstone());
      assertTrue(store.retirementTodos.isEmpty());
      assertEquals(latePending, store.borrows.get(borrowKey));

      for (int attempt = 0; attempt < 8 && !store.borrows.isEmpty(); attempt++) {
        runGcPageAtSessionBucket(store, session, clock, request);
      }
    }

    assertTrue(store.borrows.isEmpty());
  }

  @Test
  void changedIdentityDomainStartsItsOwnCredentialVersionsAndNeverRevivesOldTokens() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    var control = new FakeControlStore();
    var installer = new AuthorizationBarrierInstaller(control, Clock.fixed(
        Instant.ofEpochMilli(20), ZoneOffset.UTC));
    var barriers = new TargetAuthorizationBarriers(store, "milvus", Map.of("group",
        new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, installer)));
    var configurationBarriers = new TargetConfigurationBarriers(Map.of("group",
        new TargetConfigurationBarriers.Group(DATASET, installer)));
    try (var keys = keyProvider("key-1", temporary.resolve("family-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10)); var credential = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var original = familyService(store, protector, identities, SCOPE, DATASET, "realm", barriers);
      var oldToken = original.authenticate(credential, request).toCompletableFuture().get();
      var oldAuthority = store.authorities.values().iterator().next();
      assertEquals(3, oldAuthority.credentialGeneration());
      var replacementGroups = java.util.List.of(familyGroup(SCOPE, DATASET, "replacement-realm"));
      var admin = new AuthDeploymentRegistryAdmin(store.registry);
      assertTrue(admin.reserveUpdate(1, replacementGroups, request).toCompletableFuture().get());
      var update = store.registry.current.configurationUpdate();
      var replacement = familyService(store, protector, identities, SCOPE, DATASET, "replacement-realm", barriers);
      assertAuthenticationUnavailable(replacement, credential, request);
      new AuthConfigurationUpdateExecutor(store.registry, configurationBarriers)
          .resume(update.operationSequence(), Set.of("group"), request).toCompletableFuture().get();
      assertEquals(2, store.registry.current.configurationGeneration());
      assertEquals(2, control.current().authorizationBarrierGeneration());

      identities.credentialGeneration = 1;
      var newToken = replacement.authenticate(credential, request).toCompletableFuture().get();
      var resolved = replacement.resolve(newToken.tokenForResponse(), request).toCompletableFuture().get();
      assertEquals(1, resolved.session().credentialGeneration());
      assertNotEquals(oldAuthority.subjectDigest(), resolved.session().subjectDigest());
      resolved.release().toCompletableFuture().get();
      assertEquals(oldAuthority, store.authorities.get(oldAuthority.subjectDigest()));
      assertResolutionRejected(original, oldToken, request, AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
      assertResolutionRejected(replacement, oldToken, request, AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);

      verifySameFamilyStillRejectsStaleCredentials(store, identities, replacement, credential,
          request, newToken, oldToken);
      verifyReturningDomainRequiresReauthentication(store, configurationBarriers, identities,
          original, credential, request, oldToken, oldAuthority);
    }
  }

  @Test
  void replacementFamilyFirstLoginRecoversUnknownReservationAndWaitsForEveryGroup() throws Exception {
    var store = new FakeStore();
    var scopeB = new AuthenticationScope("other", "profile");
    var datasetB = key(32, 10);
    store.registry.current = AuthDeploymentRegistry.initial("milvus", java.util.List.of(
        familyGroup(SCOPE, DATASET, "realm"), familyGroup(scopeB, datasetB, "realm")));
    var installerA = store.installer;
    var installerB = new AuthorizationBarrierInstaller(new FakeControlStore(), Clock.fixed(
        Instant.ofEpochMilli(20), ZoneOffset.UTC));
    var barriersA = new TargetAuthorizationBarriers(store, "milvus", Map.of("group",
        new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, installerA)));
    var barriersB = new TargetAuthorizationBarriers(store, "milvus", Map.of("other",
        new TargetAuthorizationBarriers.Group("hbase-provider", scopeB, datasetB, installerB)));
    var configurationA = new TargetConfigurationBarriers(Map.of("group",
        new TargetConfigurationBarriers.Group(DATASET, installerA)));
    var configurationB = new TargetConfigurationBarriers(Map.of("other",
        new TargetConfigurationBarriers.Group(datasetB, installerB)));
    var identities = new FakeIdentityManager();
    try (var keys = keyProvider("key-1", temporary.resolve("family-recovery-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10)); var credential = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var bothBarriers = new TargetAuthorizationBarriers(store, "milvus", Map.of(
          "group", new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, installerA),
          "other", new TargetAuthorizationBarriers.Group("hbase-provider", scopeB, datasetB, installerB)));
      var old = familyService(store, protector, identities, SCOPE, DATASET, "realm", bothBarriers)
          .authenticate(credential, request).toCompletableFuture().get();
      var previousAuthorities = Map.copyOf(store.authorities);
      var admin = new AuthDeploymentRegistryAdmin(store.registry);
      var replacements = java.util.List.of(familyGroup(SCOPE, DATASET, "replacement-realm"),
          familyGroup(scopeB, datasetB, "replacement-realm"));
      assertTrue(admin.reserveUpdate(1, replacements, request).toCompletableFuture().get());
      long sequence = store.registry.current.configurationUpdate().operationSequence();
      new AuthConfigurationUpdateExecutor(store.registry, configurationA)
          .resume(sequence, Set.of("group"), request).toCompletableFuture().get();
      assertEquals(1, store.registry.current.configurationGeneration());
      assertFalse(admin.reserveUpdate(1, replacements, request).toCompletableFuture().get());
      new AuthConfigurationUpdateExecutor(store.registry, configurationB)
          .resume(sequence, Set.of("other"), request).toCompletableFuture().get();

      identities.credentialGeneration = 1;
      var a = localFamilyService(store, protector, identities, SCOPE, DATASET, barriersA, configurationA);
      var b = localFamilyService(store, protector, identities, scopeB, datasetB, barriersB, configurationB);
      recoverReplacementFamilyAcrossGroups(store, a, b, credential, request);
      previousAuthorities.forEach((digest, authority) -> assertEquals(authority, store.authorities.get(digest)));
      var token = a.authenticate(credential, request).toCompletableFuture().get();
      var resolved = a.resolve(token.tokenForResponse(), request).toCompletableFuture().get();
      resolved.release().toCompletableFuture().get();
      assertResolutionRejected(a, old, request, AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
    }
  }

  @Test
  void heldBorrowRevalidationAvoidsNewBorrowAndRejectsRevocationDuringAccessCheck() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    identities.enableRevalidation = true;
    try (var keys = keyProvider("key-1", temporary.resolve("held-revalidation-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()), identities, 4);
      var issued = service.authenticate(credential, request).toCompletableFuture().get();
      var held = service.resolve(issued.tokenForResponse(), request).toCompletableFuture().get();
      assertEquals(1, store.borrows.size());
      int initialActivations = identities.activations;
      int createsBefore = store.borrowCreates;
      int admissionsBefore = store.borrowAdmissions;
      int releasesBefore = store.borrowReleases;
      service.revalidateHeldIdentity(held, request).toCompletableFuture().get();
      assertEquals(initialActivations, identities.activations);
      assertEquals(createsBefore, store.borrowCreates);
      assertEquals(admissionsBefore, store.borrowAdmissions);
      assertEquals(releasesBefore, store.borrowReleases);
      assertEquals(1, store.borrows.size());
      assertEquals(1, identities.revalidations);

      identities.revalidation = new CompletableFuture<>();
      var inFlight = service.revalidateHeldIdentity(held, request).toCompletableFuture();
      assertFalse(inFlight.isDone());
      store.sessions.remove(held.session().tokenDigest());
      identities.revalidation.complete(null);
      var revoked = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> inFlight.get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
          ((AuthSessionException) revoked.getCause()).reason());
      assertEquals(1, store.borrows.size());
      held.release().toCompletableFuture().get();
      assertTrue(store.borrows.isEmpty());
      service.close();
    }
  }

  @Test
  void heldBorrowRevalidationFailsClosedAfterReleaseAndOnBackendDenial() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    identities.enableRevalidation = true;
    try (var keys = keyProvider("key-1", temporary.resolve("held-denial-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()), identities, 4);
      var issued = service.authenticate(credential, request).toCompletableFuture().get();
      var held = service.resolve(issued.tokenForResponse(), request).toCompletableFuture().get();
      identities.revalidation = CompletableFuture.failedFuture(
          new BackendIdentityException(BackendIdentityException.Reason.INSUFFICIENT_PERMISSION));
      var denied = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> service.revalidateHeldIdentity(held, request).toCompletableFuture().get());
      assertEquals(AuthSessionException.Reason.PERMISSION_DENIED,
          ((AuthSessionException) denied.getCause()).reason());
      held.release().toCompletableFuture().get();
      var released = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> service.revalidateHeldIdentity(held, request).toCompletableFuture().get());
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) released.getCause()).reason());
      service.close();
    }
  }

  @Test
  void heldBorrowCannotValidateAfterReleaseRacesWithAccessCheck() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    identities.enableRevalidation = true;
    try (var keys = keyProvider("key-1", temporary.resolve("held-release-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()), identities, 4);
      var issued = service.authenticate(credential, request).toCompletableFuture().get();
      var held = service.resolve(issued.tokenForResponse(), request).toCompletableFuture().get();
      identities.revalidation = new CompletableFuture<>();
      var checking = service.revalidateHeldIdentity(held, request).toCompletableFuture();
      assertFalse(checking.isDone());
      held.release().toCompletableFuture().get();
      identities.revalidation.complete(null);
      var released = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> checking.get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) released.getCause()).reason());
      service.close();
    }
  }

  @Test
  void heldBorrowCannotValidateAfterRetirementRacesWithAccessCheck() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    identities.enableRevalidation = true;
    try (var keys = keyProvider("key-1", temporary.resolve("held-retire-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()), identities, 4);
      var issued = service.authenticate(credential, request).toCompletableFuture().get();
      var held = service.resolve(issued.tokenForResponse(), request).toCompletableFuture().get();
      identities.revalidation = new CompletableFuture<>();
      var checking = service.revalidateHeldIdentity(held, request).toCompletableFuture();
      assertFalse(checking.isDone());
      held.retire().toCompletableFuture().get();
      identities.revalidation.complete(null);
      var retired = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> checking.get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) retired.getCause()).reason());
      held.release().toCompletableFuture().get();
      service.close();
    }
  }

  @Test
  void missingHeldDurableBorrowPreventsRevalidation() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    identities.enableRevalidation = true;
    try (var keys = keyProvider("key-1", temporary.resolve("held-missing-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()), identities, 4);
      var issued = service.authenticate(credential, request).toCompletableFuture().get();
      var held = service.resolve(issued.tokenForResponse(), request).toCompletableFuture().get();
      store.borrows.clear();
      var absent = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> service.revalidateHeldIdentity(held, request).toCompletableFuture().get());
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) absent.getCause()).reason());
      assertEquals(0, identities.revalidations);
      held.release().toCompletableFuture().get();
      service.close();
    }
  }

  @Test
  void experimentalSubjectV1TokenFailsClosedAndRequiresReauthentication() throws Exception {
    var store = new FakeStore();
    var identities = new FakeIdentityManager();
    try (var keys = keyProvider("key-1", temporary.resolve("subject-v1-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10)); var credential = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()), identities, 4);
      var original = service.authenticate(credential, request).toCompletableFuture().get();
      var session = store.sessions.values().iterator().next();
      var authority = store.authorities.remove(session.subjectDigest());
      var legacyDigest = ByteKey.copyOf(java.util.HexFormat.of().parseHex(
          "71a3ca62fc917fbc5e735f8bde003d198f1f11b341e94a451dd49807f4512217"));
      var legacy = new AuthSession(session.sessionId(), session.tokenDigest(), legacyDigest,
          session.trustDomain(), session.providerId(), session.scope(), session.datasetDigest(),
          session.credentialGeneration(), session.authorizationGeneration(), session.createdAtEpochMillis(),
          session.expiresAtEpochMillis(), session.slotIndex(), session.slotGeneration(), session.status(),
          session.credentialEnvelope());
      store.sessions.put(legacy.tokenDigest(), legacy);
      store.authorities.put(legacyDigest, new SubjectAuthority(legacyDigest, authority.trustDomain(),
          authority.providerId(), authority.scope(), authority.credentialGeneration(),
          authority.authorizationGeneration(), authority.state(), authority.revocationTargets(),
          authority.revocationOperationId(), authority.revocationOperationSequence(),
          authority.revocationConfigurationGeneration()));
      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> service.resolve(original.tokenForResponse(), request).toCompletableFuture().get());
      assertEquals(AuthSessionException.Reason.PERMISSION_DENIED, ((AuthSessionException) failure.getCause()).reason());
      assertEquals(1, identities.releasedIdentityLeases);
      var fresh = service.authenticate(credential, request).toCompletableFuture().get();
      var resolved = service.resolve(fresh.tokenForResponse(), request).toCompletableFuture().get();
      assertNotEquals(legacyDigest, resolved.session().subjectDigest());
      resolved.release().toCompletableFuture().get();
      assertResolutionRejected(service, original, request, AuthSessionException.Reason.PERMISSION_DENIED);
    }
  }

  @Test
  void localServicesCooperativelyRecoverConfigurationBarriers() throws Exception {
    var store = new FakeStore();
    var scopeB = new AuthenticationScope("other", "profile");
    var datasetB = key(32, 10);
    var digestA = key(32, 20);
    var digestB = key(32, 21);
    var groupA = new AuthDeploymentRegistry.Group("group", "hbase-provider", "realm", "profile",
        DATASET, digestA, true);
    var groupB = new AuthDeploymentRegistry.Group("other", "hbase-provider", "realm", "profile",
        datasetB, digestB, true);
    var registry = new FakeDeploymentRegistry(AuthDeploymentRegistry.initial("milvus", java.util.List.of(groupA, groupB))
        .beginConfigurationUpdate(java.util.List.of(groupA)));
    var fixedClock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
    var installerA = new AuthorizationBarrierInstaller(new FakeControlStore(), fixedClock);
    var installerB = new AuthorizationBarrierInstaller(new FakeControlStore(), fixedClock);
    var revocationA = new TargetAuthorizationBarriers(store, "milvus", Map.of("group",
        new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, installerA)));
    var revocationB = new TargetAuthorizationBarriers(store, "milvus", Map.of("other",
        new TargetAuthorizationBarriers.Group("hbase-provider", scopeB, datasetB, installerB)));
    var configurationA = new TargetConfigurationBarriers(Map.of("group",
        new TargetConfigurationBarriers.Group(DATASET, installerA)));
    var configurationB = new TargetConfigurationBarriers(Map.of("other",
        new TargetConfigurationBarriers.Group(datasetB, installerB)));
    try (var keys = keyProvider("key-1", temporary.resolve("configuration-recovery-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var a = new AuthSessionService(store, protector, new FakeIdentityManager(), "milvus", "hbase-provider",
          SCOPE, DATASET, Duration.ofMinutes(5), 4, Clock.systemUTC(), new SecureRandom(),
          registry, revocationA, "realm", digestA, Set.of("group"), configurationA);
      var b = new AuthSessionService(store, protector, new FakeIdentityManager(), "milvus", "hbase-provider",
          scopeB, datasetB, Duration.ofMinutes(5), 4, Clock.systemUTC(), new SecureRandom(),
          registry, revocationB, "realm", digestB, Set.of("other"), configurationB);
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> a.resumePendingDeploymentRevocation(request).toCompletableFuture().get());
      assertEquals(1, registry.current.configurationGeneration());
      assertTrue(registry.current.configurationUpdate().targets().getFirst().installed());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> a.readAuthConfiguration(request).toCompletableFuture().get());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> b.resumePendingDeploymentRevocation(request).toCompletableFuture().get());
      assertEquals(2, registry.current.configurationGeneration());
      assertEquals(java.util.List.of(groupA), registry.current.groups());
      assertEquals(2, a.readAuthConfiguration(request).toCompletableFuture().get().revision());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> b.readAuthConfiguration(request).toCompletableFuture().get());
    }
  }

  @Test
  void independentGroupServicesResumeOnlyTheirOwnRegisteredBarriers() throws Exception {
    var store = new FakeStore();
    var scopeB = new AuthenticationScope("other", "profile");
    var datasetB = key(32, 10);
    var digestA = key(32, 20);
    var digestB = key(32, 21);
    var groupA = new AuthDeploymentRegistry.Group("group", "hbase-provider", "realm", "profile",
        DATASET, digestA, true);
    var groupB = new AuthDeploymentRegistry.Group("other", "hbase-provider", "realm", "profile",
        datasetB, digestB, true);
    var registry = new FakeDeploymentRegistry(AuthDeploymentRegistry.initial("milvus", java.util.List.of(groupA, groupB)));
    var fixedClock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
    var installerA = new AuthorizationBarrierInstaller(new FakeControlStore(), fixedClock);
    var installerB = new AuthorizationBarrierInstaller(new FakeControlStore(), fixedClock);
    var barriersA = new TargetAuthorizationBarriers(store, "milvus", Map.of("group",
        new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, installerA)));
    var barriersB = new TargetAuthorizationBarriers(store, "milvus", Map.of("other",
        new TargetAuthorizationBarriers.Group("hbase-provider", scopeB, datasetB, installerB)));
    try (var keys = keyProvider("key-1", temporary.resolve("independent-group-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var a = new AuthSessionService(store, protector, new FakeIdentityManager(), "milvus", "hbase-provider",
          SCOPE, DATASET, Duration.ofMinutes(5), 4, Clock.systemUTC(), new SecureRandom(),
          registry, barriersA, "realm", digestA, Set.of("group"),
          new TargetConfigurationBarriers(Map.of("group", new TargetConfigurationBarriers.Group(DATASET,
              installerA))));
      var b = new AuthSessionService(store, protector, new FakeIdentityManager(), "milvus", "hbase-provider",
          scopeB, datasetB, Duration.ofMinutes(5), 4, Clock.systemUTC(), new SecureRandom(),
          registry, barriersB, "realm", digestB, Set.of("other"),
          new TargetConfigurationBarriers(Map.of("other", new TargetConfigurationBarriers.Group(datasetB,
              installerB))));
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> a.authenticate(credential, request).toCompletableFuture().get());
      assertTrue(registry.current.revocation().targets().get(0).installed());
      assertFalse(registry.current.revocation().targets().get(1).installed());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> b.resumePendingDeploymentRevocation(request).toCompletableFuture().get());
      assertFalse(registry.current.revocation().targets().get(0).released());
      a.resumePendingDeploymentRevocation(request).toCompletableFuture().get();
      var token = a.authenticate(credential, request).toCompletableFuture().get();
      var resolved = a.resolve(token.tokenForResponse(), request).toCompletableFuture().get();
      resolved.release().toCompletableFuture().get();
    }
  }

  @Test
  void deploymentRotationBlocksBothGroupsUntilTheirBarriersComplete() throws Exception {
    var store = new FakeStore();
    var profileB = new AuthenticationScope("other", "profile");
    var datasetB = key(32, 10);
    var digestA = key(32, 20);
    var digestB = key(32, 21);
    var groupA = new AuthDeploymentRegistry.Group("group", "hbase-provider", "realm", "profile",
        DATASET, digestA, true);
    var groupB = new AuthDeploymentRegistry.Group("other", "hbase-provider", "realm", "profile",
        datasetB, digestB, true);
    var registry = new FakeDeploymentRegistry(AuthDeploymentRegistry.initial("milvus", java.util.List.of(groupA, groupB)));
    var controlA = new FakeControlStore();
    var controlB = new FakeControlStore();
    var fixedClock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
    var barriers = new TargetAuthorizationBarriers(store, "milvus", Map.of(
        "group", new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET,
            new AuthorizationBarrierInstaller(controlA, fixedClock)),
        "other", new TargetAuthorizationBarriers.Group("hbase-provider", profileB, datasetB,
            new AuthorizationBarrierInstaller(controlB, fixedClock))));
    var identitiesA = new FakeIdentityManager();
    var identitiesB = new FakeIdentityManager();
    try (var keys = keyProvider("key-1", temporary.resolve("deployment-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var credential = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var a = new AuthSessionService(store, protector, identitiesA, "milvus", "hbase-provider",
          SCOPE, DATASET, Duration.ofMinutes(5), 4, Clock.systemUTC(), new SecureRandom(),
          registry, barriers, "realm", digestA);
      var b = new AuthSessionService(store, protector, identitiesB, "milvus", "hbase-provider",
          profileB, datasetB, Duration.ofMinutes(5), 4, Clock.systemUTC(), new SecureRandom(),
          registry, barriers, "realm", digestB);
      var oldA = a.authenticate(credential, request).toCompletableFuture().get();
      var oldB = b.authenticate(credential, request).toCompletableFuture().get();
      identitiesA.credentialGeneration = 4;
      controlB.holdNextCas = true;
      var rotation = a.authenticate(credential, request).toCompletableFuture();
      assertFalse(rotation.isDone());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> a.resolve(oldA.tokenForResponse(), request).toCompletableFuture().get());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> b.resolve(oldB.tokenForResponse(), request).toCompletableFuture().get());
      controlB.completeHeldCas();
      var replacement = rotation.get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> a.resolve(oldA.tokenForResponse(), request).toCompletableFuture().get());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> b.resolve(oldB.tokenForResponse(), request).toCompletableFuture().get());
      var resolved = a.resolve(replacement.tokenForResponse(), request).toCompletableFuture().get();
      resolved.release().toCompletableFuture().get();
    }
  }

  @Test
  void authStatusConfigurationMustMatchThePersistedBridge() throws Exception {
    var store = new FakeStore();
    var digest = CONFIGURATION;
    var group = store.registry.current.groups().getFirst();
    store.registry.current = new AuthDeploymentRegistry("milvus", 7, 9, java.util.List.of(group), null);
    try (var keys = keyProvider("key-1", temporary.resolve("status-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()),
          new FakeIdentityManager(), 1);
      assertEquals(7, service.readAuthConfiguration(request).toCompletableFuture().get().revision());
      var disabledGroup = new AuthDeploymentRegistry.Group("group", "hbase-provider", "realm", "profile",
          DATASET, digest, false);
      store.registry.current = new AuthDeploymentRegistry("milvus", 8, 10,
          java.util.List.of(disabledGroup), null);
      var disabled = service.readAuthConfiguration(request).toCompletableFuture().get();
      assertFalse(disabled.enabled());
      assertEquals(8, disabled.revision());
      for (var invalid : java.util.List.of(
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "hbase-provider", "realm", "profile", DATASET, key(32, 78), true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "other", "hbase-provider", "realm", "profile", DATASET, digest, true))),
          AuthDeploymentRegistry.initial("other-trust", java.util.List.of(group)))) {
        store.registry.current = invalid;
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> service.readAuthConfiguration(request).toCompletableFuture().get());
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) failure.getCause()).reason());
      }
      store.registry.current = null;
      var missing = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> service.readAuthConfiguration(request).toCompletableFuture().get());
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) missing.getCause()).reason());
    }
  }

  @Test
  void registryBindingMustMatchBeforeAuthenticationCanChangeAuthority() throws Exception {
    var store = new FakeStore();
    var initial = store.registry.current;
    var binding = initial.groups().getFirst();
    try (var keys = keyProvider("key-1", temporary.resolve("registry-binding-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(3)); var credentials = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()),
          new FakeIdentityManager(), 1);
      for (var invalid : new AuthDeploymentRegistry[] {
          null,
          AuthDeploymentRegistry.initial("other-trust", java.util.List.of(binding)),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "other", "hbase-provider", "realm", "profile", DATASET, CONFIGURATION, true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "other-provider", "realm", "profile", DATASET, CONFIGURATION, true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "hbase-provider", "other-realm", "profile", DATASET, CONFIGURATION, true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "hbase-provider", "realm", "other-profile", DATASET, CONFIGURATION, true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "hbase-provider", "realm", "profile", key(32, 10), CONFIGURATION, true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "hbase-provider", "realm", "profile", DATASET, key(32, 78), true))),
          AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
              "group", "hbase-provider", "realm", "profile", DATASET, CONFIGURATION, false)))}) {
        store.registry.current = invalid;
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> service.authenticate(credentials, request).toCompletableFuture().get());
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) failure.getCause()).reason());
        assertEquals(invalid, store.registry.current);
        assertTrue(store.authorities.isEmpty());
        assertTrue(store.sessions.isEmpty());
        assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      }
      store.registry.current = initial;
      var issued = service.authenticate(credentials, request).toCompletableFuture().get();
      assertEquals(AuthorizationRevocation.State.COMPLETED, store.registry.current.revocation().state());
      assertEquals(43, issued.tokenForResponse().length());
    }
  }

  @Test
  void unknownCredentialGenerationRejectsSessionAndReleasesItsResources() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    identities.authentication = CompletableFuture.completedFuture(
        AuthorizedBackendIdentity.withUnknownCredentialGeneration(
            "hbase-provider", "milvus-service", "opaque-context", SCOPE, Set.of("group")));
    try (var keys = keyProvider("key-1", temporary.resolve("unknown-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(3));
        var credentials = credentials()) {
      var service = service(store, new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom()),
          identities, 1);
      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> service.authenticate(credentials, request).toCompletableFuture().get());
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) failure.getCause()).reason());
      assertTrue(store.sessions.isEmpty());
      assertTrue(store.authorities.isEmpty());
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertEquals(1, identities.discardedIdentities);
      assertEquals(0, identities.restorableVerifications);
    }
  }

  @Test
  void authenticatesPersistsOnlyDigestAndEnvelopeAndResolvesOnAnotherReplica() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      FakeIdentityManager firstIdentities = new FakeIdentityManager();
      AuthSessionService firstReplica = service(store, protector, firstIdentities, 2);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = firstReplica.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      assertEquals(1, store.sessions.size());
      AuthSession persisted = store.sessions.values().iterator().next();
      assertEquals(AuthSession.Status.ACTIVE, persisted.status());
      assertEquals(AuthSession.DURABLE_BORROW_PROTOCOL_VERSION,
          persisted.borrowProtocolVersion());
      assertEquals(AuthSlot.State.ACTIVE, store.slots.get(persisted.slotIndex()).state());
      assertFalse(persisted.credentialEnvelope().toString().contains("password"));
      assertEquals(1, firstIdentities.restorableVerifications);

      AuthSession legacy = asLegacyBorrowProtocol(persisted);
      store.sessions.put(legacy.tokenDigest(), legacy);
      assertEquals(0, legacy.borrowProtocolVersion());

      FakeIdentityManager secondIdentities = new FakeIdentityManager();
      AuthSessionService secondReplica = service(store, protector, secondIdentities, 2);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var resolved = secondReplica.resolve(issued.tokenForResponse(), request)
            .toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals("milvus-service", resolved.identity().subject());
        assertEquals(legacy.subjectDigest(), resolved.session().subjectDigest());
        assertEquals(1, store.borrows.size(),
            "resolving a legacy session must still persist an active borrow");
        AuthSessionBorrow activeBorrow = store.borrows.values().iterator().next();
        assertEquals(AuthSessionBorrow.State.ACTIVE, activeBorrow.state());
        assertEquals(AuthSessionRuntimeLease.State.ACTIVE,
            store.runtimeLeases.get(activeBorrow.runtimeInstanceId()).state());
        resolved.release().toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS);
        resolved.release().toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      assertEquals(1, secondIdentities.activations);
      assertEquals(1, secondIdentities.releasedIdentityLeases);
      assertTrue(store.borrows.isEmpty());
      assertEquals(0, secondIdentities.providerCloses,
          "releasing one request identity must not close the shared provider");
      assertTrue(issued.toString().contains("redacted"));
    }
  }

  @Test
  void globallyBoundedSlotsRejectASecondReplicaAndBackendFailureReleasesReservation()
      throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService first = service(store, protector, new FakeIdentityManager(), 1);
      AuthSessionService second = service(store, protector, new FakeIdentityManager(), 1);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = first.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        var rejected = second.authenticate(credentials, request).toCompletableFuture();
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> rejected.get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.RESOURCE_LIMIT,
            ((AuthSessionException) failure.getCause()).reason());
      }
      assertEquals(1, store.slots.size());
      assertEquals(AuthSlot.State.ACTIVE, store.slots.get(0).state());

      // Expire/retire the existing slot so an invalid login can reserve it and prove cleanup.
      AuthSlot active = store.slots.get(0);
      AuthSlot retiring = new AuthSlot(0, active.generation(), active.sessionId(),
          active.operationId(), AuthSlot.State.RETIRING);
      store.slots.put(0, retiring);
      store.sessions.clear();
      store.slots.put(0, new AuthSlot(0, retiring.generation(), null, null, AuthSlot.State.EMPTY));

      FakeIdentityManager bad = new FakeIdentityManager();
      bad.rejectCredentials = true;
      AuthSessionService invalidLogin = service(store, protector, bad, 1);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> invalidLogin.authenticate(credentials, request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof AuthSessionException);
      }
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertFalse(store.slots.get(0).sessionId() != null);
      assertTrue(issued.tokenForResponse().length() == 43);
    }
  }

  @Test
  void undeliveredTokenCleanupRetiresOnlyItsSessionAndSlotGeneration() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, new FakeIdentityManager(), 1);
      AuthSessionService.IssuedToken first;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        first = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      AuthSlot firstSlot = store.slots.get(0);
      assertEquals(AuthSlot.State.ACTIVE, firstSlot.state());
      assertEquals(1, store.sessions.size());

      auth.discardUndelivered(first).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(store.sessions.isEmpty());
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertEquals(firstSlot.generation(), store.slots.get(0).generation());

      AuthSessionService.IssuedToken second;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        second = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      AuthSlot secondSlot = store.slots.get(0);
      assertEquals(AuthSlot.State.ACTIVE, secondSlot.state());
      assertTrue(secondSlot.generation() > firstSlot.generation());
      AuthSession secondSession = store.sessions.values().iterator().next();

      auth.discardUndelivered(first).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertEquals(AuthSlot.State.ACTIVE, store.slots.get(0).state());
      assertEquals(secondSlot.generation(), store.slots.get(0).generation());
      assertEquals(1, store.sessions.size());
      assertEquals(secondSession, store.sessions.values().iterator().next());

      auth.discardUndelivered(second).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(store.sessions.isEmpty());
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertEquals(secondSlot.generation(), store.slots.get(0).generation());
    }
  }

  @Test
  void undeliveredCleanupRetainsTheSlotWhenTheSessionIdentityIsUncertain() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, new FakeIdentityManager(), 1);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      AuthSession active = store.sessions.values().iterator().next();
      AuthSession mismatched = new AuthSession(key(16, 0), active.tokenDigest(),
          active.subjectDigest(), active.trustDomain(), active.providerId(), active.scope(),
          active.datasetDigest(), active.credentialGeneration(), active.authorizationGeneration(),
          active.createdAtEpochMillis(), active.expiresAtEpochMillis(), active.slotIndex(),
          active.slotGeneration(), active.status(), active.credentialEnvelope());
      store.sessions.put(active.tokenDigest(), mismatched);

      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> auth.discardUndelivered(issued).toCompletableFuture()
              .get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) failure.getCause()).reason());
      assertEquals(AuthSlot.State.RETIRING, store.slots.get(0).state());
      assertEquals(mismatched, store.sessions.get(active.tokenDigest()));
    }
  }

  @Test
  void failedRestorableVerificationDiscardsIdentityAndReleasesSlot() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    identities.restorableFailure = new BackendIdentityException(
        BackendIdentityException.Reason.RESOURCE_LIMIT);
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"));
        RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
        var credentials = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, identities, 1);
      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> auth.authenticate(credentials, request).toCompletableFuture()
              .get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSessionException.Reason.RESOURCE_LIMIT,
          ((AuthSessionException) failure.getCause()).reason());
      assertEquals(1, identities.discardedIdentities);
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertTrue(store.sessions.isEmpty());

      identities.restorableFailure = null;
      assertTrue(auth.authenticate(credentials, request).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS).tokenForResponse().length() > 0);
      assertEquals(AuthSlot.State.ACTIVE, store.slots.get(0).state());
    }
  }

  @Test
  void synchronousRestorableFailureDiscardsIdentityAndReleasesSlot() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    identities.throwRestorable = true;
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"));
        RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
        var credentials = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, identities, 1);
      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> auth.authenticate(credentials, request).toCompletableFuture()
              .get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof IllegalStateException);
      assertEquals(1, identities.discardedIdentities);
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertTrue(store.sessions.isEmpty());
      identities.throwRestorable = false;
      auth.authenticate(credentials, request).toCompletableFuture()
          .get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertEquals(AuthSlot.State.ACTIVE, store.slots.get(0).state());
    }
  }

  @Test
  void cancelledRpcReleasesReservationAfterRealProducerDrains() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    identities.authentication = new CompletableFuture<>();
    var producer = new CompletableFuture<Void>();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"));
        RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, identities, 1);
      request.trackPhysicalProducer(producer);
      var handler = new AuthenticateRpcHandler(auth,
          ignored -> CompletableFuture.completedFuture(Rpc.ResponseHeader.getDefaultInstance()), () -> request);
      var observerCalled = new AtomicBoolean();
      handler.accept(Rpc.AuthenticateRequest.newBuilder()
          .setName("milvus-service").setPassword("password-1").build(),
          new StreamObserver<>() {
            @Override public void onNext(Rpc.AuthenticateResponse value) { observerCalled.set(true); }
            @Override public void onError(Throwable failure) { observerCalled.set(true); }
            @Override public void onCompleted() { observerCalled.set(true); }
          });
      AuthSlot reserved = store.slots.get(0);
      assertEquals(AuthSlot.State.RESERVED, reserved.state());
      request.cancel();
      identities.authentication.completeExceptionally(new BackendIdentityException(
          BackendIdentityException.Reason.INVALID_CREDENTIALS));
      assertFalse(request.cleanupCompletion().toCompletableFuture().isDone());
      assertEquals(reserved, store.slots.get(0));

      producer.complete(null);
      request.cleanupOutcomeCompletion().toCompletableFuture()
          .get(1, java.util.concurrent.TimeUnit.SECONDS);
      assertFalse(observerCalled.get());
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
      assertEquals(reserved.generation(), store.slots.get(0).generation());
      identities.authentication = null;
      try (RequestScope retry = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        auth.authenticate(credentials, retry).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      assertEquals(AuthSlot.State.ACTIVE, store.slots.get(0).state());
      assertTrue(store.slots.get(0).generation() > reserved.generation());
    } finally {
      producer.complete(null);
    }
  }

  @Test
  void cancelledAuthenticationKeepsItsSlotUntilPhysicalProducersDrain() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    identities.authentication = new CompletableFuture<>();
    var producer = new CompletableFuture<Void>();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"));
        RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
        var credentials = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, identities, 1);
      request.trackPhysicalProducer(producer);
      var result = auth.authenticate(credentials, request).toCompletableFuture();
      assertEquals(AuthSlot.State.RESERVED, store.slots.get(0).state());

      request.cancel();
      identities.authentication.completeExceptionally(new BackendIdentityException(
          BackendIdentityException.Reason.INVALID_CREDENTIALS));
      assertFalse(result.isDone());
      assertEquals(AuthSlot.State.RESERVED, store.slots.get(0).state());

      producer.complete(null);
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> result.get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSlot.State.EMPTY, store.slots.get(0).state());
    } finally {
      producer.complete(null);
    }
  }

  @Test
  void unknownSessionWriteOutcomeKeepsTheGlobalSlotReserved() throws Exception {
    FakeStore store = new FakeStore();
    store.failSessionCreateWithoutWriting = true;
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, new FakeIdentityManager(), 1);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> auth.authenticate(credentials, request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof AuthSessionException);
      }
      assertEquals(AuthSlot.State.RESERVED, store.slots.get(0).state());
      assertTrue(store.sessions.isEmpty());
    }
  }

  @Test
  void revokedAuthorityRejectsAnOtherwiseActiveToken() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService auth = service(store, protector, new FakeIdentityManager(), 2);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      SubjectAuthority authority = store.authorities.values().iterator().next();
      store.authorities.put(authority.subjectDigest(), new SubjectAuthority(authority.subjectDigest(),
          authority.trustDomain(), authority.providerId(), authority.scope(),
          authority.credentialGeneration(), authority.authorizationGeneration() + 1,
          SubjectAuthority.State.REVOKED));
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> auth.resolve(issued.tokenForResponse(), request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
            ((AuthSessionException) failure.getCause()).reason());
      }
    }
  }

  @Test
  void credentialRotationInstallsDurableGroupBarrierBeforeNewSessionIsIssued() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      FakeIdentityManager identities = new FakeIdentityManager();
      FakeControlStore commitControl = new FakeControlStore();
      AuthSessionService auth = service(store, protector, identities, 2,
          new AuthorizationBarrierInstaller(commitControl, Clock.fixed(
              Instant.ofEpochMilli(10), ZoneOffset.UTC)));
      AuthSessionService.IssuedToken previous;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        previous = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      var initialOperation = store.registry.current.revocation();
      assertEquals(AuthorizationRevocation.State.COMPLETED, initialOperation.state());
      assertEquals(1, initialOperation.targets().getFirst().barrierGeneration());
      assertTrue(initialOperation.targets().getFirst().installed());
      assertTrue(initialOperation.targets().getFirst().released());
      var initialAuthority = store.authorities.values().iterator().next();
      assertEquals(2, initialAuthority.authorizationGeneration());
      assertEquals(initialOperation.operationId(), initialAuthority.revocationOperationId());
      assertEquals(initialOperation.operationSequence(), initialAuthority.revocationOperationSequence());
      assertEquals(1, initialAuthority.revocationConfigurationGeneration());
      assertEquals(1, commitControl.current().authorizationBarrierGeneration());

      identities.credentialGeneration = 4;
      AuthSessionService.IssuedToken rotated;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        rotated = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      SubjectAuthority authority = store.authorities.values().iterator().next();
      assertEquals(SubjectAuthority.State.ACTIVE, authority.state());
      assertEquals(4, authority.credentialGeneration());
      assertEquals(3, authority.authorizationGeneration());
      assertTrue(authority.revocationTargets().isEmpty());
      assertEquals(2, commitControl.current().authorizationBarrierGeneration());
      assertEquals(4, store.sessions.values().stream()
          .filter(session -> session.status() == AuthSession.Status.ACTIVE)
          .filter(session -> session.credentialGeneration() == 4)
          .findFirst().orElseThrow().credentialGeneration());

      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> auth.resolve(previous.tokenForResponse(), request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
            ((AuthSessionException) failure.getCause()).reason());
      }
      assertEquals(43, rotated.tokenForResponse().length());
    }
  }

  @Test
  void failedBarrierInstallationIsRecoveredByAnotherRuntimeFromTheSameRegistry()
      throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      FakeIdentityManager identities = new FakeIdentityManager();
      var commitControl = new FakeControlStore();
      var installer = new AuthorizationBarrierInstaller(commitControl, Clock.fixed(
          Instant.ofEpochMilli(10), ZoneOffset.UTC));
      AuthSessionService first = service(store, protector, identities, 2, installer);
      AuthSessionService.IssuedToken previous;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        previous = first.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      identities.credentialGeneration = 4;
      commitControl.failNextCas = true;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> first.authenticate(credentials, request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) failure.getCause()).reason());
      }
      SubjectAuthority pending = store.authorities.values().iterator().next();
      assertEquals(SubjectAuthority.State.REVOKING, pending.state());
      assertEquals(2, pending.revocationTargets().getFirst().barrierGeneration());
      var operation = store.registry.current.revocation();
      assertEquals(AuthorizationRevocation.State.INSTALLING, operation.state());
      assertEquals(pending.revocationOperationId(), operation.operationId());
      assertEquals(store.registry.current.configurationGeneration(), pending.revocationConfigurationGeneration());
      assertEquals(2, operation.targets().getFirst().barrierGeneration());
      assertFalse(operation.targets().getFirst().installed());

      AuthSessionService recovering = service(store, protector, identities, 2, installer);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        recovering.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      SubjectAuthority recovered = store.authorities.values().iterator().next();
      assertEquals(SubjectAuthority.State.ACTIVE, recovered.state());
      assertEquals(4, recovered.credentialGeneration());
      assertEquals(operation.operationId(), store.registry.current.revocation().operationId());
      assertEquals(AuthorizationRevocation.State.COMPLETED, store.registry.current.revocation().state());
      assertTrue(store.registry.current.revocation().targets().getFirst().released());
      assertEquals(2, commitControl.current().authorizationBarrierGeneration());
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> recovering.resolve(previous.tokenForResponse(), request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
            ((AuthSessionException) failure.getCause()).reason());
      }
    }
  }

  @Test
  void rotationResumesAfterAnUnknownAuthorityWriteAtEveryPersistedPhase() throws Exception {
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      for (int failedWrite = 1; failedWrite <= 4; failedWrite++) {
        FakeStore store = new FakeStore();
        FakeIdentityManager identities = new FakeIdentityManager();
        FakeControlStore control = new FakeControlStore();
        var installer = new AuthorizationBarrierInstaller(control, Clock.fixed(
            Instant.ofEpochMilli(10), ZoneOffset.UTC));
        AuthSessionService first = service(store, protector, identities, 3, installer);
        AuthSessionService.IssuedToken oldToken;
        try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
            var credentials = credentials()) {
          oldToken = first.authenticate(credentials, request).toCompletableFuture()
              .get(3, java.util.concurrent.TimeUnit.SECONDS);
        }

        identities.credentialGeneration = 4;
        store.failAuthorityCasAfterWrite = failedWrite;
        try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
            var credentials = credentials()) {
          assertThrows(java.util.concurrent.ExecutionException.class,
              () -> first.authenticate(credentials, request).toCompletableFuture()
                  .get(3, java.util.concurrent.TimeUnit.SECONDS));
        }
        SubjectAuthority persisted = store.authorities.values().iterator().next();
        assertEquals(4, persisted.credentialGeneration());
        assertEquals(3, persisted.authorizationGeneration());
        assertEquals(failedWrite == 4 ? SubjectAuthority.State.ACTIVE : SubjectAuthority.State.REVOKING,
            persisted.state());
        assertEquals(failedWrite >= 3 ? 2 : 1, control.current().authorizationBarrierGeneration());
        assertEquals(1, store.sessions.size());
        try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
          var failure = assertThrows(java.util.concurrent.ExecutionException.class,
              () -> first.resolve(oldToken.tokenForResponse(), request).toCompletableFuture()
                  .get(3, java.util.concurrent.TimeUnit.SECONDS));
          assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
              ((AuthSessionException) failure.getCause()).reason());
        }

        AuthSessionService recovering = service(store, protector, identities, 3, installer);
        AuthSessionService.IssuedToken newToken;
        try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
            var credentials = credentials()) {
          newToken = recovering.authenticate(credentials, request).toCompletableFuture()
              .get(3, java.util.concurrent.TimeUnit.SECONDS);
        }
        SubjectAuthority recovered = store.authorities.values().iterator().next();
        assertEquals(SubjectAuthority.State.ACTIVE, recovered.state());
        assertEquals(4, recovered.credentialGeneration());
        assertEquals(3, recovered.authorizationGeneration());
        assertEquals(2, control.current().authorizationBarrierGeneration());
        assertEquals(2, store.sessions.size());
        try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
          var failure = assertThrows(java.util.concurrent.ExecutionException.class,
              () -> recovering.resolve(oldToken.tokenForResponse(), request).toCompletableFuture()
                  .get(3, java.util.concurrent.TimeUnit.SECONDS));
          assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
              ((AuthSessionException) failure.getCause()).reason());
          var resolved = recovering.resolve(newToken.tokenForResponse(), request).toCompletableFuture()
              .get(3, java.util.concurrent.TimeUnit.SECONDS);
          resolved.release().toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS);
        }
      }
    }
  }

  @Test
  void rotationResumesAfterAnUnknownRegistryWriteAtEveryPersistedPhase() throws Exception {
    try (var keys = keyProvider("key-1", temporary.resolve("registry-phase-key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      for (int phase = 1; phase <= 5; phase++) {
        var store = new FakeStore();
        var identities = new FakeIdentityManager();
        var first = service(store, protector, identities, 3);
        try (var request = RequestScope.withTimeout(Duration.ofSeconds(3)); var credentials = credentials()) {
          var previous = first.authenticate(credentials, request).toCompletableFuture().get();
          identities.credentialGeneration = 4;
          store.registry.failCasAfterWrite = phase;
          assertThrows(java.util.concurrent.ExecutionException.class,
              () -> first.authenticate(credentials, request).toCompletableFuture().get());
          var pending = store.registry.current.revocation();
          assertEquals(phase == 5 ? AuthorizationRevocation.State.COMPLETED
              : AuthorizationRevocation.State.INSTALLING, pending.state());
          assertEquals(4, pending.credentialGeneration());
          assertEquals(phase >= 2 ? 2 : 0, pending.targets().getFirst().barrierGeneration());
          assertEquals(phase >= 3, pending.targets().getFirst().installed());
          assertEquals(phase >= 4, pending.targets().getFirst().released());
          assertEquals(1, store.sessions.size());
          assertThrows(java.util.concurrent.ExecutionException.class,
              () -> first.resolve(previous.tokenForResponse(), request).toCompletableFuture().get());
          var recovering = service(store, protector, identities, 3);
          var replacement = recovering.authenticate(credentials, request).toCompletableFuture().get();
          var completed = store.registry.current.revocation();
          assertEquals(pending.operationId(), completed.operationId());
          assertEquals(AuthorizationRevocation.State.COMPLETED, completed.state());
          assertTrue(completed.targets().getFirst().released());
          var authority = store.authorities.values().iterator().next();
          assertEquals(completed.operationId(), authority.revocationOperationId());
          assertEquals(3, authority.authorizationGeneration());
          var resolved = recovering.resolve(replacement.tokenForResponse(), request).toCompletableFuture().get();
          resolved.release().toCompletableFuture().get();
        }
      }
    }
  }

  @Test
  void newerRotationFencesAnOlderRotationWaitingForBarrierCas() throws Exception {
    FakeStore store = new FakeStore();
    FakeControlStore control = new FakeControlStore();
    FakeIdentityManager olderIdentities = new FakeIdentityManager();
    FakeIdentityManager newerIdentities = new FakeIdentityManager();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var installer = new AuthorizationBarrierInstaller(control, Clock.fixed(
          Instant.ofEpochMilli(10), ZoneOffset.UTC));
      AuthSessionService older = service(store, protector, olderIdentities, 3, installer);
      AuthSessionService newer = service(store, protector, newerIdentities, 3, installer);
      AuthSessionService.IssuedToken original;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        original = older.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      olderIdentities.credentialGeneration = 4;
      newerIdentities.credentialGeneration = 5;
      control.holdNextCas = true;
      try (RequestScope oldRequest = RequestScope.withTimeout(Duration.ofSeconds(3));
          var oldCredentials = credentials();
          RequestScope newRequest = RequestScope.withTimeout(Duration.ofSeconds(3));
          var newCredentials = credentials()) {
        var delayed = older.authenticate(oldCredentials, oldRequest).toCompletableFuture();
        assertFalse(delayed.isDone());
        assertEquals(SubjectAuthority.State.REVOKING,
            store.authorities.values().iterator().next().state());

        var current = newer.authenticate(newCredentials, newRequest).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
        control.completeHeldCas();
        var olderFailure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> delayed.get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) olderFailure.getCause()).reason());
        var authority = store.authorities.values().iterator().next();
        assertEquals(SubjectAuthority.State.ACTIVE, authority.state());
        assertEquals(5, authority.credentialGeneration());
        assertEquals(4, authority.authorizationGeneration());
        assertEquals(3, control.current().authorizationBarrierGeneration());
        assertEquals(2, store.sessions.size());
        var originalFailure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> newer.resolve(original.tokenForResponse(), newRequest).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
            ((AuthSessionException) originalFailure.getCause()).reason());
        var resolved = newer.resolve(current.tokenForResponse(), newRequest).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
        resolved.release().toCompletableFuture().get(3, java.util.concurrent.TimeUnit.SECONDS);
        var staleReplicaFailure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> older.authenticate(oldCredentials, oldRequest).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) staleReplicaFailure.getCause()).reason());
        assertEquals(2, store.sessions.size());
      }
    }
  }

  @Test
  void activationIsDiscardedWhenAuthorityChangesBeforeIdentityIsPublished() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      AuthSessionService firstReplica = service(store, protector, new FakeIdentityManager(), 2);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = firstReplica.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      AuthSession session = store.sessions.values().iterator().next();
      SubjectAuthority authority = store.authorities.get(session.subjectDigest());
      FakeIdentityManager activating = new FakeIdentityManager();
      activating.activation = new CompletableFuture<>();
      AuthSessionService secondReplica = service(store, protector, activating, 2);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var resolution = secondReplica.resolve(issued.tokenForResponse(), request).toCompletableFuture();
        assertEquals(1, activating.activations);

        store.authorities.put(authority.subjectDigest(), new SubjectAuthority(
            authority.subjectDigest(), authority.trustDomain(), authority.providerId(), authority.scope(),
            authority.credentialGeneration(), authority.authorizationGeneration() + 1,
            SubjectAuthority.State.REVOKED));
        activating.activation.complete(
            new SessionIdentityLease(FakeIdentityManager.identity("milvus-service", session.scope()),
                () -> {
                  activating.releasedIdentityLeases++;
                  return CompletableFuture.completedFuture(null);
                }, () -> CompletableFuture.completedFuture(null),
                () -> CompletableFuture.completedFuture(null)));

        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> resolution.get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
            ((AuthSessionException) failure.getCause()).reason());
        assertEquals(1, activating.releasedIdentityLeases);
      }
    }
  }

  @Test
  void activationFailureDoesNotReleaseOrCloseAnotherProviderOwnedContext() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      FakeIdentityManager identities = new FakeIdentityManager();
      AuthorizedBackendIdentity otherIdentity = FakeIdentityManager.identity("other", SCOPE);
      identities.liveIdentity = otherIdentity;
      identities.activation = CompletableFuture.failedFuture(new BackendIdentityException(
          BackendIdentityException.Reason.BACKEND_UNAVAILABLE));
      AuthSessionService auth = service(store, protector, identities, 1);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> auth.resolve(issued.tokenForResponse(), request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) failure.getCause()).reason());
      }
      assertEquals(0, identities.releasedIdentityLeases);
      assertEquals(0, identities.providerCloses);
      assertEquals(otherIdentity, identities.liveIdentity,
          "a failed activation must not retire a different identity");
    }
  }

  @Test
  void nullActivationResultReleasesItsDurableBorrow() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("null-activation-key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      FakeIdentityManager identities = new FakeIdentityManager();
      AuthSessionService auth = service(store, protector, identities, 1);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = auth.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }
      identities.activation = CompletableFuture.completedFuture(null);
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3))) {
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> auth.resolve(issued.tokenForResponse(), request).toCompletableFuture()
                .get(3, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
            ((AuthSessionException) failure.getCause()).reason());
      }
      assertTrue(store.borrows.isEmpty());
    }
  }

  @Test
  void cancelledRequestReleasesIdentityThatActivatesLate() throws Exception {
    FakeStore store = new FakeStore();
    try (var keys = keyProvider("key-1", temporary.resolve("key.bin"))) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      FakeIdentityManager firstIdentities = new FakeIdentityManager();
      AuthSessionService first = service(store, protector, firstIdentities, 1);
      AuthSessionService.IssuedToken issued;
      try (RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
          var credentials = credentials()) {
        issued = first.authenticate(credentials, request).toCompletableFuture()
            .get(3, java.util.concurrent.TimeUnit.SECONDS);
      }

      FakeIdentityManager activating = new FakeIdentityManager();
      activating.activation = new CompletableFuture<>();
      AuthSessionService second = service(store, protector, activating, 1);
      RequestScope request = RequestScope.withTimeout(Duration.ofSeconds(3));
      var resolution = second.resolve(issued.tokenForResponse(), request).toCompletableFuture();
      request.cancel();
      AuthSession persisted = store.sessions.values().iterator().next();
      activating.activation.complete(new SessionIdentityLease(
          FakeIdentityManager.identity("milvus-service", persisted.scope()), () -> {
            activating.releasedIdentityLeases++;
            return CompletableFuture.completedFuture(null);
          }, () -> CompletableFuture.completedFuture(null),
          () -> CompletableFuture.completedFuture(null)));

      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> resolution.get(3, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
          ((AuthSessionException) failure.getCause()).reason());
      assertEquals(1, activating.releasedIdentityLeases);
      assertEquals(0, activating.providerCloses);
    }
  }

  private static void verifySameFamilyStillRejectsStaleCredentials(FakeStore store,
      FakeIdentityManager identities, AuthSessionService replacement, BackendCredentials credential,
      RequestScope request, AuthSessionService.IssuedToken newToken, AuthSessionService.IssuedToken oldToken)
      throws Exception {
    identities.credentialGeneration = 2;
    replacement.authenticate(credential, request).toCompletableFuture().get();
    identities.credentialGeneration = 1;
    var beforeStaleLogin = store.registry.current;
    assertAuthenticationUnavailable(replacement, credential, request);
    assertEquals(beforeStaleLogin, store.registry.current);
    assertResolutionRejected(replacement, newToken, request, AuthSessionException.Reason.INVALID_TOKEN);
    assertResolutionRejected(replacement, oldToken, request, AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE);
  }

  private static void verifyReturningDomainRequiresReauthentication(FakeStore store,
      TargetConfigurationBarriers configurationBarriers, FakeIdentityManager identities,
      AuthSessionService original, BackendCredentials credential, RequestScope request,
      AuthSessionService.IssuedToken oldToken, SubjectAuthority oldAuthority) throws Exception {
    assertTrue(new AuthDeploymentRegistryAdmin(store.registry).reserveUpdate(2, java.util.List.of(familyGroup(SCOPE, DATASET, "realm")), request)
        .toCompletableFuture().get());
    new AuthConfigurationUpdateExecutor(store.registry, configurationBarriers)
        .resume(store.registry.current.configurationUpdate().operationSequence(), Set.of("group"), request)
        .toCompletableFuture().get();
    identities.credentialGeneration = 3;
    var reauthenticated = original.authenticate(credential, request).toCompletableFuture().get();
    assertResolutionRejected(original, oldToken, request, AuthSessionException.Reason.INVALID_TOKEN);
    var resolved = original.resolve(reauthenticated.tokenForResponse(), request).toCompletableFuture().get();
    assertTrue(resolved.session().authorizationGeneration() > oldAuthority.authorizationGeneration());
    resolved.release().toCompletableFuture().get();
  }

  private static void recoverReplacementFamilyAcrossGroups(FakeStore store, AuthSessionService a,
      AuthSessionService b, BackendCredentials credential, RequestScope request) throws Exception {
    store.registry.failCasAfterWrite = 1;
    assertAuthenticationUnavailable(a, credential, request);
    var pending = store.registry.current.revocation();
    assertNotNull(pending, "the replacement family must reserve its own durable operation");
    assertEquals(AuthorizationRevocation.State.INSTALLING, pending.state());
    assertEquals("replacement-realm", pending.backendIdentityDomain());
    assertEquals(1, pending.credentialGeneration());
    assertFalse(new AuthDeploymentRegistryAdmin(store.registry).reserveUpdate(2, java.util.List.of(familyGroup(SCOPE, DATASET, "realm")), request)
        .toCompletableFuture().get());
    assertThrows(java.util.concurrent.ExecutionException.class,
        () -> b.resumePendingDeploymentRevocation(request).toCompletableFuture().get());
    assertTrue(store.registry.current.revocation().targets().stream().noneMatch(target -> target.released()));
    assertEquals(1, store.sessions.size());
    assertThrows(java.util.concurrent.ExecutionException.class,
        () -> a.resumePendingDeploymentRevocation(request).toCompletableFuture().get());
    b.resumePendingDeploymentRevocation(request).toCompletableFuture().get();
    assertEquals(pending.operationId(), store.registry.current.revocation().operationId());
    assertEquals(AuthorizationRevocation.State.COMPLETED, store.registry.current.revocation().state());
    assertTrue(store.registry.current.revocation().targets().stream().allMatch(target -> target.released()));
  }

  private static AuthDeploymentRegistry.Group familyGroup(AuthenticationScope scope, ByteKey dataset, String domain) {
    return new AuthDeploymentRegistry.Group(scope.tableGroupId(), "hbase-provider", domain,
        scope.connectionProfileId(), dataset, domain.equals("realm") ? CONFIGURATION : REPLACEMENT_CONFIGURATION, true);
  }

  private static AuthSessionService familyService(FakeStore store, AesGcmCredentialEnvelopeProtector protector,
      FakeIdentityManager identities, AuthenticationScope scope, ByteKey dataset, String domain,
      TargetAuthorizationBarriers barriers) {
    return new AuthSessionService(store, protector, identities, "milvus", "hbase-provider", scope,
        dataset, Duration.ofMinutes(5), 8, Clock.systemUTC(), new SecureRandom(), store.registry,
        barriers, domain, familyGroup(scope, dataset, domain).configurationDigest());
  }

  private static AuthSessionService localFamilyService(FakeStore store, AesGcmCredentialEnvelopeProtector protector,
      FakeIdentityManager identities, AuthenticationScope scope, ByteKey dataset, TargetAuthorizationBarriers barriers,
      TargetConfigurationBarriers configurationBarriers) {
    return new AuthSessionService(store, protector, identities, "milvus", "hbase-provider", scope,
        dataset, Duration.ofMinutes(5), 8, Clock.systemUTC(), new SecureRandom(), store.registry,
        barriers, "replacement-realm", REPLACEMENT_CONFIGURATION, Set.of(scope.tableGroupId()), configurationBarriers);
  }

  private static void assertAuthenticationUnavailable(AuthSessionService service, BackendCredentials credential,
      RequestScope request) {
    var failure = assertThrows(java.util.concurrent.ExecutionException.class,
        () -> service.authenticate(credential, request).toCompletableFuture().get());
    assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
        ((AuthSessionException) failure.getCause()).reason());
  }

  private static void assertResolutionRejected(AuthSessionService service, AuthSessionService.IssuedToken token,
      RequestScope request, AuthSessionException.Reason reason) {
    var failure = assertThrows(java.util.concurrent.ExecutionException.class,
        () -> service.resolve(token.tokenForResponse(), request).toCompletableFuture().get());
    assertEquals(reason, ((AuthSessionException) failure.getCause()).reason());
  }

  @Test
  void oldTokenAndForwardingReferenceFailWhileTargetAuthenticationCanRetry() throws Exception {
    FakeStore store = new FakeStore();
    FakeIdentityManager identities = new FakeIdentityManager();
    ByteKey targetDataset = key(32, 42);
    String targetTrustDomain = "restore-target-trust";
    String targetIdentityDomain = "restore-target-identity";

    try (var keys = keyProvider("key-1", temporary.resolve("restore-identity-key.bin"));
        var request = RequestScope.withTimeout(Duration.ofSeconds(10));
        var sourceCredentials = credentials();
        var invalidCredentials = credentials();
        var retryCredentials = credentials()) {
      var protector = new AesGcmCredentialEnvelopeProtector(keys, new SecureRandom());
      var sourceBarriers = new TargetAuthorizationBarriers(store, "milvus", Map.of("group",
          new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, store.installer)));
      AuthSessionService source = null;
      AuthSessionService target = null;
      try {
        source = familyService(store, protector, identities, SCOPE, DATASET, "realm",
            sourceBarriers);
        SourceGenerationIdentity previous = authenticateSourceGeneration(
            source, sourceCredentials, store, request);
        target = activateRestoredIdentity(store, identities, protector, targetDataset,
            targetTrustDomain, targetIdentityDomain);
        assertPreviousGenerationRejected(target, previous, request);
        assertRestoredIdentityCanRetry(target, identities, invalidCredentials, retryCredentials,
            previous, targetDataset, targetTrustDomain, request);
      } finally {
        closeGenerationServices(target, source);
      }
    }
  }

  private record SourceGenerationIdentity(AuthSessionService.IssuedToken token,
      io.etcdhbase.server.commit.SessionAuthorizationContextReference reference,
      AuthSession session) {}

  private static SourceGenerationIdentity authenticateSourceGeneration(
      AuthSessionService source, BackendCredentials credentials, FakeStore store,
      RequestScope request) throws Exception {
    var token = source.authenticate(credentials, request).toCompletableFuture().get();
    ByteKey tokenDigest;
    try (AuthToken parsed = AuthToken.parse(token.tokenForResponse())) {
      tokenDigest = parsed.digest();
    }
    AuthSession session = store.sessions.get(tokenDigest);
    var reference = io.etcdhbase.server.commit.SessionAuthorizationContextReference
        .fromSession(session);
    return new SourceGenerationIdentity(token, reference, session);
  }

  private static AuthSessionService activateRestoredIdentity(FakeStore store,
      FakeIdentityManager identities, AesGcmCredentialEnvelopeProtector protector,
      ByteKey targetDataset, String targetTrustDomain, String targetIdentityDomain) {
    var targetGroup = familyGroup(SCOPE, targetDataset, targetIdentityDomain);
    store.registry.current = AuthDeploymentRegistry.initial(targetTrustDomain, List.of(targetGroup));
    var targetBarriers = new TargetAuthorizationBarriers(store, targetTrustDomain,
        Map.of("group", new TargetAuthorizationBarriers.Group(
            "hbase-provider", SCOPE, targetDataset, store.installer)));
    return new AuthSessionService(store, protector, identities, targetTrustDomain,
        "hbase-provider", SCOPE, targetDataset, Duration.ofMinutes(5), 8, Clock.systemUTC(),
        new SecureRandom(), store.registry, targetBarriers, targetIdentityDomain,
        targetGroup.configurationDigest());
  }

  private static void assertPreviousGenerationRejected(AuthSessionService target,
      SourceGenerationIdentity previous, RequestScope request) {
    assertResolutionRejected(target, previous.token(), request,
        AuthSessionException.Reason.INVALID_TOKEN);
    var oldReferenceFailure = assertThrows(java.util.concurrent.ExecutionException.class,
        () -> target.resolveByDigest(previous.reference().tokenDigest(), request)
            .toCompletableFuture().get());
    assertEquals(AuthSessionException.Reason.INVALID_TOKEN,
        ((AuthSessionException) oldReferenceFailure.getCause()).reason());
  }

  private static void assertRestoredIdentityCanRetry(AuthSessionService target,
      FakeIdentityManager identities, BackendCredentials invalidCredentials,
      BackendCredentials retryCredentials, SourceGenerationIdentity previous,
      ByteKey targetDataset, String targetTrustDomain, RequestScope request) throws Exception {
    identities.rejectCredentials = true;
    var rejected = assertThrows(java.util.concurrent.ExecutionException.class,
        () -> target.authenticate(invalidCredentials, request).toCompletableFuture().get());
    assertEquals(AuthSessionException.Reason.INVALID_CREDENTIALS,
        ((AuthSessionException) rejected.getCause()).reason());

    identities.rejectCredentials = false;
    identities.authentication = CompletableFuture.failedFuture(
        new BackendIdentityException(BackendIdentityException.Reason.BACKEND_UNAVAILABLE));
    var unavailable = assertThrows(java.util.concurrent.ExecutionException.class,
        () -> target.authenticate(retryCredentials, request).toCompletableFuture().get());
    assertEquals(AuthSessionException.Reason.DEPENDENCY_UNAVAILABLE,
        ((AuthSessionException) unavailable.getCause()).reason());

    identities.authentication = null;
    var freshToken = target.authenticate(retryCredentials, request).toCompletableFuture().get();
    var resolved = target.resolve(freshToken.tokenForResponse(), request)
        .toCompletableFuture().get();
    assertEquals(targetDataset, resolved.session().datasetDigest());
    assertEquals(targetTrustDomain, resolved.session().trustDomain());
    assertNotEquals(previous.session().sessionId(), resolved.session().sessionId());
    resolved.release().toCompletableFuture().get();
    assertResolutionRejected(target, previous.token(), request,
        AuthSessionException.Reason.INVALID_TOKEN);
  }

  private static void closeGenerationServices(AuthSessionService target, AuthSessionService source) {
    try {
      if (target != null) target.close();
    } finally {
      if (source != null) source.close();
    }
  }

  private AuthSessionService service(FakeStore store, AesGcmCredentialEnvelopeProtector protector,
      FakeIdentityManager identities, int slots) {
    return service(store, protector, identities, slots, store.installer);
  }

  private AuthSessionService service(FakeStore store, AesGcmCredentialEnvelopeProtector protector,
      FakeIdentityManager identities, int slots, AuthorizationBarrierInstaller barrierInstaller) {
    var barriers = new TargetAuthorizationBarriers(store, "milvus", Map.of("group",
        new TargetAuthorizationBarriers.Group("hbase-provider", SCOPE, DATASET, barrierInstaller)));
    return new AuthSessionService(store, protector, identities, "milvus", "hbase-provider", SCOPE,
        DATASET, Duration.ofMinutes(5), slots, Clock.systemUTC(), new SecureRandom(),
        store.registry, barriers, "realm", CONFIGURATION);
  }

  private FileCredentialKeyProvider keyProvider(String id, Path path) throws Exception {
    byte[] key = new byte[32];
    Arrays.fill(key, (byte) 0x5a);
    Files.write(path, key);
    Files.setPosixFilePermissions(path, Set.of(
        java.nio.file.attribute.PosixFilePermission.OWNER_READ,
        java.nio.file.attribute.PosixFilePermission.OWNER_WRITE));
    Arrays.fill(key, (byte) 0);
    return new FileCredentialKeyProvider(id, Map.of(id, path));
  }

  private static BackendCredentials credentials() {
    return new BackendCredentials("milvus-service", "password-1".toCharArray());
  }

  private static AuthSession gcSession(int borrowProtocolVersion) {
    return new AuthSession(key(16, 1), key(32, 2), key(32, 3), "milvus", "hbase-provider",
        SCOPE, DATASET, 1, 1, 100, 200, 0, 1, AuthSession.Status.ACTIVE,
        new CredentialEnvelope("key-1", CredentialEnvelope.CURRENT_AAD_VERSION,
            new byte[CredentialEnvelope.NONCE_BYTES], new byte[CredentialEnvelope.TAG_BYTES]),
        borrowProtocolVersion);
  }

  private static AuthSession gcSessionForPage(int tokenIndex) {
    byte[] digest = new byte[32];
    digest[1] = 1;
    digest[digest.length - 1] = (byte) tokenIndex;
    return new AuthSession(key(16, tokenIndex), ByteKey.copyOf(digest), key(32, tokenIndex + 20),
        "milvus", "hbase-provider", SCOPE, DATASET, 1, 1, 100, 200, tokenIndex, 1,
        AuthSession.Status.ACTIVE,
        new CredentialEnvelope("key-1", CredentialEnvelope.CURRENT_AAD_VERSION,
            new byte[CredentialEnvelope.NONCE_BYTES], new byte[CredentialEnvelope.TAG_BYTES]),
        AuthSession.DURABLE_BORROW_PROTOCOL_VERSION);
  }

  private static AuthSession asLegacyBorrowProtocol(AuthSession session) {
    return new AuthSession(session.sessionId(), session.tokenDigest(), session.subjectDigest(),
        session.trustDomain(), session.providerId(), session.scope(), session.datasetDigest(),
        session.credentialGeneration(), session.authorizationGeneration(),
        session.createdAtEpochMillis(), session.expiresAtEpochMillis(), session.slotIndex(),
        session.slotGeneration(), session.status(), session.credentialEnvelope());
  }

  private static AuthSessionBorrow gcBorrow(AuthSession session, AuthSessionBorrow.State state) {
    return new AuthSessionBorrow(session.tokenDigest(), session.sessionId(), session.slotIndex(),
        session.slotGeneration(), key(16, 4), key(16, 5), 150, state);
  }

  private static void seedGcSession(FakeStore store, AuthSession session) {
    store.sessions.put(session.tokenDigest(), session);
    store.slots.put(session.slotIndex(), new AuthSlot(session.slotIndex(),
        session.slotGeneration(), session.sessionId(), "A".repeat(22), AuthSlot.State.ACTIVE));
  }

  private static void runGcPageAtSessionBucket(FakeStore store, AuthSession session,
      Clock clock, RequestScope request) throws Exception {
    AuthSessionGcCheckpoint checkpoint = store.sessionGcCheckpoint;
    store.sessionGcCheckpoint = new AuthSessionGcCheckpoint(
        new AuthSessionScanCursor(FakeStore.sessionBucket(session.tokenDigest()), Optional.empty()),
        checkpoint == null ? 0 : checkpoint.completedCycles(),
        checkpoint == null ? 0 : checkpoint.completedPages());
    new AuthSessionGarbageCollector(store, clock).runOnePage(request).toCompletableFuture()
        .get(3, java.util.concurrent.TimeUnit.SECONDS);
  }

  private static ByteKey key(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return ByteKey.copyOf(bytes);
  }

  private static final class FakeIdentityManager implements SessionIdentityManager {
    private boolean enableRevalidation;
    private int revalidations;
    private CompletableFuture<Void> revalidation;
    private int restorableVerifications;
    private int activations;
    private int discardedIdentities;
    private boolean rejectCredentials;
    private Throwable restorableFailure;
    private boolean throwRestorable;
    private CompletableFuture<AuthorizedBackendIdentity> authentication;
    private CompletableFuture<SessionIdentityLease> activation;
    private int releasedIdentityLeases;
    private int providerCloses;
    private long credentialGeneration = 3;
    private AuthorizedBackendIdentity liveIdentity;

    @Override
    public CompletionStage<AuthorizedBackendIdentity> authenticate(
        BackendCredentials credentials, AuthenticationScope scope) {
      if (authentication != null) return authentication;
      if (rejectCredentials) return CompletableFuture.failedFuture(new BackendIdentityException(
          BackendIdentityException.Reason.INVALID_CREDENTIALS));
      return CompletableFuture.completedFuture(
          identity(credentials.principal(), scope, credentialGeneration));
    }

    @Override
    public CompletionStage<Void> verifyRestorable(
        BackendCredentials credentials, AuthorizedBackendIdentity authenticatedIdentity) {
      restorableVerifications++;
      if (throwRestorable) throw new IllegalStateException("restorable verification failed");
      if (restorableFailure != null) return CompletableFuture.failedFuture(restorableFailure);
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<SessionIdentityLease> activate(
        AuthSession session, BackendCredentials credentials) {
      activations++;
      if (activation != null) return activation;
      AuthorizedBackendIdentity activated = identity(
          credentials.principal(), session.scope(), session.credentialGeneration());
      liveIdentity = activated;
      return CompletableFuture.completedFuture(new SessionIdentityLease(activated, () -> {
        releasedIdentityLeases++;
        if (liveIdentity == activated) liveIdentity = null;
        return CompletableFuture.completedFuture(null);
      }, () -> CompletableFuture.completedFuture(null), () -> {
        if (!enableRevalidation) return CompletableFuture.completedFuture(null);
        revalidations++;
        return revalidation == null ? CompletableFuture.completedFuture(null) : revalidation;
      }));
    }

    @Override
    public CompletionStage<Void> discardUnpublished(AuthorizedBackendIdentity identity) {
      discardedIdentities++;
      return CompletableFuture.completedFuture(null);
    }

    @Override public void close() { providerCloses++; }

    private static AuthorizedBackendIdentity identity(String subject, AuthenticationScope scope) {
      return identity(subject, scope, 3);
    }

    private static AuthorizedBackendIdentity identity(
        String subject, AuthenticationScope scope, long credentialGeneration) {
      return new AuthorizedBackendIdentity("hbase-provider", subject, "opaque-context",
          scope, Set.of(scope.tableGroupId()), credentialGeneration);
    }
  }

  private static final class FakeDeploymentRegistry implements AuthDeploymentRegistryStore {
    private AuthDeploymentRegistry current;
    private int failCasAfterWrite;
    private FakeDeploymentRegistry(AuthDeploymentRegistry current) { this.current = current; }
    @Override public synchronized CompletionStage<Optional<AuthDeploymentRegistry>> readRegistry(RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(current));
    }
    @Override public CompletionStage<Boolean> createRegistryIfAbsent(AuthDeploymentRegistry initial, RequestScope scope) {
      throw new AssertionError("normal login must not create the deployment registry");
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetRegistry(AuthDeploymentRegistry observed,
        AuthDeploymentRegistry replacement, RequestScope scope) {
      if (!current.equals(observed) || !observed.permitsReplacement(replacement)) {
        return CompletableFuture.completedFuture(false);
      }
      current = replacement;
      if (failCasAfterWrite > 0 && --failCasAfterWrite == 0) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }
  }

  private static final class MutableClock extends Clock {
    private final AtomicLong currentMillis;
    private final ZoneId zone;

    private MutableClock(long initialMillis) {
      this(new AtomicLong(initialMillis), ZoneOffset.UTC);
    }

    private MutableClock(AtomicLong currentMillis, ZoneId zone) {
      this.currentMillis = currentMillis;
      this.zone = zone;
    }

    private void setMillis(long millis) {
      currentMillis.set(millis);
    }

    @Override
    public ZoneId getZone() {
      return zone;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return new MutableClock(currentMillis, zone);
    }

    @Override
    public Instant instant() {
      return Instant.ofEpochMilli(currentMillis.get());
    }

    @Override
    public long millis() {
      return currentMillis.get();
    }
  }

  private static final class FakeStore implements AuthSessionStore {
    private final FakeDeploymentRegistry registry = new FakeDeploymentRegistry(
        AuthDeploymentRegistry.initial("milvus", java.util.List.of(new AuthDeploymentRegistry.Group(
            "group", "hbase-provider", "realm", "profile", DATASET, CONFIGURATION, true))));
    private final AuthorizationBarrierInstaller installer = new AuthorizationBarrierInstaller(
        new FakeControlStore(), Clock.fixed(Instant.ofEpochMilli(10), ZoneOffset.UTC));
    private final Map<ByteKey, AuthSession> sessions = new HashMap<>();
    private final Map<BorrowKey, AuthSessionBorrow> borrows = new HashMap<>();
    private int borrowCreates;
    private int borrowAdmissions;
    private int borrowReleases;
    private final Map<ByteKey, AuthSessionRuntimeLease> runtimeLeases = new HashMap<>();
    private final Map<ByteKey, AuthSessionRetirementTodo> retirementTodos = new HashMap<>();
    private final Map<Integer, AuthSlot> slots = new HashMap<>();
    private final Map<ByteKey, SubjectAuthority> authorities = new HashMap<>();
    private AuthSessionGcCheckpoint sessionGcCheckpoint;
    private boolean failSessionCreateWithoutWriting;
    private boolean failRuntimeLeaseCreateAfterWrite;
    private boolean failRuntimeLeaseCasAfterWrite;
    private int failRuntimeLeaseCasWithoutWriteCount;
    private int failAuthorityCasAfterWrite;
    private Runnable beforeNextSessionCas;
    private Runnable afterNextBorrowScan;

    private record BorrowKey(ByteKey tokenDigest, ByteKey borrowId) {}

    @Override public synchronized CompletionStage<Optional<AuthSession>> readSession(
        ByteKey digest, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(sessions.get(digest)));
    }
    @Override public synchronized CompletionStage<Boolean> createSessionIfAbsent(
        AuthSession session, RequestScope scope) {
      if (failSessionCreateWithoutWriting) {
        failSessionCreateWithoutWriting = false;
        return CompletableFuture.failedFuture(new IllegalStateException("simulated unknown write"));
      }
      if (sessions.containsKey(session.tokenDigest())) return CompletableFuture.completedFuture(false);
      sessions.put(session.tokenDigest(), session);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> deleteSessionIfUnchanged(
        AuthSession observed, RequestScope scope) {
      return CompletableFuture.completedFuture(sessions.remove(observed.tokenDigest(), observed));
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetSession(
        AuthSession observed, AuthSession replacement, RequestScope scope) {
      if (beforeNextSessionCas != null) {
        Runnable hook = beforeNextSessionCas;
        beforeNextSessionCas = null;
        hook.run();
      }
      if (!sessions.getOrDefault(observed.tokenDigest(), observed).equals(observed)
          || !sessions.containsKey(observed.tokenDigest())) return CompletableFuture.completedFuture(false);
      sessions.put(observed.tokenDigest(), replacement);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Optional<AuthSessionBorrow>> readBorrow(
        ByteKey tokenDigest, ByteKey borrowId, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(
          borrows.get(new BorrowKey(tokenDigest, borrowId))));
    }
    @Override public synchronized CompletionStage<Boolean> createBorrowIfAbsent(
        AuthSessionBorrow borrow, RequestScope scope) {
      borrowCreates++;
      BorrowKey key = new BorrowKey(borrow.tokenDigest(), borrow.borrowId());
      if (borrows.containsKey(key)) return CompletableFuture.completedFuture(false);
      borrows.put(key, borrow);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetBorrow(
        AuthSessionBorrow observed, AuthSessionBorrow replacement, RequestScope scope) {
      borrowAdmissions++;
      BorrowKey key = new BorrowKey(observed.tokenDigest(), observed.borrowId());
      if (observed.state() != AuthSessionBorrow.State.PENDING
          || !replacement.equals(observed.admitted()) || !observed.equals(borrows.get(key))) {
        return CompletableFuture.completedFuture(false);
      }
      borrows.put(key, replacement);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> deletePendingBorrowIfUnchanged(
        AuthSessionBorrow observed, RequestScope scope) {
      if (observed.state() != AuthSessionBorrow.State.PENDING) {
        return CompletableFuture.failedFuture(new IllegalArgumentException(
            "only pending borrows can be deleted without a drain proof"));
      }
      return CompletableFuture.completedFuture(borrows.remove(
          new BorrowKey(observed.tokenDigest(), observed.borrowId()), observed));
    }
    @Override public synchronized CompletionStage<Boolean> releaseBorrowIfUnchanged(
        AuthSessionBorrow observed, RequestScope scope) {
      borrowReleases++;
      if (observed.state() != AuthSessionBorrow.State.ACTIVE) {
        return CompletableFuture.failedFuture(new IllegalArgumentException(
            "only active borrows can be released after drain"));
      }
      return CompletableFuture.completedFuture(borrows.remove(
          new BorrowKey(observed.tokenDigest(), observed.borrowId()), observed));
    }
    @Override public synchronized CompletionStage<Optional<AuthSessionRuntimeLease>> readRuntimeLease(
        ByteKey runtimeInstanceId, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(runtimeLeases.get(runtimeInstanceId)));
    }
    @Override public synchronized CompletionStage<Boolean> createRuntimeLeaseIfAbsent(
        AuthSessionRuntimeLease lease, RequestScope scope) {
      if (lease.state() != AuthSessionRuntimeLease.State.ACTIVE || lease.generation() != 1) {
        return CompletableFuture.failedFuture(new IllegalArgumentException(
            "initial runtime lease must be active at generation one"));
      }
      if (runtimeLeases.containsKey(lease.runtimeInstanceId())) return CompletableFuture.completedFuture(false);
      runtimeLeases.put(lease.runtimeInstanceId(), lease);
      if (failRuntimeLeaseCreateAfterWrite) {
        failRuntimeLeaseCreateAfterWrite = false;
        return CompletableFuture.failedFuture(new UnresolvedAuthSessionWrite());
      }
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetRuntimeLease(
        AuthSessionRuntimeLease observed, AuthSessionRuntimeLease replacement, RequestScope scope) {
      if (!observed.allowsReplacement(replacement)) {
        return CompletableFuture.failedFuture(new IllegalArgumentException("invalid runtime lease transition"));
      }
      if (!observed.equals(runtimeLeases.get(observed.runtimeInstanceId()))) {
        return CompletableFuture.completedFuture(false);
      }
      if (failRuntimeLeaseCasWithoutWriteCount > 0) {
        failRuntimeLeaseCasWithoutWriteCount--;
        return CompletableFuture.completedFuture(false);
      }
      runtimeLeases.put(observed.runtimeInstanceId(), replacement);
      if (failRuntimeLeaseCasAfterWrite) {
        failRuntimeLeaseCasAfterWrite = false;
        return CompletableFuture.failedFuture(new UnresolvedAuthSessionWrite());
      }
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<AuthSessionBorrowPage> scanBorrows(
        ByteKey tokenDigest, Optional<ByteKey> afterBorrowId, int maximumRows,
        long maximumBytes, RequestScope scope) {
      List<AuthSessionBorrow> candidates = borrows.values().stream()
          .filter(borrow -> borrow.tokenDigest().equals(tokenDigest))
          .filter(borrow -> afterBorrowId.isEmpty()
              || borrow.borrowId().compareTo(afterBorrowId.orElseThrow()) > 0)
          .sorted(java.util.Comparator.comparing(AuthSessionBorrow::borrowId))
          .toList();
      int count = boundedCount(candidates.size(), maximumRows, maximumBytes, 128L);
      List<AuthSessionBorrow> page = candidates.subList(0, count);
      boolean exhausted = count == candidates.size();
      Optional<ByteKey> lastBorrowId = page.isEmpty() ? Optional.empty()
          : Optional.of(page.get(page.size() - 1).borrowId());
      AuthSessionBorrowPage result = new AuthSessionBorrowPage(page, lastBorrowId,
          exhausted, 128L * count, count + (exhausted ? 0 : 1), 1);
      if (afterNextBorrowScan != null) {
        Runnable hook = afterNextBorrowScan;
        afterNextBorrowScan = null;
        hook.run();
      }
      return CompletableFuture.completedFuture(result);
    }
    @Override public synchronized CompletionStage<AuthSessionPage> scanSessions(
        AuthSessionScanCursor cursor, int maximumRows, long maximumBytes, RequestScope scope) {
      if (cursor.afterTokenDigest().isPresent()
          && sessionBucket(cursor.afterTokenDigest().orElseThrow()) != cursor.bucket()) {
        return CompletableFuture.failedFuture(new IllegalArgumentException(
            "session cursor digest belongs to another bucket"));
      }
      List<AuthSession> candidates = sessions.values().stream()
          .filter(session -> sessionBucket(session.tokenDigest()) == cursor.bucket())
          .filter(session -> cursor.afterTokenDigest().isEmpty()
              || session.tokenDigest().compareTo(cursor.afterTokenDigest().orElseThrow()) > 0)
          .sorted(java.util.Comparator.comparing(AuthSession::tokenDigest))
          .toList();
      int count = boundedCount(candidates.size(), maximumRows, maximumBytes, 512L);
      List<AuthSession> page = candidates.subList(0, count);
      boolean hasMore = count < candidates.size();
      AuthSessionScanCursor nextCursor;
      boolean cycleCompleted = false;
      if (hasMore) {
        nextCursor = new AuthSessionScanCursor(cursor.bucket(),
            Optional.of(page.get(page.size() - 1).tokenDigest()));
      } else if (cursor.bucket() == 65_535) {
        nextCursor = AuthSessionScanCursor.firstBucket();
        cycleCompleted = true;
      } else {
        nextCursor = new AuthSessionScanCursor(cursor.bucket() + 1, Optional.empty());
      }
      return CompletableFuture.completedFuture(new AuthSessionPage(page, nextCursor,
          cycleCompleted, 512L * count, count + (hasMore ? 1 : 0), 1));
    }
    @Override public synchronized CompletionStage<Optional<AuthSessionGcCheckpoint>>
        readSessionGcCheckpoint(RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(sessionGcCheckpoint));
    }
    @Override public synchronized CompletionStage<Boolean> createSessionGcCheckpointIfAbsent(
        AuthSessionGcCheckpoint checkpoint, RequestScope scope) {
      if (sessionGcCheckpoint != null) return CompletableFuture.completedFuture(false);
      sessionGcCheckpoint = checkpoint;
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetSessionGcCheckpoint(
        AuthSessionGcCheckpoint observed, AuthSessionGcCheckpoint replacement, RequestScope scope) {
      if (!observed.equals(sessionGcCheckpoint) || !observed.allowsReplacement(replacement)) {
        return CompletableFuture.completedFuture(false);
      }
      sessionGcCheckpoint = replacement;
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Optional<AuthSessionRetirementTodo>>
        readSessionRetirementTodo(ByteKey tokenDigest, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(retirementTodos.get(tokenDigest)));
    }
    @Override public synchronized CompletionStage<Boolean> createSessionRetirementTodoIfAbsent(
        AuthSessionRetirementTodo todo, RequestScope scope) {
      if (retirementTodos.containsKey(todo.tokenDigest())) return CompletableFuture.completedFuture(false);
      retirementTodos.put(todo.tokenDigest(), todo);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetSessionRetirementTodo(
        AuthSessionRetirementTodo observed, AuthSessionRetirementTodo replacement,
        RequestScope scope) {
      if (!observed.equals(retirementTodos.get(observed.tokenDigest()))
          || !observed.allowsReplacement(replacement)) return CompletableFuture.completedFuture(false);
      retirementTodos.put(observed.tokenDigest(), replacement);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> deleteSessionRetirementTodoIfUnchanged(
        AuthSessionRetirementTodo observed, RequestScope scope) {
      if (observed.phase() != AuthSessionRetirementTodo.Phase.TOMBSTONED) {
        return CompletableFuture.failedFuture(new IllegalArgumentException(
            "retirement todo must be tombstoned before deletion"));
      }
      return CompletableFuture.completedFuture(
          retirementTodos.remove(observed.tokenDigest(), observed));
    }
    @Override public synchronized CompletionStage<Optional<AuthSlot>> readSlot(
        int index, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(slots.get(index)));
    }
    @Override public synchronized CompletionStage<Boolean> createSlotIfAbsent(
        AuthSlot slot, RequestScope scope) {
      if (slots.containsKey(slot.index())) return CompletableFuture.completedFuture(false);
      slots.put(slot.index(), slot);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetSlot(
        AuthSlot observed, AuthSlot replacement, RequestScope scope) {
      if (!observed.equals(slots.get(observed.index()))) return CompletableFuture.completedFuture(false);
      slots.put(observed.index(), replacement);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Optional<SubjectAuthority>> readAuthority(
        ByteKey subject, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(authorities.get(subject)));
    }
    @Override public synchronized CompletionStage<Boolean> createAuthorityIfAbsent(
        SubjectAuthority authority, RequestScope scope) {
      if (authority.state() != SubjectAuthority.State.ACTIVE
          || !authority.revocationTargets().isEmpty()
          || authorities.containsKey(authority.subjectDigest())) {
        return CompletableFuture.completedFuture(false);
      }
      authorities.put(authority.subjectDigest(), authority);
      return CompletableFuture.completedFuture(true);
    }
    @Override public synchronized CompletionStage<Boolean> compareAndSetAuthority(
        SubjectAuthority observed, SubjectAuthority replacement, RequestScope scope) {
      if (!observed.equals(authorities.get(observed.subjectDigest()))
          || !observed.allowsTransitionTo(replacement)) {
        return CompletableFuture.completedFuture(false);
      }
      authorities.put(observed.subjectDigest(), replacement);
      if (failAuthorityCasAfterWrite > 0 && --failAuthorityCasAfterWrite == 0) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }

    private static int sessionBucket(ByteKey digest) {
      byte[] bytes = digest.bytes();
      return (Byte.toUnsignedInt(bytes[0]) << 8) | Byte.toUnsignedInt(bytes[1]);
    }

    private static int boundedCount(int rowCount, int maximumRows, long maximumBytes,
        long estimatedRowBytes) {
      if (maximumRows < 1 || maximumBytes < 1 || estimatedRowBytes < 1) {
        throw new IllegalArgumentException("scan bounds must be positive");
      }
      if (rowCount == 0) return 0;
      long maximumByBytes = maximumBytes / estimatedRowBytes;
      if (maximumByBytes < 1) throw new IllegalArgumentException("scan row exceeds byte bound");
      return (int) Math.min(rowCount, Math.min(maximumRows, maximumByBytes));
    }
  }

  private static final class FakeControlStore implements CommitControlStore {
    private final AtomicReference<ControlSnapshot> current = new AtomicReference<>(
        snapshot(initialBarrierState()));
    private boolean holdNextCas;
    private boolean failNextCas;
    private ControlSnapshot heldObserved;
    private CommitState heldReplacement;
    private CompletableFuture<Boolean> heldResult;

    private CommitState current() { return current.get().state(); }

    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.of(current.get()));
    }

    @Override public CompletableFuture<Boolean> initializeIfAbsent(
        CommitState initialState, RequestScope scope) {
      throw new UnsupportedOperationException();
    }

    @Override public CompletableFuture<Boolean> compareAndSet(
        ControlSnapshot observed, CommitState replacement, RequestScope scope) {
      synchronized (current) {
        if (failNextCas) {
          failNextCas = false;
          return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.PERMISSION));
        }
        if (holdNextCas) {
          holdNextCas = false;
          heldObserved = observed;
          heldReplacement = replacement;
          heldResult = new CompletableFuture<>();
          return heldResult;
        }
        if (current.get() != observed) return CompletableFuture.completedFuture(false);
        current.set(snapshot(replacement));
        return CompletableFuture.completedFuture(true);
      }
    }

    private void completeHeldCas() {
      boolean applied;
      synchronized (current) {
        applied = current.get() == heldObserved;
        if (applied) current.set(snapshot(heldReplacement));
      }
      heldResult.complete(applied);
    }

    private static ControlSnapshot snapshot(CommitState state) {
      return new ControlSnapshot(state, java.nio.ByteBuffer.allocate(Long.BYTES)
          .putLong(state.stateVersion()).array());
    }

    private static CommitState initialBarrierState() {
      String owner = "auth-session-test-owner";
      return CommitState.initial(key(32, 7), 1).claimOwner(owner, 1, 100_000)
          .enableAuthorizationBarrier(owner, 1, 2);
    }
  }
}
