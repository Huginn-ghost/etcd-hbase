package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicketManager;
import io.etcdhbase.core.commit.BackupWriterTicketWork;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitDecisionRepository;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitFinalizationService;
import io.etcdhbase.core.commit.CommitFinalizer;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventReference;
import io.etcdhbase.core.commit.EventRevisionIndex;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationRepository;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.ManifestChildReference;
import io.etcdhbase.core.commit.ManifestCatalog;
import io.etcdhbase.core.commit.ManifestRepository;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.MaterializationStore;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.RecoveryManager;
import io.etcdhbase.core.commit.RetirementTombstone;
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MemberDirectoryDigests;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class BackupWriterTicketIntegrationTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  void staleExpiryAttemptIsRejectedOnlyAfterCompetingDecisionIsDurable() {
    var initial = readyState();
    var control = new MemoryControl(initial);
    var old = InvocationBinding.begin(InvocationId.create(), PROFILE, PROFILE,
        TransactionId.create(), initial.ownerEpoch(), initial.publishedSequence(),
        initial.publishedRevision());
    var stored = new AtomicReference<>(old);
    var repository = mock(InvocationRepository.class);
    when(repository.compareAndSet(any(), any(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(stored.compareAndSet(call.getArgument(0), call.getArgument(1))));
    var decisions = mock(CommitDecisionRepository.class);
    when(decisions.read(anyLong(), any())).thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    var invocations = new InvocationService(repository);
    var owner = new CommitOwnerService.OwnerToken("owner", initial.ownerEpoch());
    var processor = new LeaseExpiryStepOwnerProcessor("table-group", () -> Optional.of(owner),
        mock(io.etcdhbase.core.scan.BudgetManager.class), LeaseBudgetProfile.EXPIRY_WORKER_MEMORY,
        mock(LeaseExpiryStepExecutor.class), new CommitOutcomeResolver(control, decisions),
        invocations, Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC));
    try (var scope = RequestScope.withoutDeadline()) {
      assertInstanceOf(OwnerForwarding.Unknown.class,
          processor.resolveStale(null, old, null, scope).join());
      assertEquals(InvocationBinding.State.PREPARING, stored.get().state());
      var competing = new PublicationSlot(TransactionId.create(), InvocationId.create(),
          initial.ownerEpoch(), initial.publishedSequence(), initial.publishedRevision(),
          initial.publishedSequence() + 1, initial.publishedRevision() + 1, true, PROFILE, PROFILE);
      control.state.set(initial.publish(competing).finalizePublication(competing.transactionId()));
      when(decisions.read(eq(competing.sequence()), any())).thenReturn(
          CompletableFuture.completedFuture(Optional.of(CommitDecision.from(competing))));
      assertInstanceOf(OwnerForwarding.Rejected.class,
          processor.resolveStale(null, old, null, scope).join());
      assertEquals(InvocationBinding.State.NOT_SELECTED, stored.get().state());
    }
  }

  @Test
  void serialMutationQueueCarriesTheAdmittedTicketIntoItsServiceScope()
      throws InterruptedException {
    var control = new MemoryControl(readyState());
    var owner = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    var ticketId = UUID.fromString("00000000-0000-0000-0000-000000000090");
    var queue = new SerialMutationQueue(1, 1024, Duration.ofSeconds(5));
    try (var scope = RequestScope.withoutDeadline()) {
      var result = BackupWriterTicketWork.run(control, "table-group", owner,
          BackupWriterTicket.Kind.OWNER_MUTATION, ticketId, scope, admitted ->
              queue.submit(1, admitted, serviceScope ->
                  BackupWriterTicketWork.runForCurrentOwner(control, "table-group",
                      BackupWriterTicket.Kind.OWNER_MUTATION, ticketId, serviceScope,
                      transferred -> CompletableFuture.completedFuture(
                          transferred.backupWriterTicket().orElseThrow()))));

      assertEquals(ticketId, result.join().ticketId());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    } finally {
      queue.close();
      queue.drained().join();
      assertTrue(queue.awaitTermination(Duration.ofSeconds(5)));
    }
  }

  @Test
  void publicationHandoffTransfersNonMutationTicketToDetachedServiceScope() throws Exception {
    var control = new MemoryControl(readyState());
    var initial = control.state.get();
    var owner = new CommitOwnerService.OwnerToken("owner", initial.ownerEpoch());
    var ticketId = UUID.fromString("00000000-0000-0000-0000-000000000091");
    var invocation = new InvocationId(ticketId);
    var binding = InvocationBinding.begin(invocation, PROFILE, PROFILE, TransactionId.create(),
        owner.epoch(), initial.publishedSequence(), initial.publishedRevision());
    var handoff = new BoundedPublicationHandoff(1, 1, Duration.ofSeconds(5));
    try (var scope = RequestScope.withoutDeadline()) {
      var operation = BackupWriterTicketWork.run(control, "table-group", owner,
          BackupWriterTicket.Kind.LEASE_RENEWAL, ticketId, scope, admitted ->
              handoff.transfer(binding, admitted, serviceScope ->
                  BackupWriterTicketWork.runForCurrentOwner(control, "table-group",
                      BackupWriterTicket.Kind.OWNER_MUTATION, ticketId, serviceScope,
                      transferred -> CompletableFuture.completedFuture(
                          transferred.backupWriterTicket().orElseThrow().kind()))));

      assertEquals(BackupWriterTicket.Kind.LEASE_RENEWAL, operation.join());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    } finally {
      handoff.close();
      handoff.drained().get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(handoff.awaitTermination(Duration.ofSeconds(5)));
    }
  }

  @Test
  void recoveryFinalizesSelectedLeasePublicationAfterOneOwnerTakeover() {
    var fixture = new SelectedLeaseRecoveryFixture(0);

    try (var scope = RequestScope.withoutDeadline()) {
      RecoveryManager.Result recovered = fixture.recovery.recover("owner-b", 100, 500, scope).join();

      assertEquals(RecoveryManager.State.FINALIZED, recovered.state());
      assertEquals(fixture.originalOwnerEpoch + 1, recovered.owner().orElseThrow().epoch());
      assertEquals(CommitOutcomeResolver.State.SELECTED_FINALIZED,
          recovered.resolution().orElseThrow().state());
      assertEquals(List.of(BackupWriterTicket.Kind.LEASE_RENEWAL), fixture.finalizationKinds);
      assertFinalizedAndDrained(fixture.control.state.get());
    }
  }

  @Test
  void recoveryPreservesSelectedLeaseTicketAcrossRepeatedOwnerTakeovers() {
    var fixture = new SelectedLeaseRecoveryFixture(1);

    try (var scope = RequestScope.withoutDeadline()) {
      BackendFailure firstFailure = assertInstanceOf(BackendFailure.class,
          failure(fixture.recovery.recover("owner-b", 100, 500, scope)));

      assertEquals(BackendFailure.Category.UNAVAILABLE, firstFailure.category());
      CommitState reboundByB = fixture.control.state.get();
      assertEquals("owner-b", reboundByB.ownerInstance().orElseThrow());
      assertEquals(fixture.originalOwnerEpoch + 1, reboundByB.ownerEpoch());
      BackupWriterTicket reboundTicket = reboundByB.backupWriterTickets().getFirst();
      assertEquals(BackupWriterTicketWork.ticketIdForInvocation(
          reboundByB.publication().orElseThrow().invocationId()), reboundTicket.ticketId());
      assertEquals("table-group", reboundTicket.tableGroupId());
      assertEquals(PROFILE, reboundTicket.profileFingerprint());
      assertEquals("owner-b", reboundTicket.ownerInstance());
      assertEquals(reboundByB.ownerEpoch(), reboundTicket.ownerEpoch());
      assertEquals(BackupWriterTicket.Kind.LEASE_RENEWAL, reboundTicket.kind());
      assertTrue(reboundByB.publication().isPresent());
    }

    try (var scope = RequestScope.withoutDeadline()) {
      RecoveryManager.Result recovered = fixture.recovery.recover("owner-c", 600, 900, scope).join();

      assertEquals(RecoveryManager.State.FINALIZED, recovered.state());
      assertEquals(fixture.originalOwnerEpoch + 2, recovered.owner().orElseThrow().epoch());
      assertEquals(List.of(BackupWriterTicket.Kind.LEASE_RENEWAL,
          BackupWriterTicket.Kind.LEASE_RENEWAL), fixture.finalizationKinds);
      assertFinalizedAndDrained(fixture.control.state.get());
    }
  }

  @Test
  void backgroundWriterTicketRemainsUntilPhysicalProducerDrain() {
    var control = new MemoryControl(readyState());
    var owner = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    var producer = new CompletableFuture<Void>();
    try (var scope = RequestScope.withoutDeadline()) {
      var operation = BackupWriterTicketGuard.run(control, "table-group", owner,
          BackupWriterTicket.Kind.GC, scope, child -> {
            assertTrue(child.startIfOpen(() -> child.trackPhysicalProducer(producer)));
            return CompletableFuture.completedFuture("done");
          });

      assertEquals(1, control.state.get().backupWriterTickets().size());
      var operationId = UUID.fromString("00000000-0000-0000-0000-000000000081");
      mutate(control, state -> state.beginBackupMaintenance(operationId));
      try (var deniedScope = RequestScope.withoutDeadline()) {
        var late = new BackupWriterTicketManager(control).acquire(
            UUID.fromString("00000000-0000-0000-0000-000000000082"), "table-group",
            BackupWriterTicket.Kind.HISTORY_GC, owner.instance(), owner.epoch(), deniedScope);
        assertInstanceOf(BackendFailure.class, failure(late));
      }
      assertFalseCompleted(operation);

      producer.complete(null);
      assertEquals("done", operation.join());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    }
  }

  @Test
  void periodicWorkerRetryReusesTicketAfterUnknownOutcome() {
    var control = new MemoryControl(readyState());
    var owner = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    long initialVersion = control.state.get().stateVersion();
    var ticketId = BackupWriterTicketGuard.workerTicketId("table-group", owner,
        BackupWriterTicket.Kind.EVENT_BACKFILL, "event-history-backfill");

    try (var failedScope = RequestScope.withoutDeadline()) {
      var failed = BackupWriterTicketGuard.runForWorker(control, "table-group", owner,
          BackupWriterTicket.Kind.EVENT_BACKFILL, "event-history-backfill", failedScope,
          ignored -> CompletableFuture.failedFuture(
              new BackendFailure(BackendFailure.Category.UNAVAILABLE)));

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(failed)).category());
      assertEquals(List.of(ticketId), control.state.get().backupWriterTickets().stream()
          .map(BackupWriterTicket::ticketId).toList());
    }

    try (var retryScope = RequestScope.withoutDeadline()) {
      var retried = BackupWriterTicketGuard.runForWorker(control, "table-group", owner,
          BackupWriterTicket.Kind.EVENT_BACKFILL, "event-history-backfill",
          retryScope, ignored -> CompletableFuture.completedFuture("complete"));

      assertEquals("complete", retried.join());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
      assertEquals(initialVersion + 2, control.state.get().stateVersion());
    }
  }

  @Test
  void legacyBackgroundWorkerRunsWithoutAUnsupportedBackupTicket() {
    CommitState legacy = CommitState.initial(PROFILE, 1).claimOwner("owner", 10, 50)
        .enableAuthorizationBarrier("owner", 1, 11);
    var control = new MemoryControl(legacy);
    var owner = new CommitOwnerService.OwnerToken("owner", legacy.ownerEpoch());
    var staleOwner = new CommitOwnerService.OwnerToken("owner", legacy.ownerEpoch() - 1);
    var invoked = new java.util.concurrent.atomic.AtomicBoolean();

    try (var scope = RequestScope.withoutDeadline()) {
      var stale = BackupWriterTicketGuard.runForWorker(control, "table-group", staleOwner,
          BackupWriterTicket.Kind.PHYSICAL_GC, "physical-gc-maintenance", scope,
          ignored -> {
            invoked.set(true);
            return CompletableFuture.completedFuture("must not run");
          });

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(stale)).category());
      assertFalse(invoked.get());
    }

    try (var scope = RequestScope.withoutDeadline()) {
      var progress = BackupWriterTicketGuard.runForWorker(control, "table-group", owner,
          BackupWriterTicket.Kind.PHYSICAL_GC, "physical-gc-maintenance", scope,
          ignored -> CompletableFuture.completedFuture("progressed"));

      assertEquals("progressed", progress.join());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
      assertThrows(IllegalStateException.class, () -> control.state.get().beginBackupMaintenance(
          UUID.fromString("00000000-0000-0000-0000-000000000094")));
    }
  }

  @Test
  void ownerlessLegacyControlRetainsCurrentWriterBehavior() {
    CommitState legacy = CommitState.initial(PROFILE, 1);
    var control = new MemoryControl(legacy);
    var invoked = new java.util.concurrent.atomic.AtomicBoolean();

    assertTrue(legacy.ownerInstance().isEmpty());
    try (var scope = RequestScope.withoutDeadline()) {
      var result = BackupWriterTicketWork.runForCurrentOwner(control, "table-group",
          BackupWriterTicket.Kind.PRODUCER, scope, child -> {
            assertFalse(child.backupWriterTicket().isPresent());
            invoked.set(true);
            return CompletableFuture.completedFuture("legacy write");
          });

      assertEquals("legacy write", result.join());
      assertTrue(invoked.get());
      assertTrue(control.state.get().ownerInstance().isEmpty());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
      assertEquals(legacy.stateVersion(), control.state.get().stateVersion());
    }

    invoked.set(false);
    var wrongGroup = new MemoryControl(legacy, "other-table-group");
    try (var scope = RequestScope.withoutDeadline()) {
      var result = BackupWriterTicketWork.runForCurrentOwner(wrongGroup, "table-group",
          BackupWriterTicket.Kind.PRODUCER, scope, child -> {
            invoked.set(true);
            return CompletableFuture.completedFuture("must not run");
          });

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(result)).category());
      assertFalse(invoked.get());
    }
  }

  @Test
  void legacyOwnerCompactRunsWithoutUnsupportedBackupTicket() {
    CommitState legacy = CommitState.initial(PROFILE, 1).claimOwner("owner", 10, 50)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .enableAuthorizationBarrier("owner", 5, 15);
    var control = new MemoryControl(legacy);
    var owner = new CommitOwnerService.OwnerToken("owner", legacy.ownerEpoch());
    var staleOwner = new CommitOwnerService.OwnerToken("owner", legacy.ownerEpoch() - 1);
    var invoked = new java.util.concurrent.atomic.AtomicBoolean();

    assertEquals(CommitState.EVENT_INDEX_FORMAT_VERSION, legacy.formatVersion());
    assertTrue(legacy.supportsAuthorizationBarrier());
    assertTrue(legacy.supportsEventRevisionIndex());
    assertTrue(legacy.eventRegistryNamespace().isEmpty());
    assertEquals(0, legacy.compactRevision());

    try (var scope = RequestScope.withoutDeadline()) {
      var selected = BackupWriterTicketGuard.run(control, "table-group", owner,
          BackupWriterTicket.Kind.COMPACTION, scope, child -> {
            assertFalse(child.backupWriterTicket().isPresent());
            invoked.set(true);
            return CompletableFuture.completedFuture("logical compact selected");
          });

      assertEquals("logical compact selected", selected.join());
      assertTrue(invoked.get());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
      assertEquals(legacy.stateVersion(), control.state.get().stateVersion());
    }

    invoked.set(false);
    try (var scope = RequestScope.withoutDeadline()) {
      var untrackedMutation = BackupWriterTicketGuard.run(control, "table-group", owner,
          BackupWriterTicket.Kind.OWNER_MUTATION, scope, child -> {
            invoked.set(true);
            return CompletableFuture.completedFuture("must not run");
          });

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(untrackedMutation)).category());
      assertFalse(invoked.get());
    }

    invoked.set(false);
    try (var scope = RequestScope.withoutDeadline()) {
      var stale = BackupWriterTicketGuard.run(control, "table-group", staleOwner,
          BackupWriterTicket.Kind.COMPACTION, scope, child -> {
            invoked.set(true);
            return CompletableFuture.completedFuture("must not run");
          });

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(stale)).category());
      assertFalse(invoked.get());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    }
  }

  @Test
  void publicationInFlightBackfillReleasesTicketOnlyAfterCleanDrain() {
    var control = new MemoryControl(readyState());
    var owner = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    var backfill = mock(EventBackfillCycle.class);
    var tailer = mock(EventTailerCycle.class);
    var publicationInFlight = new BackendFailure(BackendFailure.Category.UNAVAILABLE,
        new EventBackfillCycle.ReadinessFailure(
            EventBackfillCycle.ReadinessFailureCode.PUBLICATION_IN_FLIGHT));
    when(backfill.run(eq(owner), any(RequestScope.class)))
        .thenReturn(CompletableFuture.failedFuture(publicationInFlight));
    var cycle = new EventHistoryCycle("table-group", backfill, tailer, control, new RequestMetrics());

    try (var scope = RequestScope.withoutDeadline()) {
      var result = cycle.run(Optional.of(owner), scope).join();

      assertFalse(result.progressed());
      assertFalse(result.finished());
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
      verify(tailer, never()).run(any(), any());
    }

    var uncertainControl = new MemoryControl(readyState());
    var uncertainOwner = new CommitOwnerService.OwnerToken("owner", uncertainControl.state.get().ownerEpoch());
    var uncertainBackfill = mock(EventBackfillCycle.class);
    var cleanupFailure = new BackendFailure(BackendFailure.Category.UNAVAILABLE,
        new EventBackfillCycle.ReadinessFailure(
            EventBackfillCycle.ReadinessFailureCode.PUBLICATION_IN_FLIGHT));
    cleanupFailure.addSuppressed(new IllegalStateException("backfill cleanup failed"));
    when(uncertainBackfill.run(eq(uncertainOwner), any(RequestScope.class)))
        .thenReturn(CompletableFuture.failedFuture(cleanupFailure));
    var uncertainCycle = new EventHistoryCycle("table-group", uncertainBackfill,
        mock(EventTailerCycle.class), uncertainControl, new RequestMetrics());

    try (var scope = RequestScope.withoutDeadline()) {
      var failure = failure(uncertainCycle.run(Optional.of(uncertainOwner), scope));

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure).category());
      assertEquals(1, uncertainControl.state.get().backupWriterTickets().size());
    }
  }

  @Test
  void recoveryCannotInferTheWriterKindFromASelectedLeaseWithoutItsTicket() {
    var fixture = new SelectedLeaseRecoveryFixture(0);
    CommitState selected = fixture.control.state.get();
    var ticket = selected.backupWriterTickets().getFirst();
    assertEquals(BackupWriterTicket.Kind.LEASE_RENEWAL, ticket.kind());
    CommitState missing = selected.releaseBackupWriter(ticket.ticketId());
    fixture.control.state.set(missing);

    try (var scope = RequestScope.withoutDeadline()) {
      Clock clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
      var failure = failure(SelectedPublicationRecovery.resumeIfPending(fixture.control,
          fixture.invocations, fixture.finalizer, fixture.originalOwner, clock, scope));
      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure).category());
      assertEquals(missing, fixture.control.state.get());
      assertTrue(fixture.finalizationKinds.isEmpty());
    }
  }

  @Test
  void recoveryRejectsFinalizerSuccessWhileControlStillHasThePublication() {
    var fixture = new SelectedLeaseRecoveryFixture(0);
    CommitState selected = fixture.control.state.get();
    CommitFinalizer premature = (invocation, pending, scope) -> CompletableFuture.completedFuture(
        new CommitOutcomeResolver.Resolution(CommitOutcomeResolver.State.SELECTED_FINALIZED,
            pending.decision(), Optional.empty()));

    try (var scope = RequestScope.withoutDeadline()) {
      Clock clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
      var failure = failure(SelectedPublicationRecovery.resumeIfPending(fixture.control,
          fixture.invocations, premature, fixture.originalOwner, clock, scope));
      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure).category());
      assertEquals(selected, fixture.control.state.get());
    }
  }

  @Test
  void gcWorkersFinishPendingPublicationUsingItsOwnTicket() {
    for (var kind : List.of(BackupWriterTicket.Kind.GC, BackupWriterTicket.Kind.PHYSICAL_GC)) {
      var fixture = new SelectedLeaseRecoveryFixture(0);
      var owner = fixture.originalOwner;
      String workerName = kind == BackupWriterTicket.Kind.GC
          ? "gc-checkpoint" : "physical-gc-maintenance";
      Clock clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
      try (var scope = RequestScope.withoutDeadline()) {
        BackupWriterTicketGuard.runForWorker(fixture.control, "table-group", owner, kind,
            workerName, scope, admitted -> SelectedPublicationRecovery.resumeIfPending(
                fixture.control, fixture.invocations, fixture.finalizer, owner, clock, admitted,
                kind, workerName)).join();
        assertFinalizedAndDrained(fixture.control.state.get());
        assertEquals(List.of(BackupWriterTicket.Kind.LEASE_RENEWAL), fixture.finalizationKinds);
      }
    }
  }

  @Test
  void eventBackfillRetryFinalizesPublicationLeftPendingByUnknownOutcome() {
    var fixture = new SelectedLeaseRecoveryFixture(1, 1);
    var owner = fixture.originalOwner;
    UUID selectedTicketId = BackupWriterTicketWork.ticketIdForInvocation(
        fixture.control.state.get().publication().orElseThrow().invocationId());
    UUID workerTicketId = BackupWriterTicketGuard.workerTicketId("table-group", owner,
        BackupWriterTicket.Kind.EVENT_BACKFILL,
        BackupWriterTicketGuard.EVENT_HISTORY_BACKFILL_WORKER);

    try (var failedScope = RequestScope.withoutDeadline()) {
      var failed = resumeEventBackfill(fixture, fixture.invocations, fixture.finalizer,
          failedScope);

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(failed)).category());
      assertEquals(Set.of(selectedTicketId, workerTicketId), fixture.control.state.get()
          .backupWriterTickets().stream().map(BackupWriterTicket::ticketId)
          .collect(java.util.stream.Collectors.toSet()));
      assertTrue(fixture.control.state.get().publication().isPresent());
      assertEquals(List.of(BackupWriterTicket.Kind.LEASE_RENEWAL), fixture.finalizationKinds);
    }
    mutate(fixture.control, state -> state.beginBackupMaintenance(
        UUID.fromString("00000000-0000-0000-0000-000000000089")));
    assertTrue(fixture.control.state.get().backupMaintenanceFence().orElseThrow().admissionClosed());

    try (var retryScope = RequestScope.withoutDeadline()) {
      var retried = resumeEventBackfill(fixture, fixture.invocations, fixture.finalizer,
          retryScope);

      retried.join();
      CommitState recovered = fixture.control.state.get();
      assertTrue(recovered.publication().isEmpty());
      assertEquals(recovered.publishedSequence(), recovered.finalizedSequence());
      assertEquals(recovered.publishedRevision(), recovered.finalizedRevision());
      assertTrue(recovered.backupWriterTickets().isEmpty());
      assertEquals(List.of(BackupWriterTicket.Kind.LEASE_RENEWAL,
          BackupWriterTicket.Kind.LEASE_RENEWAL), fixture.finalizationKinds);
    }
  }

  @Test
  void eventBackfillRecoveryRejectsMismatchedWorkerAndInvocationIdentities() {
    var fixture = new SelectedLeaseRecoveryFixture(0);
    CommitState selectedState = fixture.control.state.get();
    BackupWriterTicket invocationTicket = selectedState.backupWriterTickets().getFirst();
    var owner = fixture.originalOwner;
    UUID expectedWorkerId = BackupWriterTicketGuard.workerTicketId("table-group", owner,
        BackupWriterTicket.Kind.EVENT_BACKFILL,
        BackupWriterTicketGuard.EVENT_HISTORY_BACKFILL_WORKER);
    long generation = selectedState.backupFenceGeneration();

    BackupWriterTicket wrongGroup = new BackupWriterTicket(expectedWorkerId, "other-table-group",
        PROFILE, generation, owner.instance(), owner.epoch(), BackupWriterTicket.Kind.EVENT_BACKFILL);
    assertWorkerTicketRejected(fixture, wrongGroup);

    byte[] wrongProfileBytes = new byte[32];
    wrongProfileBytes[0] = 1;
    BackupWriterTicket wrongProfile = new BackupWriterTicket(expectedWorkerId, "table-group",
        ByteKey.copyOf(wrongProfileBytes), generation, owner.instance(), owner.epoch(),
        BackupWriterTicket.Kind.EVENT_BACKFILL);
    assertWorkerTicketRejected(fixture, wrongProfile);

    BackupWriterTicket wrongKind = new BackupWriterTicket(expectedWorkerId, "table-group",
        PROFILE, generation, owner.instance(), owner.epoch(), BackupWriterTicket.Kind.OWNER_MUTATION);
    assertWorkerTicketRejected(fixture, wrongKind);

    BackupWriterTicket staleOwner = new BackupWriterTicket(expectedWorkerId, "table-group",
        PROFILE, generation, owner.instance(), owner.epoch() - 1,
        BackupWriterTicket.Kind.EVENT_BACKFILL);
    assertWorkerTicketRejected(fixture, staleOwner);

    UUID otherWorkerId = BackupWriterTicketGuard.workerTicketId("table-group", owner,
        BackupWriterTicket.Kind.EVENT_BACKFILL, "different-worker");
    BackupWriterTicket wrongWorker = new BackupWriterTicket(otherWorkerId, "table-group",
        PROFILE, generation, owner.instance(), owner.epoch(), BackupWriterTicket.Kind.EVENT_BACKFILL);
    mutate(fixture.control, state -> state.admitBackupWriter(wrongWorker));
    assertWorkerTicketRejected(fixture, wrongWorker);

    var selected = selectedState.publication().orElseThrow();
    InvocationBinding wrongInvocation = InvocationBinding.begin(InvocationId.create(), PROFILE,
        PROFILE, selected.transactionId(), selected.ownerEpoch(), selected.baseSequence(),
        selected.baseRevision()).seal(selected.manifestRoot());
    InvocationRepository mismatchedInvocations = mock(InvocationRepository.class);
    when(mismatchedInvocations.read(any(), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(wrongInvocation)));
    try (var scope = RequestScope.withoutDeadline()) {
      var mismatch = failure(resumeEventBackfill(fixture, mismatchedInvocations,
          fixture.finalizer, scope));

      assertInstanceOf(IllegalStateException.class, mismatch);
      assertTrue(fixture.control.state.get().publication().isPresent());
      assertTrue(fixture.control.state.get().backupWriterTickets().contains(invocationTicket));
      assertTrue(fixture.finalizationKinds.isEmpty());
    }
  }

  @Test
  void eventBackfillRecoveryCancelsInvocationScopeAndWaitsForPhysicalDrain() {
    var fixture = new SelectedLeaseRecoveryFixture(0);
    var workerScope = RequestScope.withoutDeadline();
    var physicalProducer = new CompletableFuture<Void>();
    var finalization = new CompletableFuture<CommitOutcomeResolver.Resolution>();
    var invocationScope = new AtomicReference<RequestScope>();
    Set<UUID> expectedTickets = Set.of(
        BackupWriterTicketWork.ticketIdForInvocation(fixture.invocation.invocationId()),
        BackupWriterTicketGuard.workerTicketId("table-group", fixture.originalOwner,
            BackupWriterTicket.Kind.EVENT_BACKFILL,
            BackupWriterTicketGuard.EVENT_HISTORY_BACKFILL_WORKER));
    CommitFinalizer blockedFinalizer = (invocation, publication, serviceScope) -> {
      assertTrue(serviceScope.backupWriterTicket().isEmpty());
      invocationScope.set(serviceScope);
      serviceScope.trackPhysicalProducer(physicalProducer);
      serviceScope.registerCleanup(() -> finalization.completeExceptionally(
          new BackendFailure(BackendFailure.Category.CANCELLED)));
      return finalization;
    };
    var attempt = resumeEventBackfill(fixture, fixture.invocations, blockedFinalizer,
        workerScope);

    try {
      assertTrue(workerScope.cancel());
      RequestScope detachedScope = assertInstanceOf(RequestScope.class, invocationScope.get());
      assertTrue(detachedScope.isCancelled());
      assertFalse(attempt.isDone());
      assertFalse(detachedScope.physicalProducersCompletion().toCompletableFuture().isDone());
      assertEquals(expectedTickets, fixture.control.state.get().backupWriterTickets().stream()
          .map(BackupWriterTicket::ticketId).collect(java.util.stream.Collectors.toSet()));
    } finally {
      physicalProducer.complete(null);
      workerScope.close();
    }

    assertEquals(BackendFailure.Category.CANCELLED,
        assertInstanceOf(BackendFailure.class, failure(attempt)).category());
    assertEquals(expectedTickets, fixture.control.state.get().backupWriterTickets().stream()
        .map(BackupWriterTicket::ticketId).collect(java.util.stream.Collectors.toSet()),
        "neither unresolved selected work nor its worker ticket is released before drain");
  }

  @Test
  void forwardedReplyDoesNotWaitForPhysicalDrainButTicketDoes() {
    var control = new MemoryControl(readyState());
    var producer = new CompletableFuture<Void>();
    var binding = new AtomicReference<InvocationBinding>();
    InvocationRepository invocations = new InvocationRepository() {
      @Override public CompletableFuture<Optional<InvocationBinding>> read(
          InvocationId invocationId, RequestScope scope) {
        return CompletableFuture.completedFuture(Optional.ofNullable(binding.get()));
      }
      @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
          InvocationBinding proposed, RequestScope scope) {
        return CompletableFuture.completedFuture(binding.compareAndSet(null, proposed)
            ? SystemRecordStore.CreateResult.CREATED : SystemRecordStore.CreateResult.ALREADY_PRESENT);
      }
      @Override public CompletableFuture<Boolean> compareAndSet(
          InvocationBinding expected, InvocationBinding replacement, RequestScope scope) {
        return CompletableFuture.completedFuture(binding.compareAndSet(expected, replacement));
      }
    };
    ByteKey authorizationDigest = ByteKey.copyOf(new byte[32]);
    var identity = new AuthorizedBackendIdentity("test-provider", "subject", "context",
        new AuthenticationScope("table-group", "profile"), Set.of("table-group"), 1);
    var request = new MutationForwardRequest("table-group", InvocationId.create(),
        MutationForwardRequest.digest("table-group", ByteKey.copyOf(new byte[] {1, 2, 3})),
        authorizationDigest, ByteKey.copyOf("ctx-1".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
        control.state.get().ownerEpoch(),
        MutationForwardRequest.MAX_TIMEOUT_NANOS, MutationForwardRequest.MAX_HOPS,
        ByteKey.copyOf(new byte[] {1, 2, 3}));
    var receiver = new MutationForwardReceiver(control, new InvocationService(invocations),
        (peer, forwarded, barrierGeneration, scope) -> CompletableFuture.completedFuture(
            CommitAuthorizationProofTestSupport.verified(identity, authorizationDigest, barrierGeneration)),
        (forwarded, selected, authorization, scope) -> {
          scope.trackPhysicalProducer(producer);
          return CompletableFuture.completedFuture(new OwnerForwarding.Completed(
              forwarded.invocationId().bytes()));
        }, Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC));
    var scope = RequestScope.withoutDeadline();
    try {
      var response = receiver.receive("peer", request, scope);
      assertTrue(response.isDone(), "the durable owner result must be returned before cleanup drain");
      assertInstanceOf(OwnerForwarding.Completed.class, response.join());
      assertEquals(1, control.state.get().backupWriterTickets().size(),
          "the maintenance ticket remains active until the actual producer drains");

      scope.close();
      assertFalse(scope.cleanupCompletion().toCompletableFuture().isDone());
      producer.complete(null);
      scope.cleanupOutcomeCompletion().toCompletableFuture().join();
      assertTrue(control.state.get().backupWriterTickets().isEmpty());
    } finally {
      producer.complete(null);
      scope.close();
    }
  }

  @Test
  void staleOwnerCannotAcquireAfterFenceAbortAndOwnerTakeover() {
    var control = new MemoryControl(readyState());
    var old = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000083");
    mutate(control, state -> state.beginBackupMaintenance(operationId));
    mutate(control, state -> state.abortBackupMaintenance(operationId));
    mutate(control, state -> state.claimOwner("next-owner", 100, 200));

    try (var scope = RequestScope.withoutDeadline()) {
      var late = new BackupWriterTicketManager(control).acquire(
          UUID.fromString("00000000-0000-0000-0000-000000000084"), "table-group",
          BackupWriterTicket.Kind.GC, old.instance(), old.epoch(), scope);
      assertInstanceOf(BackendFailure.class, failure(late));
    }
    assertEquals(BackupMaintenanceFence.Phase.ABORTED,
        control.state.get().backupMaintenanceFence().orElseThrow().phase());
  }

  @Test
  void ownerTakeoverFencesStaleTicketAndKeepsBackupClosureBlockedUntilRelease() {
    var control = new MemoryControl(readyState());
    var oldOwner = new CommitOwnerService.OwnerToken("owner", control.state.get().ownerEpoch());
    var tickets = new BackupWriterTicketManager(control);
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-0000000000a1");
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-0000000000a2");

    try (var scope = RequestScope.withoutDeadline()) {
      BackupWriterTicket ticket = tickets.acquire(ticketId, "table-group",
          BackupWriterTicket.Kind.GC, oldOwner.instance(), oldOwner.epoch(), scope).join();
      mutate(control, state -> state.claimOwner("next-owner", 100, 200));

      assertFalse(tickets.isAdmitted(ticket, scope).join());
      assertTrue(control.state.get().backupWriterTickets().contains(ticket));

      mutate(control, state -> state.beginBackupMaintenance(operationId).markBackupDraining(operationId));
      assertThrows(IllegalStateException.class,
          () -> control.state.get().beginBackupClosure(operationId));

      tickets.release(ticket, scope).join();
      mutate(control, state -> state.beginBackupClosure(operationId));
      assertEquals(BackupMaintenanceFence.Phase.VERIFYING_CLOSURE,
          control.state.get().backupMaintenanceFence().orElseThrow().phase());
    }
  }

  @Test
  void closureRejectsMissingIndexForEveryRetainedKeyChangingDecision() {
    var state = readyState(10);
    var transaction = new TransactionId(
        UUID.fromString("00000000-0000-0000-0000-000000000085"));
    var invocation = new InvocationId(
        UUID.fromString("00000000-0000-0000-0000-000000000086"));
    var key = ByteKey.copyOf(new byte[] {1});
    var candidateDirectory = new ManifestChildReference(ByteKey.copyOf(new byte[] {2}),
        ByteKey.copyOf(new byte[32]), 0, 0, key, key, 1, 1, 1, 0);
    var events = new EventReference(ByteKey.copyOf(new byte[] {3}),
        ByteKey.copyOf(new byte[32]), 0, 0, 1, 1, 1, 0);
    var root = ManifestRoot.create(transaction, state.ownerEpoch(), 2, 6, 1, 1,
        Optional.of(candidateDirectory), 1, 1, Optional.of(events));
    var decision = new CommitDecision(transaction, invocation, 3, 6, 7,
        root.systemIdentity(), root.digest(), true);
    var index = EventRevisionIndex.fromSelected(decision, root);

    assertTrue(TableGroupBackupClosureVerifier.requiresRetainedEventIndex(state, decision));
    assertThrows(IllegalStateException.class, () ->
        TableGroupBackupClosureVerifier.validateRetainedEventIndex(
            state, decision, root, Optional.empty()));
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.validateRetainedEventIndex(
        state, decision, root, Optional.of(index)));
    var wrongIndex = new EventRevisionIndex(decision, new EventReference(
        ByteKey.copyOf(new byte[] {4}), events.digest(), 0, 0, 1, 1, 1, 0));
    assertThrows(IllegalStateException.class, () ->
        TableGroupBackupClosureVerifier.validateRetainedEventIndex(
            state, decision, root, Optional.of(wrongIndex)));

    var compacted = state.selectCompaction(9,
        new InvocationId(UUID.fromString("00000000-0000-0000-0000-000000000087")));
    assertFalse(TableGroupBackupClosureVerifier.requiresRetainedEventIndex(compacted, decision));
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.validateRetainedEventIndex(
        compacted, decision, root, Optional.empty()));
  }

  @Test
  void closureAcceptsSealedInvocationWhenDurableDecisionBindsItsTransactionAndRoot() {
    var transaction = TransactionId.create();
    var invocationId = InvocationId.create();
    var root = ByteKey.copyOf(new byte[] {11});
    var decision = new CommitDecision(transaction, invocationId, 1, 1, 2,
        root, PROFILE, true);
    var preparing = InvocationBinding.begin(invocationId, PROFILE, PROFILE,
        transaction, 1, 0, 1);
    var sealed = preparing.seal(root);
    var selected = sealed.selected(ByteKey.copyOf(new byte[] {12}));

    assertTrue(TableGroupBackupClosureVerifier.matchesDecisionBinding(decision, sealed));
    assertTrue(TableGroupBackupClosureVerifier.matchesDecisionBinding(decision, selected));
    assertTrue(TableGroupBackupClosureVerifier.matchesDecisionBinding(
        decision, selected.closeQueryWindow()));
    assertFalse(TableGroupBackupClosureVerifier.matchesDecisionBinding(decision, preparing));
    assertFalse(TableGroupBackupClosureVerifier.matchesDecisionBinding(new CommitDecision(
        TransactionId.create(), invocationId, 1, 1, 2, root, PROFILE, true), sealed));
    assertFalse(TableGroupBackupClosureVerifier.matchesDecisionBinding(new CommitDecision(
        transaction, invocationId, 1, 1, 2, ByteKey.copyOf(new byte[] {13}), PROFILE, true), sealed));
    assertFalse(TableGroupBackupClosureVerifier.matchesDecisionBinding(new CommitDecision(
        transaction, InvocationId.create(), 1, 1, 2, root, PROFILE, true), sealed));
  }

  @Test
  void closureRejectsARequestOutsideTheBoundPhysicalTableGroupBeforeScanning() {
    ByteKey profile = ByteKey.copyOf(new byte[32]);
    var request = new io.etcdhbase.admin.backup.BackupClosureVerifier.Request(
        UUID.fromString("00000000-0000-0000-0000-000000000088"), 1, "other-group",
        profile, "owner", 1, 0, 0);
    var matchingRequest = new io.etcdhbase.admin.backup.BackupClosureVerifier.Request(
        UUID.fromString("00000000-0000-0000-0000-000000000088"), 1, "bound-group",
        profile, "owner", 1, 0, 0);

    assertThrows(CompletionException.class, () -> TableGroupBackupClosureVerifier.requireBoundTableGroup(
        request, "bound-group", profile, "bound-group", Optional.of("bound-group")).join());
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.requireBoundTableGroup(
        matchingRequest, "bound-group", profile, "bound-group", Optional.of("bound-group")).join());
  }

  @Test
  void closureRequiresTheSelectedWatchRegistryBeforeReadingPinRoots() {
    assertThrows(CompletionException.class,
        () -> TableGroupBackupClosureVerifier.requireWatchPinRegistry(true, false).join());
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.requireWatchPinRegistry(true, true).join());
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.requireWatchPinRegistry(false, false).join());
  }

  @Test
  void closureCursorAcceptsPhysicalLengthFramedOrderAndRejectsNoProgress() {
    var shortIdentity = ByteKey.copyOf(new byte[] {9});
    var longIdentity = ByteKey.copyOf(new byte[] {1, 1});
    var shortEntry = new SystemRecordEntry(shortIdentity, ByteKey.copyOf(new byte[] {1}));
    var longEntry = new SystemRecordEntry(longIdentity, ByteKey.copyOf(new byte[] {2}));
    var firstPage = new SystemRecordPage(List.of(shortEntry), Optional.of(shortIdentity), false,
        2, 1, 1, List.of(shortIdentity));
    var secondPage = new SystemRecordPage(List.of(longEntry), Optional.of(longIdentity), true,
        2, 1, 1, List.of(longIdentity));

    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.validatePageCursor(Optional.empty(), firstPage));
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.validatePageCursor(
        Optional.of(shortIdentity), secondPage));
    assertThrows(IllegalStateException.class, () -> TableGroupBackupClosureVerifier.validatePageCursor(
        Optional.of(longIdentity), secondPage));
  }

  @Test
  void closureLeaseEnumerationMustResolveTheExactStateAtTheCut() {
    long leaseId = 17;
    long sequence = 8;
    var identity = io.etcdhbase.core.lease.LeaseRecordIdentity.stateVersion(leaseId, sequence);
    var state = io.etcdhbase.core.lease.LeaseState.grant(
        new io.etcdhbase.core.lease.LeaseIdentity(leaseId, 1), 60, 10_000, sequence);
    var row = new SystemRecordEntry(identity,
        io.etcdhbase.hbase.codec.LeaseStateMessages.encode(state));
    var enumeration = io.etcdhbase.core.lease.LeaseRecordIdentity.enumeration(leaseId);
    var pointer = new io.etcdhbase.core.lease.LeaseEnumerationPointer(sequence);

    assertTrue(TableGroupBackupClosureVerifier.leaseEnumerationMatches(
        enumeration, pointer, sequence, row));
    assertFalse(TableGroupBackupClosureVerifier.leaseEnumerationMatches(
        enumeration, pointer, sequence, null));
    assertFalse(TableGroupBackupClosureVerifier.leaseEnumerationMatches(
        enumeration, new io.etcdhbase.core.lease.LeaseEnumerationPointer(sequence + 1),
        sequence, row));
    assertTrue(TableGroupBackupClosureVerifier.leaseEnumerationMatches(
        enumeration, new io.etcdhbase.core.lease.LeaseEnumerationPointer(sequence + 1),
        sequence, null), "a pointer newer than the cut is not dereferenced at this cut");
    var otherLease = io.etcdhbase.core.lease.LeaseState.grant(
        new io.etcdhbase.core.lease.LeaseIdentity(leaseId + 1, 1), 60, 10_000, sequence);
    assertFalse(TableGroupBackupClosureVerifier.leaseStateMatchesIdentity(identity, otherLease));
  }

  @Test
  void closureAcceptsAnOldLeaseEnumerationOnlyThroughItsMatchingRetirementTombstone() {
    long leaseId = 18;
    var identity = io.etcdhbase.core.lease.LeaseRecordIdentity.enumeration(leaseId);
    var tombstone = new RetirementTombstone(SystemRecordType.LEASE_ENUMERATION, identity,
        PROFILE, 1, InvocationId.create(), SystemRecordRetirement.Reason.UNREFERENCED_CLOSURE,
        0, 8);

    assertTrue(TableGroupBackupClosureVerifier.retirementTombstoneMatches(
        SystemRecordType.LEASE_ENUMERATION, identity, tombstone));
    assertFalse(TableGroupBackupClosureVerifier.retirementTombstoneMatches(
        SystemRecordType.LEASE_STATE, identity, tombstone));
    assertFalse(TableGroupBackupClosureVerifier.retirementTombstoneMatches(
        SystemRecordType.LEASE_ENUMERATION,
        io.etcdhbase.core.lease.LeaseRecordIdentity.enumeration(leaseId + 1), tombstone));
  }

  @Test
  void closureMemberDirectoryRootBindsEveryPageAndItsDigest() {
    var generationId = ByteKey.copyOf(new byte[] {1, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0});
    var binding = new io.etcdhbase.core.membership.DeploymentBindingFence(
        new io.etcdhbase.core.membership.DeploymentBinding.Key("trust", "bound-group", 7), 1, 1);
    var page = new io.etcdhbase.core.membership.MemberDirectoryStore.Page(
        "bound-group", 1, generationId, 0, 1, List.of(binding));
    var pages = List.of(page);
    var provisional = new io.etcdhbase.core.membership.MemberDirectoryStore.Root(
        "bound-group", 1, generationId, 1, 1, java.time.Instant.ofEpochSecond(100),
        ByteKey.copyOf(new byte[32]));
    var root = new io.etcdhbase.core.membership.MemberDirectoryStore.Root(
        "bound-group", 1, generationId, 1, 1, provisional.expiresAt(),
        MemberDirectoryDigests.compute(provisional, pages));
    var pageIdentity = TableGroupBackupClosureVerifier.memberDirectoryPageIdentity(1, generationId, 0);

    assertTrue(TableGroupBackupClosureVerifier.memberDirectoryPageMatches(
        pageIdentity, page, "bound-group"));
    assertTrue(TableGroupBackupClosureVerifier.memberDirectoryRootMatches(root, pages, "bound-group"));
    assertFalse(TableGroupBackupClosureVerifier.memberDirectoryRootMatches(root, List.of(), "bound-group"));
    assertFalse(TableGroupBackupClosureVerifier.memberDirectoryRootMatches(root, pages, "other-group"));
    byte[] corruptDigest = root.digest().bytes();
    corruptDigest[0] ^= 1;
    var corruptRoot = new io.etcdhbase.core.membership.MemberDirectoryStore.Root(
        "bound-group", 1, generationId, 1, 1, provisional.expiresAt(),
        ByteKey.copyOf(corruptDigest));
    assertFalse(TableGroupBackupClosureVerifier.memberDirectoryRootMatches(
        corruptRoot, pages, "bound-group"));
  }

  @Test
  void closureRejectsActiveWatchPinWhoseEventRootIsMissingOrNotVerified() {
    UUID transactionId = UUID.fromString("00000000-0000-0000-0000-000000000089");
    var rootIdentity = ByteKey.copyOf(new byte[] {9});
    var rootDigest = ByteKey.copyOf(new byte[32]);
    var watchProtection = new SnapshotGcBoundary.Protection(0, 0, 1,
        ByteKey.copyOf(new byte[16]), 4, 1,
        Optional.of(new TransactionId(transactionId)), Optional.of(rootIdentity), Optional.of(rootDigest));

    assertThrows(CompletionException.class, () -> TableGroupBackupClosureVerifier.validatePinRoots(
        java.util.List.of(watchProtection), java.util.Map.of(), java.util.Map.of()).join());
    var matchingRoot = new EventReference(rootIdentity, rootDigest, 0, 0, 1, 0, 1, 0);
    assertThrows(CompletionException.class, () -> TableGroupBackupClosureVerifier.validatePinRoots(
        java.util.List.of(watchProtection),
        java.util.Map.of(new TransactionId(transactionId), Optional.of(matchingRoot)),
        java.util.Map.of()).join());
    assertThrows(CompletionException.class, () -> TableGroupBackupClosureVerifier.validatePinRoots(
        java.util.List.of(watchProtection),
        java.util.Map.of(new TransactionId(transactionId), Optional.of(matchingRoot)),
        java.util.Map.of(rootIdentity, ByteKey.copyOf(new byte[] {1}))).join());
    assertDoesNotThrow(() -> TableGroupBackupClosureVerifier.validatePinRoots(
        java.util.List.of(watchProtection),
        java.util.Map.of(new TransactionId(transactionId), Optional.of(matchingRoot)),
        java.util.Map.of(rootIdentity, rootDigest)).join());

    var differentRoot = new EventReference(ByteKey.copyOf(new byte[] {10}), rootDigest,
        0, 0, 1, 0, 1, 0);
    assertThrows(CompletionException.class, () -> TableGroupBackupClosureVerifier.validatePinRoots(
        java.util.List.of(watchProtection),
        java.util.Map.of(new TransactionId(transactionId), Optional.of(differentRoot)),
        java.util.Map.of(rootIdentity, rootDigest)).join());
  }

  private static void assertFalseCompleted(CompletableFuture<?> future) {
    assertTrue(!future.isDone());
  }

  private static CommitState readyState() {
    return readyState(PROFILE, 7);
  }

  private static CommitState readyState(long initialRevision) {
    return readyState(PROFILE, initialRevision);
  }

  private static CommitState readyState(ByteKey profile) {
    return readyState(profile, 7);
  }

  private static CommitState readyState(ByteKey profile, long initialRevision) {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(profile, initialRevision).claimOwner("owner", 10, 50)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  private static void assertFinalizedAndDrained(CommitState state) {
    assertTrue(state.publication().isEmpty());
    assertEquals(state.publishedSequence(), state.finalizedSequence());
    assertEquals(state.publishedRevision(), state.finalizedRevision());
    assertTrue(state.backupWriterTickets().isEmpty());
  }

  private static CompletableFuture<Void> resumeEventBackfill(SelectedLeaseRecoveryFixture fixture,
      InvocationRepository invocations, CommitFinalizer finalizer, RequestScope scope) {
    var owner = fixture.originalOwner;
    Clock clock = Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC);
    return BackupWriterTicketGuard.runForWorker(fixture.control, "table-group", owner,
        BackupWriterTicket.Kind.EVENT_BACKFILL,
        BackupWriterTicketGuard.EVENT_HISTORY_BACKFILL_WORKER, scope,
        admitted -> SelectedPublicationRecovery.resumeIfPending(fixture.control, invocations,
            finalizer, owner, clock, admitted));
  }

  private static void assertWorkerTicketRejected(SelectedLeaseRecoveryFixture fixture,
      BackupWriterTicket ticket) {
    try (var scope = RequestScope.withoutDeadline()) {
      scope.attachBackupWriterTicket(ticket);
      var rejected = SelectedPublicationRecovery.resumeIfPending(fixture.control,
          fixture.invocations, fixture.finalizer, fixture.originalOwner,
          Clock.fixed(Instant.ofEpochMilli(20), ZoneOffset.UTC), scope);

      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure(rejected)).category());
      assertTrue(fixture.control.state.get().publication().isPresent());
      assertTrue(fixture.finalizationKinds.isEmpty());
    }
  }

  private static InvocationRepository invocationRepository(InvocationBinding binding) {
    return new InvocationRepository() {
      @Override public CompletableFuture<Optional<InvocationBinding>> read(
          InvocationId invocationId, RequestScope scope) {
        return CompletableFuture.completedFuture(binding.invocationId().equals(invocationId)
            ? Optional.of(binding) : Optional.empty());
      }
      @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
          InvocationBinding proposed, RequestScope scope) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
      }
      @Override public CompletableFuture<Boolean> compareAndSet(
          InvocationBinding expected, InvocationBinding replacement, RequestScope scope) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
      }
    };
  }

  private static Throwable failure(CompletableFuture<?> future) {
    return org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.CompletionException.class,
        future::join).getCause();
  }

  private static void mutate(MemoryControl control,
      java.util.function.UnaryOperator<CommitState> transition) {
    CommitState observed = control.state.get();
    CommitState replacement = transition.apply(observed);
    try (var scope = RequestScope.withoutDeadline()) {
      assertTrue(control.compareAndSet(new ControlSnapshot(observed, control.token(observed)),
          replacement, scope).join());
    }
  }

  private static final class MemoryControl implements CommitControlStore {
    private final AtomicReference<CommitState> state;
    private final String tableGroupId;
    private MemoryControl(CommitState initial) { this(initial, "table-group"); }
    private MemoryControl(CommitState initial, String tableGroupId) {
      state = new AtomicReference<>(initial);
      this.tableGroupId = tableGroupId;
    }
    @Override public Optional<String> tableGroupId() { return Optional.of(tableGroupId); }
    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      var current = state.get();
      return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(current, token(current))));
    }
    @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState initialState,
        RequestScope scope) {
      return CompletableFuture.failedFuture(new UnsupportedOperationException());
    }
    @Override public CompletableFuture<Boolean> compareAndSet(ControlSnapshot observed,
        CommitState replacement, RequestScope scope) {
      if (state.get().stateVersion() != observed.state().stateVersion()) {
        return CompletableFuture.completedFuture(false);
      }
      state.set(replacement);
      return CompletableFuture.completedFuture(true);
    }
    private byte[] token(CommitState current) {
      return java.nio.ByteBuffer.allocate(Long.BYTES).putLong(current.stateVersion()).array();
    }
  }

  private static final class SelectedLeaseRecoveryFixture {
    private final MemoryControl control;
    private final RecoveryManager recovery;
    private final long originalOwnerEpoch;
    private final CommitOwnerService.OwnerToken originalOwner;
    private final InvocationBinding invocation;
    private final InvocationRepository invocations;
    private final CommitFinalizer finalizer;
    private final List<BackupWriterTicket.Kind> finalizationKinds = new java.util.ArrayList<>();

    private SelectedLeaseRecoveryFixture(int decisionReadFailures) {
      this(decisionReadFailures, 0);
    }

    private SelectedLeaseRecoveryFixture(int decisionReadFailures,
        int decisionCreateUnknownResponses) {
      CommitState initial = readyState();
      originalOwnerEpoch = initial.ownerEpoch();
      originalOwner = new CommitOwnerService.OwnerToken(
          initial.ownerInstance().orElseThrow(), initial.ownerEpoch());
      TransactionId transactionId = TransactionId.create();
      InvocationId invocationId = InvocationId.create();
      ManifestRoot root = ManifestRoot.create(transactionId, originalOwner.epoch(),
          initial.publishedSequence(), initial.publishedRevision(), 0, 0, Optional.empty());
      invocation = InvocationBinding.begin(invocationId, PROFILE, PROFILE,
          transactionId, originalOwner.epoch(), initial.publishedSequence(), initial.publishedRevision())
          .seal(root.systemIdentity());
      PublicationSlot slot = new PublicationSlot(transactionId, invocationId, originalOwner.epoch(),
          initial.publishedSequence(), initial.publishedRevision(), initial.publishedSequence() + 1,
          initial.publishedRevision(), false, root.systemIdentity(), root.digest());
      long generation = initial.formatVersion() < CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
          ? 1 : initial.backupFenceGeneration();
      BackupWriterTicket ticket = new BackupWriterTicket(
          BackupWriterTicketWork.ticketIdForInvocation(invocationId), "table-group", PROFILE,
          generation, originalOwner.instance(), originalOwner.epoch(),
          BackupWriterTicket.Kind.LEASE_RENEWAL);
      control = new MemoryControl(initial.admitBackupWriter(ticket).publish(slot));

      CommitDecision decision = CommitDecision.from(slot);
      var decisions = new RecoveryDecisionRepository(decision, decisionReadFailures,
          decisionCreateUnknownResponses, finalizationKinds);
      CommitOutcomeResolver outcomes = new CommitOutcomeResolver(control, decisions);
      ManifestRepository manifests = mock(ManifestRepository.class);
      when(manifests.readRoot(eq(root.systemIdentity()), any(RequestScope.class)))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(root)));
      finalizer = new CommitFinalizationService(control, outcomes, decisions,
          new ManifestCatalog(manifests), noOpMaterialization());
      invocations = invocationRepository(invocation);
      recovery = new RecoveryManager(PROFILE, control, new CommitOwnerService(control),
          invocations, outcomes, finalizer);
    }
  }

  private static MaterializationStore noOpMaterialization() {
    return new MaterializationStore() {
      @Override
      public CompletableFuture<ApplyResult> applySelected(
          CommitDecision decision, PreparedCandidate candidate, RequestScope scope) {
        return CompletableFuture.completedFuture(ApplyResult.APPLIED);
      }

      @Override
      public CompletableFuture<Void> preflight(PreparedCandidate candidate, RequestScope scope) {
        return CompletableFuture.completedFuture(null);
      }
    };
  }

  private static final class RecoveryDecisionRepository implements CommitDecisionRepository {
    private final CommitDecision decision;
    private final AtomicInteger readFailuresRemaining;
    private final AtomicInteger createUnknownResponsesRemaining;
    private final List<BackupWriterTicket.Kind> finalizationKinds;

    private RecoveryDecisionRepository(CommitDecision decision, int readFailures,
        int createUnknownResponses,
        List<BackupWriterTicket.Kind> finalizationKinds) {
      this.decision = decision;
      readFailuresRemaining = new AtomicInteger(readFailures);
      createUnknownResponsesRemaining = new AtomicInteger(createUnknownResponses);
      this.finalizationKinds = finalizationKinds;
    }

    @Override
    public CompletableFuture<Optional<CommitDecision>> read(long sequence, RequestScope scope) {
      if (readFailuresRemaining.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNAVAILABLE));
      }
      return CompletableFuture.completedFuture(sequence == decision.sequence()
          ? Optional.of(decision) : Optional.empty());
    }

    @Override
    public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
        CommitDecision proposed, RequestScope scope) {
      finalizationKinds.add(scope.backupWriterTicket().orElseThrow().kind());
      if (createUnknownResponsesRemaining.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
        // The durable row exists, but this create acknowledgement is deliberately ambiguous.
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(SystemRecordStore.CreateResult.ALREADY_PRESENT);
    }
  }
}
