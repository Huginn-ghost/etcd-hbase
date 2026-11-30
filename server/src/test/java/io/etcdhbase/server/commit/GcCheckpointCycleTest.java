package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventHistoryRetention;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.GcCoordinator;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class GcCheckpointCycleTest {
  private static final InvocationId OPERATION = InvocationId.create();
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);
  private static final CommitOwnerService.OwnerToken OWNER = new CommitOwnerService.OwnerToken("owner", 3);
  private final AtomicReference<Optional<CommitOwnerService.OwnerToken>> owner = new AtomicReference<>(Optional.of(OWNER));
  private final CommitControlStore control = mock(CommitControlStore.class);
  private final GcCoordinator coordinator = mock(GcCoordinator.class);
  private final EventHistoryRetention retention = mock(EventHistoryRetention.class);
  private final SystemRecordClosure closure = mock(SystemRecordClosure.class);
  private final GcCheckpointStore checkpoints = mock(GcCheckpointStore.class);
  private final RequestMetrics metrics = new RequestMetrics();

  @Test
  void checkpointWaitsForPhysicalProducerAndCleanupBeforeMetadataCas() throws Exception {
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    collectWithDrain(physical, cleanup);
    var budgets = budgets(256L << 20);
    var scope = scope();
    var result = cycle(budgets).run(scope);
    assertFalse(result.isDone());
    verify(checkpoints, never()).advance(any(), any(), any());
    physical.complete(null);
    assertFalse(result.isDone());
    verify(checkpoints, never()).advance(any(), any(), any());
    cleanup.complete(null);
    assertEquals(GcCheckpointWorker.Outcome.PROGRESSED, result.join());
    verify(checkpoints).advance(any(), any(), same(scope));
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    assertEquals(0, budgets.snapshot().requests());
  }

  @Test
  void failedProducerOrCleanupCannotPublishCheckpointProgress() throws Exception {
    for (boolean producerFails : new boolean[] {true, false}) {
      var physical = new CompletableFuture<Void>();
      var cleanup = new CompletableFuture<Void>();
      collectWithDrain(physical, cleanup);
      var scope = scope();
      var result = cycle(budgets(256L << 20)).run(scope);
      var failure = new IllegalStateException(producerFails ? "producer failure" : "cleanup failure");
      if (producerFails) physical.completeExceptionally(failure);
      else physical.complete(null);
      if (producerFails) cleanup.complete(null);
      else cleanup.completeExceptionally(failure);
      assertSame(failure, assertThrows(java.util.concurrent.CompletionException.class, result::join).getCause());
      verify(checkpoints, never()).advance(any(), any(), any());
      scope.close();
    }
  }

  @Test
  void durableOwnerChangeDuringDrainCannotAdvanceEvenWithAnUnchangedLocalToken() throws Exception {
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    collectWithDrain(physical, cleanup);
    try (var scope = scope()) {
      var result = cycle(budgets(256L << 20)).run(scope);
      var changed = mock(CommitState.class);
      when(changed.ownerEpoch()).thenReturn(OWNER.epoch() + 1);
      when(control.read(any())).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(changed, new byte[] {2}))));
      physical.complete(null);
      cleanup.complete(null);
      var failure = assertThrows(java.util.concurrent.CompletionException.class, result::join);
      assertEquals(BackendFailure.Category.UNAVAILABLE, assertInstanceOf(BackendFailure.class, failure.getCause()).category());
      verify(checkpoints, never()).advance(any(), any(), any());
    }
  }

  @Test
  void savedProofResumesAndOnlySuccessfulDrainCanPublishItsContinuation() throws Exception {
    for (int failureStage = 0; failureStage < 3; failureStage++) {
      reset(checkpoints, closure);
      selected();
      var permit = permit();
      var saved = new SystemRecordClosure.Proof(ByteKey.copyOf(new byte[] {8}), PROFILE,
          SystemRecordClosure.ProofStage.INVOCATION, 0, Optional.empty(), 2, 2);
      var next = new SystemRecordClosure.Proof(saved.target(), saved.digest(), saved.stage(),
          0, Optional.of(ByteKey.copyOf(new byte[] {9})), 2, 2);
      var paused = new SystemRecordClosure.Page(SystemRecordClosure.Domain.MANIFEST,
          0, 0, Optional.empty(), false, 0, Optional.of(next));
      var physical = new CompletableFuture<Void>();
      var cleanup = new CompletableFuture<Void>();
      var cycle = proofCycle(permit, saved, paused, physical, cleanup);
      try (var scope = scope()) {
        for (int shard = 0; shard < 8; shard++) cycle.run(scope).join();
        var result = cycle.run(scope);
        verify(checkpoints, never()).advance(any(), any(), any());
        if (failureStage == 1) physical.completeExceptionally(new IllegalStateException("producer failure"));
        else physical.complete(null);
        assertFalse(result.isDone());
        if (failureStage == 2) cleanup.completeExceptionally(new IllegalStateException("cleanup failure"));
        else cleanup.complete(null);
        if (failureStage == 0) {
          assertEquals(GcCheckpointWorker.Outcome.PROGRESSED, result.join());
          verify(checkpoints).advance(any(), same(paused), same(scope));
        } else {
          assertThrows(java.util.concurrent.CompletionException.class, result::join);
          verify(checkpoints, never()).advance(any(), any(), any());
        }
      }
    }
  }

  private GcCheckpointCycle proofCycle(SystemRecordRetirement.Permit permit, SystemRecordClosure.Proof saved,
      SystemRecordClosure.Page paused, CompletableFuture<Void> physical, CompletableFuture<Void> cleanup) {
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      GcCheckpoint proposed = call.getArgument(0);
      if (proposed.domain() != SystemRecordClosure.Domain.MANIFEST) {
        return CompletableFuture.completedFuture(new GcCheckpointStore.Superseded(proposed));
      }
      var held = new GcCheckpoint(proposed.tableGroupId(), proposed.domain(), proposed.maintenanceEpoch(),
          proposed.bucket(), proposed.bucketCount(), proposed.plan(), GcCheckpoint.Position.start(),
          GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING, 1, 0, false, 0,
          GcCheckpoint.Completion.none(), Optional.of(saved));
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(held, held.encode()));
    });
    when(closure.collect(eq(SystemRecordClosure.Domain.MANIFEST), eq(0), eq(Optional.empty()),
        eq(Optional.of(saved)), eq(1), same(permit), any())).thenAnswer(call -> {
          RequestScope page = call.getArgument(6);
          page.trackPhysicalProducer(physical);
          page.registerScopedCleanup(() -> {}, cleanup);
          return CompletableFuture.completedFuture(paused);
        });
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    return cycle(budgets(256L << 20));
  }

  private void collectWithDrain(CompletableFuture<Void> physical, CompletableFuture<Void> cleanup) {
    selected();
    var permit = permit();
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    doAnswer(call -> CompletableFuture.completedFuture(scanningLease(call.getArgument(0))))
        .when(checkpoints).claim(any(), any());
    when(closure.collect(any(), anyInt(), any(), anyInt(), same(permit), any())).thenAnswer(call -> {
      RequestScope page = call.getArgument(5);
      page.trackPhysicalProducer(physical);
      page.registerScopedCleanup(() -> {}, cleanup);
      return CompletableFuture.completedFuture(new SystemRecordClosure.Page(call.getArgument(0),
          0, 0, Optional.empty(), true, 0));
    });
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
  }

  @Test
  void failedFencePageCannotAdvanceOrStartRetirement() throws Exception {
    selected();
    var permit = permit();
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      GcCheckpoint checkpoint = call.getArgument(0);
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(checkpoint, checkpoint.encode()));
    });
    when(closure.fence(any(), anyInt(), any(), anyInt(), any(), any()))
        .thenReturn(CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN)));
    var scope = scope();
    assertThrows(java.util.concurrent.CompletionException.class, () -> cycle(budgets(256L << 20)).run(scope).join());
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    verify(checkpoints, never()).advance(any(), any(), any());
    verify(closure, never()).collect(any(), anyInt(), any(), anyInt(), any(), any());
  }

  @Test
  void metadataLeaseRunsOnlyTheFencePhaseBeforeCollection() throws Exception {
    selected();
    var permit = permit();
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      GcCheckpoint checkpoint = call.getArgument(0);
      assertEquals(GcCheckpoint.Phase.FENCING, checkpoint.phase());
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(checkpoint, checkpoint.encode()));
    });
    when(closure.fence(any(), anyInt(), any(), anyInt(), same(permit), any())).thenReturn(
        CompletableFuture.completedFuture(new SystemRecordClosure.Page(SystemRecordClosure.Domain.INVOCATION,
            0, 0, Optional.empty(), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    var scope = scope();
    assertEquals(GcCheckpointWorker.Outcome.PROGRESSED, cycle(budgets(256L << 20)).run(scope).join());
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    verify(closure).fence(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()), eq(1), same(permit), argThat(child -> child != scope && child.isClosed()));
    verify(closure, never()).collect(any(), anyInt(), any(), anyInt(), any(), any());
  }

  @Test
  void resumedSweepUsesOnlyANarrowerDerivativeOfTheFreshAuthority() throws Exception {
    selected();
    var permit = permit();
    var narrowed = mock(SystemRecordRetirement.Permit.class);
    doReturn(narrowed).when(permit).restrictTo(7, 8);
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      GcCheckpoint proposed = call.getArgument(0);
      var held = new GcCheckpoint(proposed.tableGroupId(), proposed.domain(), proposed.maintenanceEpoch(),
          proposed.bucket(), proposed.bucketCount(), new GcCheckpoint.Plan(permit.operationId(), 4, 8, 7, proposed.plan().registries()),
          new GcCheckpoint.Position(Optional.of(ByteKey.copyOf(new byte[] {6}))), GcCheckpoint.Position.start(),
          GcCheckpoint.Phase.SCANNING, 2, 0, false, 0, GcCheckpoint.Completion.none());
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(held, held.encode()));
    });
    when(closure.collect(any(), anyInt(), any(), anyInt(), same(narrowed), any())).thenReturn(
        CompletableFuture.completedFuture(new SystemRecordClosure.Page(SystemRecordClosure.Domain.INVOCATION,
            0, 0, Optional.empty(), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    var scope = scope();
    cycle(budgets(256L << 20)).run(scope).join();
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    verify(permit).restrictTo(7, 8);
    verify(closure).collect(eq(SystemRecordClosure.Domain.INVOCATION), eq(0),
        eq(Optional.of(ByteKey.copyOf(new byte[] {6}))), eq(1), same(narrowed), argThat(child -> child != scope && child.isClosed()));
  }

  @Test
  void aBusyBucketYieldsTheNextPageToTheNextShard() throws Exception {
    selected();
    var permit = permit();
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      GcCheckpoint checkpoint = call.getArgument(0);
      return CompletableFuture.completedFuture(scanningLease(checkpoint));
    });
    var visited = new java.util.ArrayList<Integer>();
    when(closure.collect(any(), anyInt(), any(), anyInt(), any(), any())).thenAnswer(call -> {
      visited.add(call.getArgument(1));
      return CompletableFuture.completedFuture(new SystemRecordClosure.Page(call.getArgument(0), 1, 0,
          Optional.of(ByteKey.copyOf(new byte[] {7})), false, 0));
    });
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    var cycle = cycle(budgets(256L << 20));
    for (int attempt = 0; attempt < 2; attempt++) {
      var scope = scope();
      cycle.run(scope).join();
      scope.close();
      scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    }
    assertEquals(java.util.List.of(0, 1), visited, "a hot shard cannot starve the other buckets");
  }

  @Test
  void nonOwnerNeverAdmitsOrTouchesStorage() throws Exception {
    owner.set(Optional.empty());
    try (var scope = scope()) {
      assertEquals(GcCheckpointWorker.Outcome.IDLE, cycle(budgets(256L << 20)).run(scope).join());
    }
    verifyNoInteractions(control, coordinator, checkpoints, closure);
  }

  @Test
  void absentCompactWaitsWithoutCallingAuthorityOrCreatingCheckpoints() throws Exception {
    var state = CommitState.initial(ByteKey.copyOf(new byte[32]), 1);
    when(control.read(any())).thenReturn(CompletableFuture.completedFuture(
        Optional.of(new ControlSnapshot(state, new byte[] {1}))));
    var budgets = budgets(256L << 20);
    var scope = scope();
    assertEquals(GcCheckpointWorker.Outcome.IDLE, cycle(budgets).run(scope).join());
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    assertEquals(0, budgets.snapshot().requests());
    verifyNoInteractions(coordinator, checkpoints, closure);
  }

  @Test
  void regularAdmissionFailureYieldsAndRecordsGcBacklogWithoutUsingReserve() throws Exception {
    var budgets = budgets(1);
    var scope = scope();
    assertEquals(GcCheckpointWorker.Outcome.BACKLOG, cycle(budgets).run(scope).join());
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    assertEquals(1, metrics.gc().backlog());
    assertEquals(0, budgets.snapshot().requests());
    verifyNoInteractions(control, coordinator, checkpoints, closure);
  }

  @Test
  void authorizationFailureCannotCreateOrAdvanceACheckpoint() throws Exception {
    selected();
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.PERMISSION)));
    var scope = scope();
    assertThrows(java.util.concurrent.CompletionException.class, () -> cycle(budgets(256L << 20)).run(scope).join());
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    verifyNoInteractions(checkpoints, closure);
  }

  @Test
  void ownerLossAfterCollectionCannotAdvanceDurableProgressAndAdmissionWaitsForProducer() throws Exception {
    selected();
    var permit = permit();
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      GcCheckpoint checkpoint = call.getArgument(0);
      assertEquals(GcCheckpoint.Plan.from(permit), checkpoint.plan());
      return CompletableFuture.completedFuture(scanningLease(checkpoint));
    });
    var physical = new CompletableFuture<Void>();
    when(closure.collect(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()), eq(1),
        same(permit), any())).thenAnswer(call -> {
          RequestScope scope = call.getArgument(5);
          scope.startIfOpen(() -> scope.trackPhysicalProducer(physical));
          owner.set(Optional.empty());
          return CompletableFuture.completedFuture(new SystemRecordClosure.Page(SystemRecordClosure.Domain.INVOCATION,
              1, 0, Optional.of(ByteKey.copyOf(new byte[] {7})), true, 0));
        });
    var budgets = budgets(256L << 20);
    var scope = scope();
    var result = cycle(budgets).run(scope);
    assertFalse(result.isDone());
    assertEquals(1, budgets.snapshot().requests(), "cancelled GC still owns physical capacity");
    verify(checkpoints, never()).advance(any(), any(), any());
    physical.complete(null);
    assertThrows(java.util.concurrent.CompletionException.class, result::join);
    scope.close();
    scope.cleanupOutcomeCompletion().toCompletableFuture().join();
    assertEquals(0, budgets.snapshot().requests());
    verify(checkpoints, never()).advance(any(), any(), any());
  }

  @Test
  void laterPublicationsCannotEnlargeTheSelectedCompactionTask() {
    selected();
    var permit = permit(9, 100, 9, 6);
    authorize(permit);
    when(checkpoints.claim(any(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(scanningLease(call.getArgument(0))));
    when(closure.collect(any(), anyInt(), any(), anyInt(), any(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(new SystemRecordClosure.Page(call.getArgument(0),
            0, 0, Optional.empty(), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    try (var scope = scope()) { cycle(budgets(256L << 20)).run(scope).join(); }
    verify(checkpoints).claim(argThat(proposed -> proposed.plan().safeRevision() == 9
        && proposed.plan().safeSequence() == 6), any());
    verify(closure).collect(any(), anyInt(), any(), anyInt(),
        argThat(derived -> derived.safeRevision() == 9 && derived.safeSequence() == 6), any());
  }

  @Test
  void completedTaskIsNotReopenedByLaterPublicationsOrAnOwnerTakeover() {
    selected();
    authorize(permit(9, 100, 9, 6));
    when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(Optional.of(checkpoint(call.getArgument(1), call.getArgument(2),
            OWNER.epoch() - 1, 9, 6, new GcCheckpoint.Completion(9, 6, 4)))));
    var budgets = budgets(256L << 20);
    var cycle = cycle(budgets);
    for (int page = 0; page < 2 * SystemRecordClosure.Domain.values().length; page++) {
      try (var scope = scope()) { cycle.run(scope).join(); }
    }
    verify(checkpoints, never()).claim(any(), any());
    verify(checkpoints, never()).advance(any(), any(), any());
    verifyNoInteractions(closure);
    assertEquals(0, budgets.snapshot().requests());
  }

  @Test
  void releasedPinRequiresWorkBeyondTheOlderCompletedBounds() {
    selected();
    var authority = new AtomicReference<>(permit(2, 4, 9, 6));
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenAnswer(call -> CompletableFuture.completedFuture(authority.get()));
    when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(Optional.of(checkpoint(call.getArgument(1), call.getArgument(2),
            OWNER.epoch(), 2, 4, new GcCheckpoint.Completion(2, 4, 4)))));
    when(checkpoints.claim(any(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(new GcCheckpointStore.Superseded(call.getArgument(0))));
    var cycle = cycle(budgets(256L << 20));
    try (var scope = scope()) { cycle.run(scope).join(); }
    verify(checkpoints, never()).claim(any(), any());
    authority.set(permit(9, 100, 9, 6));
    try (var scope = scope()) { cycle.run(scope).join(); }
    verify(checkpoints).claim(argThat(proposed -> proposed.plan().safeRevision() == 9
        && proposed.plan().safeSequence() == 6), any());
    verifyNoInteractions(closure);
  }

  @Test
  void anExistingWiderUnfinishedSweepKeepsItsAuthorizedBounds() {
    selected();
    authorize(permit(9, 100, 9, 6));
    when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(Optional.of(checkpoint(call.getArgument(1), call.getArgument(2),
            OWNER.epoch(), 9, 80, GcCheckpoint.Completion.none()))));
    when(checkpoints.claim(any(), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(new GcCheckpointStore.Superseded(call.getArgument(0))));
    try (var scope = scope()) { cycle(budgets(256L << 20)).run(scope).join(); }
    verify(checkpoints).claim(argThat(proposed -> proposed.plan().safeRevision() == 9
        && proposed.plan().safeSequence() == 80), any());
    verifyNoInteractions(closure);
  }

  @Test
  void aCompletedReceiptCannotSkipAnotherGenerationOrAFutureOwner() {
    for (boolean futureOwner : new boolean[] {false, true}) {
      reset(checkpoints, coordinator);
      selected();
      var permit = permit();
      when(permit.generation()).thenReturn(futureOwner ? 4L : 5L);
      authorize(permit);
      when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call ->
          CompletableFuture.completedFuture(Optional.of(checkpoint(call.getArgument(1), call.getArgument(2),
              futureOwner ? OWNER.epoch() + 1 : OWNER.epoch(), 9, 10, new GcCheckpoint.Completion(9, 10, 4)))));
      when(checkpoints.claim(any(), any())).thenAnswer(call ->
          CompletableFuture.completedFuture(new GcCheckpointStore.Superseded(call.getArgument(0))));
      try (var scope = scope()) { cycle(budgets(256L << 20)).run(scope).join(); }
      verify(checkpoints).claim(any(), any());
      verifyNoInteractions(closure);
    }
  }

  private void authorize(SystemRecordRetirement.Permit permit) {
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
  }

  private static GcCheckpoint checkpoint(SystemRecordClosure.Domain domain, int bucket, long epoch,
      long revision, long sequence, GcCheckpoint.Completion completion) {
    var registries = new GcCheckpoint.RegistryBinding(PROFILE, ByteKey.copyOf(new byte[16]),
        ByteKey.copyOf(new byte[16]), ByteKey.copyOf(new byte[16]));
    var plan = new GcCheckpoint.Plan(OPERATION, 4, sequence, revision, registries);
    return new GcCheckpoint("gc-group", domain, epoch, bucket, 2, plan,
        GcCheckpoint.Position.start(), GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING,
        1, 0, false, 0, completion);
  }

  private static SystemRecordRetirement.Permit permit() { return permit(9, 10, 9, 10); }

  private static SystemRecordRetirement.Permit permit(long revision, long sequence,
      long targetRevision, long targetSequence) {
    var permit = mock(SystemRecordRetirement.Permit.class);
    when(permit.operationId()).thenReturn(OPERATION);
    when(permit.profile()).thenReturn(PROFILE);
    when(permit.registryIdentity()).thenReturn(ByteKey.copyOf(new byte[16]));
    var authority = mock(SystemRecordRetirement.Authority.class);
    when(authority.eventRegistryIdentity()).thenReturn(ByteKey.copyOf(new byte[16]));
    when(authority.eventNamespace()).thenReturn(ByteKey.copyOf(new byte[16]));
    when(permit.authority()).thenReturn(authority);
    when(permit.generation()).thenReturn(4L);
    when(permit.safeSequence()).thenReturn(sequence);
    when(permit.safeRevision()).thenReturn(revision);
    when(permit.targetRevision()).thenReturn(targetRevision);
    when(permit.targetSequence()).thenReturn(targetSequence);
    when(permit.restrictTo(anyLong(), anyLong())).thenAnswer(call -> {
      long nextRevision = call.getArgument(0);
      long nextSequence = call.getArgument(1);
      return nextRevision == revision && nextSequence == sequence ? permit
          : permit(nextRevision, nextSequence, targetRevision, targetSequence);
    });
    return permit;
  }

  private static GcCheckpointStore.Held scanningLease(GcCheckpoint proposal) {
    var active = new GcCheckpoint(proposal.tableGroupId(), proposal.domain(), proposal.maintenanceEpoch(),
        proposal.bucket(), proposal.bucketCount(), proposal.plan(), GcCheckpoint.Position.start(),
        GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING, 1, 0, false, 0, GcCheckpoint.Completion.none());
    return new GcCheckpointStore.Held(active, active.encode());
  }

  private GcCheckpointCycle cycle(BudgetManager budgets) {
    return new GcCheckpointCycle("gc-group", owner::get, control, coordinator, retention,
        ByteKey.copyOf(new byte[32]), closure, checkpoints, budgets, GcCheckpointCycle.MEMORY, 2, 1, metrics);
  }

  private void selected() {
    when(checkpoints.read(anyString(), any(), anyInt(), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    var state = mock(CommitState.class);
    when(state.compactOperationId()).thenReturn(Optional.of(OPERATION));
    when(state.ownerEpoch()).thenReturn(OWNER.epoch());
    when(state.ownerInstance()).thenReturn(Optional.of(OWNER.instance()));
    when(state.profileFingerprint()).thenReturn(PROFILE);
    when(state.publication()).thenReturn(Optional.empty());
    when(control.read(any())).thenReturn(CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(state, new byte[] {1}))));
  }
  private static RequestScope scope() { return RequestScope.withTimeout(Duration.ofSeconds(5)); }
  private static BudgetManager budgets(long bytes) {
    var limits = new BudgetManager.Limits(4, 0, 4, 4, 4, 0, bytes);
    return new BudgetManager(limits, Map.of("gc-group", limits), limits);
  }
}
