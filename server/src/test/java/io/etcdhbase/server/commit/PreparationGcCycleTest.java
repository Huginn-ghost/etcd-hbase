package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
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
import io.etcdhbase.core.commit.OnlineGcCheckpointStore;
import io.etcdhbase.core.commit.OnlineSystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.server.commit.GcCheckpointWorker.Outcome;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PreparationGcCycleTest {
  private record ProofContinuationFixture(PreparationGcCycle cycle,
      SystemRecordRetirement.Permit permit, SystemRecordClosure.Proof proof,
      AtomicInteger invocationPages) {}

  private static final InvocationId OPERATION = InvocationId.create();
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);
  private static final CommitOwnerService.OwnerToken OWNER = new CommitOwnerService.OwnerToken("owner", 3);
  private static final ByteKey KEY = ByteKey.copyOf(new byte[] {7});

  private final AtomicReference<Optional<CommitOwnerService.OwnerToken>> owner =
      new AtomicReference<>(Optional.of(OWNER));
  private final CommitControlStore control = mock(CommitControlStore.class);
  private final GcCoordinator coordinator = mock(GcCoordinator.class);
  private final EventHistoryRetention retention = mock(EventHistoryRetention.class);
  private final OnlineSystemRecordClosure closure = mock(OnlineSystemRecordClosure.class);
  private final OnlineGcCheckpointStore checkpoints = mock(OnlineGcCheckpointStore.class);
  private final RequestMetrics metrics = new RequestMetrics();

  @Test
  void missingOwnerDoesNotStartOnlineGcWork() {
    owner.set(Optional.empty());
    try (var scope = scope()) {
      assertEquals(Outcome.IDLE, cycle(budgets(256L << 20), 1).run(scope).join());
    }
    verifyNoInteractions(control, coordinator, checkpoints, closure);
  }

  @Test
  void unavailableAdmissionYieldsAndRecordsBacklogWithoutStartingStorageWork() {
    try (var scope = scope()) {
      assertEquals(Outcome.BACKLOG, cycle(budgets(1), 1).run(scope).join());
    }
    assertEquals(1, metrics.gc().backlog());
    verifyNoInteractions(control, coordinator, checkpoints, closure);
  }

  @Test
  void everyOnlineShardIsFencedBeforeItsOnlineCollectionPage() {
    selected();
    var permit = permit();
    authorize(permit);
    when(checkpoints.read(anyString(), any(), anyInt(), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      var proposed = (GcCheckpoint) call.getArgument(0);
      assertEquals(GcCheckpoint.Phase.FENCING, proposed.phase());
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(proposed, proposed.encode()));
    });
    when(closure.fence(any(), anyInt(), any(), anyInt(), same(permit), any()))
        .thenAnswer(call -> CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            call.getArgument(0), 1, 0, Optional.of(KEY), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));

    try (var scope = scope()) {
      assertEquals(Outcome.PROGRESSED, cycle(budgets(256L << 20), 1).run(scope).join());
    }

    verify(closure).fence(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(1), same(permit), any());
    verify(closure, never()).collectOnline(any(), anyInt(), any(), any(), anyInt(), any(), any());
    verify(closure, never()).collect(any(), anyInt(), any(), any(), anyInt(), any(), any());
    verify(checkpoints).advance(any(), any(), any());
  }

  @Test
  void scanningUsesTheOnlineClosureAndAdvancesItsOnlineCheckpoint() {
    selected();
    var permit = permit();
    authorize(permit);
    var scanning = scanningCheckpoint(permit, SystemRecordClosure.Domain.INVOCATION, 0, 1);
    when(checkpoints.read(anyString(), eq(SystemRecordClosure.Domain.INVOCATION), eq(0), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(scanning)));
    when(checkpoints.claim(any(), any())).thenReturn(CompletableFuture.completedFuture(
        new GcCheckpointStore.Held(scanning, scanning.encode())));
    when(closure.collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any()))
        .thenReturn(CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            SystemRecordClosure.Domain.INVOCATION, 1, 1, Optional.of(KEY), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));

    try (var scope = scope()) {
      assertEquals(Outcome.PROGRESSED, cycle(budgets(256L << 20), 1).run(scope).join());
    }

    verify(closure).collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any());
    verify(closure, never()).collect(any(), anyInt(), any(), any(), anyInt(), any(), any());
  }

  @Test
  void completedOnlineSweepIsRevisitedEvenWhenCompactBoundsAreUnchanged() {
    selected();
    var permit = permit();
    authorize(permit);
    var proposed = GcCheckpoint.start("gc-group", SystemRecordClosure.Domain.INVOCATION,
        OWNER.epoch(), 0, 1, permit);
    var completed = new GcCheckpoint(proposed.tableGroupId(), proposed.domain(), proposed.maintenanceEpoch(),
        proposed.bucket(), proposed.bucketCount(), proposed.plan(), GcCheckpoint.Position.start(),
        GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING, 1, 0, true, 0,
        new GcCheckpoint.Completion(10, 10, permit.generation()));
    when(checkpoints.read(anyString(), eq(SystemRecordClosure.Domain.INVOCATION), eq(0), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(completed)));
    var restarted = new GcCheckpoint(proposed.tableGroupId(), proposed.domain(), proposed.maintenanceEpoch(),
        proposed.bucket(), proposed.bucketCount(), proposed.plan(), GcCheckpoint.Position.start(),
        GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING, 1, 1, false, 0, completed.completion());
    when(checkpoints.claim(any(), any())).thenReturn(CompletableFuture.completedFuture(
        new GcCheckpointStore.Held(restarted, restarted.encode())));
    when(closure.collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any()))
        .thenReturn(CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            SystemRecordClosure.Domain.INVOCATION, 1, 1, Optional.of(KEY), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));

    try (var scope = scope()) {
      assertEquals(Outcome.PROGRESSED, cycle(budgets(256L << 20), 1).run(scope).join());
    }

    verify(checkpoints).claim(any(), any());
    verify(checkpoints).advance(any(), any(), any());
    verify(closure).collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any());
    verify(closure, never()).collect(any(), anyInt(), any(), any(), anyInt(), any(), any());
  }

  @Test
  void onlineDomainSequenceAdvancesIndependentlyOfCompactCompletionDomains() {
    selected();
    var permit = permit();
    authorize(permit);
    var invocation = scanningCheckpoint(permit, SystemRecordClosure.Domain.INVOCATION, 0, 1);
    when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call -> {
      var domain = call.getArgument(1, SystemRecordClosure.Domain.class);
      return CompletableFuture.completedFuture(domain == SystemRecordClosure.Domain.INVOCATION
          ? Optional.of(invocation) : Optional.empty());
    });
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      var proposed = (GcCheckpoint) call.getArgument(0);
      var held = proposed.domain() == SystemRecordClosure.Domain.INVOCATION ? invocation : proposed;
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(held, held.encode()));
    });
    when(closure.collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any()))
        .thenReturn(CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            SystemRecordClosure.Domain.INVOCATION, 1, 1, Optional.of(KEY), true, 0)));
    when(closure.fence(eq(SystemRecordClosure.Domain.EVENT_INDEX), eq(0), eq(Optional.empty()),
        eq(1), same(permit), any()))
        .thenReturn(CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            SystemRecordClosure.Domain.EVENT_INDEX, 1, 0, Optional.of(KEY), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    var cycle = cycle(budgets(256L << 20), 1);

    try (var scope = scope()) {
      assertEquals(Outcome.PROGRESSED, cycle.run(scope).join());
    }
    try (var scope = scope()) {
      assertEquals(Outcome.PROGRESSED, cycle.run(scope).join());
    }

    verify(closure).collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0),
        eq(Optional.empty()), eq(Optional.empty()), eq(1), same(permit), any());
    verify(closure).fence(eq(SystemRecordClosure.Domain.EVENT_INDEX), eq(0),
        eq(Optional.empty()), eq(1), same(permit), any());
  }

  @Test
  void partialOnlineShardGetsABoundedPageBurstBeforeRotating() {
    selected();
    var permit = permit();
    authorize(permit);
    var invocation = scanningCheckpoint(permit, SystemRecordClosure.Domain.INVOCATION, 0, 1);
    var invocationPages = new AtomicInteger();
    when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call -> {
      var domain = call.getArgument(1, SystemRecordClosure.Domain.class);
      return CompletableFuture.completedFuture(domain == SystemRecordClosure.Domain.INVOCATION
          ? Optional.of(invocation) : Optional.empty());
    });
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      var proposed = call.getArgument(0, GcCheckpoint.class);
      var held = proposed.domain() == SystemRecordClosure.Domain.INVOCATION ? invocation : proposed;
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(held, held.encode()));
    });
    when(closure.collectOnline(any(), anyInt(), any(), any(), anyInt(), same(permit), any()))
        .thenAnswer(call -> {
          var domain = call.getArgument(0, SystemRecordClosure.Domain.class);
          if (domain == SystemRecordClosure.Domain.INVOCATION) {
            invocationPages.incrementAndGet();
            return CompletableFuture.completedFuture(new SystemRecordClosure.Page(domain, 1, 0,
                Optional.of(KEY), false, 0));
          }
          return CompletableFuture.completedFuture(new SystemRecordClosure.Page(
              domain, 1, 0, Optional.of(KEY), true, 0));
        });
    when(closure.fence(any(), anyInt(), any(), anyInt(), same(permit), any()))
        .thenAnswer(call -> CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            call.getArgument(0, SystemRecordClosure.Domain.class), 1, 0, Optional.of(KEY), true, 0)));
    when(checkpoints.advance(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(true));
    var cycle = cycle(budgets(256L << 20), 1);

    for (int page = 0; page < PreparationGcCycle.MAX_PAGES_PER_SHARD_TURN; page++) {
      try (var scope = scope()) {
        assertEquals(Outcome.PROGRESSED, cycle.run(scope).join());
      }
    }
    try (var scope = scope()) {
      assertEquals(Outcome.PROGRESSED, cycle.run(scope).join());
    }

    assertEquals(PreparationGcCycle.MAX_PAGES_PER_SHARD_TURN, invocationPages.get());
    verify(closure, times(PreparationGcCycle.MAX_PAGES_PER_SHARD_TURN)).collectOnline(
        eq(SystemRecordClosure.Domain.INVOCATION), eq(0), any(), any(), eq(1), same(permit), any());
    verify(closure).fence(eq(SystemRecordClosure.Domain.EVENT_INDEX), eq(0),
        eq(Optional.empty()), eq(1), same(permit), any());
  }

  @Test
  void proofContinuationYieldsToOtherShardsAndResumesAfterRotation() {
    var fixture = proofContinuationFixture();
    runProofContinuation(fixture);
    assertProofContinuationYieldedAndResumed(fixture);
  }

  private ProofContinuationFixture proofContinuationFixture() {
    selected();
    var permit = permit();
    authorize(permit);
    int buckets = 2;
    var initial = scanningCheckpoint(permit, SystemRecordClosure.Domain.INVOCATION, 0, buckets);
    var proof = new SystemRecordClosure.Proof(KEY, ByteKey.copyOf(new byte[32]),
        SystemRecordClosure.ProofStage.PREPARATION_CANDIDATE, 0, Optional.empty(), 0, 0);
    var resumed = new GcCheckpoint(initial.tableGroupId(), initial.domain(), initial.maintenanceEpoch(),
        initial.bucket(), initial.bucketCount(), initial.plan(), new GcCheckpoint.Position(Optional.of(KEY)),
        GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING, 2, 0, false, 0,
        GcCheckpoint.Completion.none(), Optional.of(proof));
    var persisted = new AtomicReference<>(initial);
    var invocationPages = new AtomicInteger();
    when(checkpoints.read(anyString(), any(), anyInt(), any())).thenAnswer(call -> {
      var domain = call.getArgument(1, SystemRecordClosure.Domain.class);
      int bucket = call.getArgument(2, Integer.class);
      return CompletableFuture.completedFuture(domain == SystemRecordClosure.Domain.INVOCATION && bucket == 0
          ? Optional.of(persisted.get()) : Optional.empty());
    });
    when(checkpoints.claim(any(), any())).thenAnswer(call -> {
      var proposed = call.getArgument(0, GcCheckpoint.class);
      var checkpoint = proposed.domain() == SystemRecordClosure.Domain.INVOCATION && proposed.bucket() == 0
          ? persisted.get() : scanningCheckpoint(permit, proposed.domain(), proposed.bucket(), buckets);
      return CompletableFuture.completedFuture(new GcCheckpointStore.Held(checkpoint, checkpoint.encode()));
    });
    when(closure.fence(any(), anyInt(), any(), anyInt(), same(permit), any())).thenAnswer(call ->
        CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            call.getArgument(0, SystemRecordClosure.Domain.class), 1, 0, Optional.of(KEY), true, 0)));
    when(closure.collectOnline(any(), anyInt(), any(), any(), anyInt(), same(permit), any()))
        .thenAnswer(call -> {
          var domain = call.getArgument(0, SystemRecordClosure.Domain.class);
          int bucket = call.getArgument(1, Integer.class);
          if (domain == SystemRecordClosure.Domain.INVOCATION && bucket == 0
              && invocationPages.getAndIncrement() == 0) {
            return CompletableFuture.completedFuture(new SystemRecordClosure.Page(domain, 1, 0,
                Optional.of(KEY), false, 0, Optional.of(proof)));
          }
          return CompletableFuture.completedFuture(new SystemRecordClosure.Page(
              domain, 1, 0, Optional.of(KEY), true, 0));
        });
    when(checkpoints.advance(any(), any(), any())).thenAnswer(call -> {
      var acquired = call.getArgument(0, GcCheckpointStore.Held.class);
      var page = call.getArgument(1, SystemRecordClosure.Page.class);
      if (acquired.checkpoint().domain() == SystemRecordClosure.Domain.INVOCATION
          && acquired.checkpoint().bucket() == 0 && page.proof().isPresent()) {
        persisted.set(resumed);
      }
      return CompletableFuture.completedFuture(true);
    });
    return new ProofContinuationFixture(cycle(budgets(256L << 20), buckets), permit, proof,
        invocationPages);
  }

  private void runProofContinuation(ProofContinuationFixture fixture) {
    for (int tick = 0; tick < 64 && fixture.invocationPages().get() < 2; tick++) {
      try (var scope = scope()) {
        fixture.cycle().run(scope).join();
      }
    }
  }

  private void assertProofContinuationYieldedAndResumed(ProofContinuationFixture fixture) {
    assertEquals(2, fixture.invocationPages().get());
    verify(closure).collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(1), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(fixture.permit()), any());
    verify(closure).collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0),
        eq(Optional.empty()), eq(Optional.empty()), eq(1), same(fixture.permit()), any());
    verify(closure).collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0),
        eq(Optional.of(KEY)), eq(Optional.of(fixture.proof())), eq(1), same(fixture.permit()), any());
  }

  @Test
  void ownerChangeDuringDrainCannotAdvanceTheOnlineCheckpoint() {
    selected();
    var permit = permit();
    authorize(permit);
    var scanning = scanningCheckpoint(permit, SystemRecordClosure.Domain.INVOCATION, 0, 1);
    when(checkpoints.read(anyString(), eq(SystemRecordClosure.Domain.INVOCATION), eq(0), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(scanning)));
    when(checkpoints.claim(any(), any())).thenReturn(CompletableFuture.completedFuture(
        new GcCheckpointStore.Held(scanning, scanning.encode())));
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    when(closure.collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any())).thenAnswer(call -> {
          RequestScope page = call.getArgument(6);
          page.startIfOpen(() -> page.trackPhysicalProducer(physical));
          page.registerScopedCleanup(() -> {}, cleanup);
          return CompletableFuture.completedFuture(new SystemRecordClosure.Page(
              SystemRecordClosure.Domain.INVOCATION, 1, 0, Optional.of(KEY), true, 0));
        });

    var budgets = budgets(256L << 20);
    try (var scope = scope()) {
      var result = cycle(budgets, 1).run(scope);
      assertFalse(result.isDone());
      assertEquals(1, budgets.snapshot().requests());
      verify(checkpoints, never()).advance(any(), any(), any());
      owner.set(Optional.empty());
      physical.complete(null);
      assertFalse(result.isDone());
      cleanup.complete(null);
      var failure = assertThrows(java.util.concurrent.CompletionException.class, result::join);
      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure.getCause()).category());
      verify(checkpoints, never()).advance(any(), any(), any());
    }
    assertEquals(0, budgets.snapshot().requests());
  }

  @Test
  void changedDurableOwnerPreventsCheckpointAdvanceEvenWhenLocalTokenIsUnchanged() {
    selected();
    var permit = permit();
    authorize(permit);
    var scanning = scanningCheckpoint(permit, SystemRecordClosure.Domain.INVOCATION, 0, 1);
    when(checkpoints.read(anyString(), eq(SystemRecordClosure.Domain.INVOCATION), eq(0), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(scanning)));
    when(checkpoints.claim(any(), any())).thenReturn(CompletableFuture.completedFuture(
        new GcCheckpointStore.Held(scanning, scanning.encode())));
    when(closure.collectOnline(eq(SystemRecordClosure.Domain.INVOCATION), eq(0), eq(Optional.empty()),
        eq(Optional.empty()), eq(1), same(permit), any()))
        .thenReturn(CompletableFuture.completedFuture(new SystemRecordClosure.Page(
            SystemRecordClosure.Domain.INVOCATION, 1, 0, Optional.of(KEY), true, 0)));
    var changed = mock(CommitState.class);
    when(changed.ownerEpoch()).thenReturn(OWNER.epoch() + 1);
    when(changed.ownerInstance()).thenReturn(Optional.of("new-owner"));
    when(changed.ownerLeaseExpired(anyLong())).thenReturn(false);
    when(changed.profileFingerprint()).thenReturn(PROFILE);
    when(changed.compactOperationId()).thenReturn(Optional.of(OPERATION));
    var currentSnapshot = new ControlSnapshot(selectedState(), new byte[] {1});
    var changedSnapshot = new ControlSnapshot(changed, new byte[] {2});
    when(control.read(any())).thenReturn(
        CompletableFuture.completedFuture(Optional.of(currentSnapshot)),
        CompletableFuture.completedFuture(Optional.of(changedSnapshot)));

    try (var scope = scope()) {
      var failure = assertThrows(java.util.concurrent.CompletionException.class,
          () -> cycle(budgets(256L << 20), 1).run(scope).join());
      assertEquals(BackendFailure.Category.UNAVAILABLE,
          assertInstanceOf(BackendFailure.class, failure.getCause()).category());
    }

    verify(checkpoints, never()).advance(any(), any(), any());
  }

  private void authorize(SystemRecordRetirement.Permit permit) {
    when(coordinator.authorizeSystemRecords(any(), same(retention), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(permit));
  }

  private void selected() {
    var state = selectedState();
    when(control.read(any())).thenReturn(CompletableFuture.completedFuture(
        Optional.of(new ControlSnapshot(state, new byte[] {1}))));
  }

  private static CommitState selectedState() {
    var state = mock(CommitState.class);
    when(state.compactOperationId()).thenReturn(Optional.of(OPERATION));
    when(state.ownerEpoch()).thenReturn(OWNER.epoch());
    when(state.ownerInstance()).thenReturn(Optional.of(OWNER.instance()));
    when(state.profileFingerprint()).thenReturn(PROFILE);
    when(state.publication()).thenReturn(Optional.empty());
    return state;
  }

  private static SystemRecordRetirement.Permit permit() {
    var permit = mock(SystemRecordRetirement.Permit.class);
    when(permit.operationId()).thenReturn(OPERATION);
    when(permit.profile()).thenReturn(PROFILE);
    when(permit.registryIdentity()).thenReturn(ByteKey.copyOf(new byte[16]));
    var authority = mock(SystemRecordRetirement.Authority.class);
    when(authority.eventRegistryIdentity()).thenReturn(ByteKey.copyOf(new byte[16]));
    when(authority.eventNamespace()).thenReturn(ByteKey.copyOf(new byte[16]));
    when(permit.authority()).thenReturn(authority);
    when(permit.generation()).thenReturn(4L);
    when(permit.safeSequence()).thenReturn(10L);
    when(permit.safeRevision()).thenReturn(10L);
    when(permit.targetSequence()).thenReturn(10L);
    when(permit.targetRevision()).thenReturn(10L);
    when(permit.restrictTo(anyLong(), anyLong())).thenAnswer(call -> permit);
    return permit;
  }

  private static GcCheckpoint scanningCheckpoint(SystemRecordRetirement.Permit permit,
      SystemRecordClosure.Domain domain, int bucket, int bucketCount) {
    var proposed = GcCheckpoint.start("gc-group", domain, OWNER.epoch(), bucket, bucketCount, permit);
    return new GcCheckpoint(proposed.tableGroupId(), proposed.domain(), proposed.maintenanceEpoch(),
        proposed.bucket(), proposed.bucketCount(), proposed.plan(), GcCheckpoint.Position.start(),
        GcCheckpoint.Position.start(), GcCheckpoint.Phase.SCANNING, 1, 0, false, 0,
        GcCheckpoint.Completion.none());
  }

  private PreparationGcCycle cycle(BudgetManager budgets, int buckets) {
    return new PreparationGcCycle("gc-group", owner::get, control, coordinator, retention,
        ByteKey.copyOf(new byte[32]), closure, checkpoints, budgets, GcCheckpointCycle.MEMORY,
        buckets, 1, metrics);
  }

  private static RequestScope scope() { return RequestScope.withTimeout(Duration.ofSeconds(5)); }

  private static BudgetManager budgets(long bytes) {
    var limits = new BudgetManager.Limits(4, 0, 4, 4, 4, 0, bytes);
    return new BudgetManager(limits, Map.of("gc-group", limits), limits);
  }
}
