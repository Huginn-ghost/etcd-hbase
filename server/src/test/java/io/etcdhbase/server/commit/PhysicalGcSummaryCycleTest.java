package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitOwnerService.OwnerToken;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.CompactionOperation;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.HistoryGcCheckpoint;
import io.etcdhbase.core.commit.HistoryGcCheckpointStore;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.SystemRecordClosure.Domain;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.server.observability.RequestMetrics;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PhysicalGcSummaryCycleTest {
  private static final String GROUP = "gc-group";
  private static final OwnerToken OWNER = new OwnerToken("owner", 3);
  private static final ByteKey PROFILE = bytes(32, 1);
  private static final GcCheckpoint.RegistryBinding REGISTRIES =
      new GcCheckpoint.RegistryBinding(PROFILE, bytes(16, 2), bytes(16, 3), bytes(16, 4));
  private static final int BUCKETS = 2;
  private static final int TOTAL = BUCKETS * (1 + Domain.values().length);

  @Test
  void kvCompletionAloneCannotCompleteAnySystemDomain() {
    var fixture = new Fixture();
    doReturn(CompletableFuture.completedFuture(Optional.empty()))
        .when(fixture.system).read(anyString(), any(), anyInt(), any());
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    verify(fixture.control, never()).compareAndSet(any(), any(), any());
  }

  @Test
  void everyDomainAndBucketNeedsBothTargetBounds() {
    var incomplete = List.of(Optional.<GcCheckpoint.Completion>empty(),
        Optional.of(new GcCheckpoint.Completion(9, 20, 101)),
        Optional.of(new GcCheckpoint.Completion(10, 19, 101)));
    for (var domain : Domain.values()) {
      for (int bucket = 0; bucket < BUCKETS; bucket++) {
        for (var receipt : incomplete) assertBlockedShard(domain, bucket, receipt);
      }
    }
  }

  private static void assertBlockedShard(Domain domain, int bucket, Optional<GcCheckpoint.Completion> receipt) {
    var fixture = new Fixture();
    fixture.blocked.add(domain + ":" + bucket);
    fixture.blockedCompletion = receipt;
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    fixture.blocked.clear();
    fixture.run(TOTAL + 2);
    var summary = fixture.state.get().physicalCompactionSummary().orElseThrow();
    assertTrue(summary.covers(fixture.target, REGISTRIES, BUCKETS, BUCKETS));
    assertEquals(TOTAL, fixture.observed.size());
    assertEquals(0, fixture.budgets.snapshot().requests());
  }

  @Test
  void eofAndDefaultZeroBoundsAreNotCompletionReceipts() {
    var fixture = new Fixture();
    fixture.systemCompletion.set(GcCheckpoint.Completion.none());
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    fixture.systemCompletion.set(new GcCheckpoint.Completion(10, 20, 101));
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isPresent());
  }

  @Test
  void conservativePinBoundsDoNotCompleteTheRequestedTarget() {
    for (boolean revisionBlocked : new boolean[] {true, false}) {
      var fixture = new Fixture();
      fixture.historyRevision = revisionBlocked ? 9 : 10;
      fixture.historySequence = revisionBlocked ? 20 : 19;
      fixture.run(TOTAL + 2);
      assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
    }
  }

  @Test
  void defaultZeroCountersAreNotACompletedZeroRevisionSweep() {
    var fixture = new Fixture(0, 0);
    fixture.historyGeneration = 0;
    fixture.systemCompletion.set(GcCheckpoint.Completion.none());
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    fixture.historyGeneration = 101;
    fixture.systemCompletion.set(new GcCheckpoint.Completion(0, 0, 101));
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isPresent());
  }

  @Test
  void bothRevisionAndSequenceAndEveryBucketMustBeConfirmed() {
    var fixture = new Fixture();
    when(fixture.history.read(eq(1), any())).thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    verify(fixture.system, never()).read(anyString(), any(), anyInt(), any());
  }

  @Test
  void mixedOperationGenerationsCannotBeCombinedIntoASummary() {
    var fixture = new Fixture();
    fixture.systemCompletion.set(new GcCheckpoint.Completion(10, 20, 100));
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    fixture.systemCompletion.set(new GcCheckpoint.Completion(10, 20, 101));
    fixture.receiptOperation = InvocationId.create();
    fixture.run(TOTAL + 2);
    assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    verify(fixture.control, never()).compareAndSet(any(), any(), any());
  }

  @Test
  void profileRegistriesNamespaceAndTopologyCannotTransferCompletion() {
    var mismatches = List.of(
        new GcCheckpoint.RegistryBinding(bytes(32, 9), REGISTRIES.kvIdentity(), REGISTRIES.eventIdentity(), REGISTRIES.eventNamespace()),
        new GcCheckpoint.RegistryBinding(PROFILE, bytes(16, 9), REGISTRIES.eventIdentity(), REGISTRIES.eventNamespace()),
        new GcCheckpoint.RegistryBinding(PROFILE, REGISTRIES.kvIdentity(), bytes(16, 9), REGISTRIES.eventNamespace()),
        new GcCheckpoint.RegistryBinding(PROFILE, REGISTRIES.kvIdentity(), REGISTRIES.eventIdentity(), bytes(16, 9)), REGISTRIES);
    for (var mismatch : mismatches) {
      var fixture = new Fixture();
      fixture.receiptRegistries = mismatch;
      fixture.receiptBuckets = mismatch == REGISTRIES ? 3 : BUCKETS;
      assertThrows(CompletionException.class, () -> fixture.run(TOTAL + 2));
      assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
    }
  }

  @Test
  void finalReceiptCannotPublishBeforePhysicalProducersAndCleanupDrain() {
    var fixture = new Fixture();
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    fixture.delayLastReceipt(physical, cleanup);
    fixture.run(TOTAL);
    try (var scope = scope()) {
      var pending = fixture.cycle.run(scope);
      assertFalse(pending.isDone());
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
      physical.complete(null);
      assertFalse(pending.isDone());
      cleanup.complete(null);
      pending.join();
      assertTrue(fixture.state.get().physicalCompactionSummary().isPresent());
    }
  }

  @Test
  void ownerChangeDuringFinalDrainCannotPublishWithAnOldLocalToken() {
    var fixture = new Fixture();
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    fixture.delayLastReceipt(physical, cleanup);
    fixture.run(TOTAL);
    try (var scope = scope()) {
      var pending = fixture.cycle.run(scope);
      fixture.state.set(fixture.state.get().claimOwner("next", 10_000, 20_000));
      physical.complete(null);
      cleanup.complete(null);
      assertThrows(CompletionException.class, pending::join);
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
      assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
    }
  }

  @Test
  void cleanupFailureAndUnappliedControlCasCannotPublishASummary() {
    var fixture = new Fixture();
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    fixture.delayLastReceipt(physical, cleanup);
    fixture.run(TOTAL);
    try (var scope = scope()) {
      var pending = fixture.cycle.run(scope);
      physical.complete(null);
      cleanup.completeExceptionally(new IllegalStateException("cleanup failed"));
      assertThrows(CompletionException.class, pending::join);
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
    }
    var lostCas = new Fixture();
    doReturn(CompletableFuture.completedFuture(false))
        .when(lostCas.control).compareAndSet(any(), any(), any());
    lostCas.run(TOTAL + 1);
    assertTrue(lostCas.state.get().physicalCompactionSummary().isEmpty());
  }

  @Test
  void cancellationStillDrainsTheLastReceiptButCannotPublish() {
    var fixture = new Fixture();
    var physical = new CompletableFuture<Void>();
    var cleanup = new CompletableFuture<Void>();
    fixture.delayLastReceipt(physical, cleanup);
    fixture.run(TOTAL);
    try (var scope = scope()) {
      var pending = fixture.cycle.run(scope);
      scope.cancel();
      assertFalse(pending.isDone());
      physical.complete(null);
      cleanup.complete(null);
      assertThrows(CompletionException.class, pending::join);
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
    }
  }

  @Test
  void aLostSummaryAcknowledgementIsRecoveredFromTheDurableControlValue() {
    var fixture = new Fixture();
    doAnswer(call -> {
      fixture.state.compareAndSet(((ControlSnapshot) call.getArgument(0)).state(), call.getArgument(1));
      return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.TIMEOUT));
    }).when(fixture.control).compareAndSet(any(), any(), any());
    assertThrows(CompletionException.class, () -> fixture.run(TOTAL + 1));
    try (var scope = scope()) {
      var reader = new PhysicalGcCompletionReader(fixture.control, REGISTRIES, BUCKETS, BUCKETS);
      assertEquals(PhysicalCompactionWaiter.Progress.COMPLETE, reader.readNext(fixture.target, scope).join());
    }
    fixture.run(TOTAL + 2);
    verify(fixture.control, times(1)).compareAndSet(any(), any(), any());
  }

  @Test
  void verifiedShardsDoNotCompleteAnRpcBeforeTheSummaryIsDurable() {
    var fixture = new Fixture();
    var cas = new CompletableFuture<Boolean>();
    var proposed = new AtomicReference<CommitState>();
    doAnswer(call -> {
      proposed.set(call.getArgument(1));
      return cas;
    }).when(fixture.control).compareAndSet(any(), any(), any());
    fixture.run(TOTAL);
    try (var scope = scope()) {
      var pending = fixture.cycle.run(scope);
      assertFalse(pending.isDone());
      var reader = new PhysicalGcCompletionReader(fixture.control, REGISTRIES, BUCKETS, BUCKETS);
      assertEquals(PhysicalCompactionWaiter.Progress.WAITING, reader.readNext(fixture.target, scope).join());
      fixture.state.set(proposed.get());
      cas.complete(true);
      pending.join();
      assertEquals(PhysicalCompactionWaiter.Progress.COMPLETE, reader.readNext(fixture.target, scope).join());
    }
  }

  @Test
  void anOperationOrAuthorizationChangeDuringDrainCannotSealStaleReceipts() {
    for (boolean authorizationChanged : new boolean[] {true, false}) {
      var fixture = new Fixture();
      var physical = new CompletableFuture<Void>();
      var cleanup = new CompletableFuture<Void>();
      fixture.delayLastReceipt(physical, cleanup);
      fixture.run(TOTAL);
      try (var scope = scope()) {
        var pending = fixture.cycle.run(scope);
        fixture.state.set(authorizationChanged ? fixture.state.get().advanceAuthorizationBarrier("owner", 3, 4)
            : fixture.state.get().selectCompaction(20, InvocationId.create()));
        physical.complete(null);
        cleanup.complete(null);
        pending.join();
        verify(fixture.control, never()).compareAndSet(any(), any(), any());
        assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
      }
    }
  }

  @Test
  void historyAndSystemTopologiesAreAggregatedIndependently() {
    var fixture = new Fixture(10, 20, 2, 3);
    int total = 2 + 3 * Domain.values().length;
    fixture.run(total + 1);
    var summary = fixture.state.get().physicalCompactionSummary().orElseThrow();
    assertEquals(2, summary.historyBuckets());
    assertEquals(3, summary.systemBuckets());
    assertEquals(total, fixture.observed.size());
    assertTrue(summary.covers(fixture.target, REGISTRIES, 2, 3));
  }

  @Test
  void durableReceiptsSurviveOwnerTakeoverAndAnUnfinishedRefence() {
    var fixture = new Fixture();
    fixture.historyEpoch = 1;
    fixture.systemEpoch = 2;
    fixture.receiptPhase = GcCheckpoint.Phase.FENCING;
    fixture.run(TOTAL + 1);
    var summary = fixture.state.get().physicalCompactionSummary().orElseThrow();
    assertEquals(OWNER.epoch(), summary.ownerEpoch(), "publication must fence the current owner");
    assertTrue(summary.covers(fixture.target, REGISTRIES, BUCKETS, BUCKETS));
    verify(fixture.control).compareAndSet(any(), any(), any());
  }

  @Test
  void receiptsFromAFutureOwnerCannotBeSealed() {
    for (boolean history : new boolean[] {true, false}) {
      var fixture = new Fixture();
      if (history) fixture.historyEpoch = OWNER.epoch() + 1;
      else fixture.systemEpoch = OWNER.epoch() + 1;
      fixture.run(TOTAL + 1);
      assertTrue(fixture.state.get().physicalCompactionSummary().isEmpty());
      verify(fixture.control, never()).compareAndSet(any(), any(), any());
    }
  }

  private static final class Fixture {
    private final CommitControlStore control = mock(CommitControlStore.class);
    private final SystemRecordStore records = mock(SystemRecordStore.class);
    private final HistoryGcCheckpointStore history = mock(HistoryGcCheckpointStore.class);
    private final GcCheckpointStore system = mock(GcCheckpointStore.class);
    private final AtomicReference<CommitState> state;
    private final AtomicReference<GcCheckpoint.Completion> systemCompletion;
    private final Set<String> observed = new HashSet<>();
    private final Set<String> blocked = new HashSet<>();
    private final BudgetManager budgets = budgets();
    private final CompactionOperation target;
    private final int historyBuckets;
    private final int systemBuckets;
    private final PhysicalGcSummaryCycle cycle;
    private long historyRevision;
    private long historySequence;
    private long historyGeneration = 101;
    private long historyEpoch = OWNER.epoch();
    private long systemEpoch = OWNER.epoch();
    private GcCheckpoint.Phase receiptPhase = GcCheckpoint.Phase.SCANNING;
    private InvocationId receiptOperation;
    private GcCheckpoint.RegistryBinding receiptRegistries = REGISTRIES;
    private int receiptBuckets;
    private Optional<GcCheckpoint.Completion> blockedCompletion = Optional.empty();

    private Fixture() { this(10, 20); }

    private Fixture(long revision, long sequence) { this(revision, sequence, BUCKETS, BUCKETS); }

    private Fixture(long revision, long sequence, int historyBuckets, int systemBuckets) {
      this.historyBuckets = historyBuckets;
      this.systemBuckets = systemBuckets;
      receiptBuckets = systemBuckets;
      var id = InvocationId.create();
      target = new CompactionOperation(id, PROFILE, PROFILE, PROFILE, revision, 30, 3,
          sequence, 100, PROFILE, CompactionOperation.Stage.LOGICAL);
      receiptOperation = id;
      historyRevision = revision;
      historySequence = sequence;
      state = new AtomicReference<>(CommitState.restore(6, PROFILE, Optional.of("owner"), 3,
          10_000, 101, 50, 30, 50, 30, Optional.empty(), revision,
          Optional.of(REGISTRIES.eventNamespace()), Optional.empty(), 1, true, 4, Optional.of(id)));
      systemCompletion = new AtomicReference<>(new GcCheckpoint.Completion(revision, sequence, 101));
      when(control.read(any())).thenAnswer(call -> CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(state.get(), new byte[] {1}))));
      when(control.compareAndSet(any(), any(), any())).thenAnswer(call -> CompletableFuture.completedFuture(
          state.compareAndSet(((ControlSnapshot) call.getArgument(0)).state(), call.getArgument(1))));
      when(records.read(eq(SystemRecordType.COMPACTION), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(target.encode())));
      when(history.read(anyInt(), any())).thenAnswer(call -> CompletableFuture.completedFuture(
          Optional.of(history(call.getArgument(0)))));
      when(system.read(anyString(), any(), anyInt(), any())).thenAnswer(call -> CompletableFuture.completedFuture(
          system(call.getArgument(1), call.getArgument(2))));
      cycle = new PhysicalGcSummaryCycle(GROUP, () -> Optional.of(OWNER), control, records, history, system,
          REGISTRIES, historyBuckets, systemBuckets, budgets, Clock.fixed(Instant.ofEpochMilli(1_000), ZoneOffset.UTC), new RequestMetrics());
    }

    private void run(int steps) {
      for (int i = 0; i < steps; i++) {
        try (var scope = scope()) { cycle.run(scope).join(); }
      }
    }

    private HistoryGcCheckpoint history(int bucket) {
      observed.add("KV:" + bucket);
      return new HistoryGcCheckpoint(GROUP, PROFILE, REGISTRIES.kvIdentity(), historyEpoch, bucket, historyBuckets,
          target.id(), 101, target.revision(), target.baseSequence(), Optional.empty(), Optional.empty(),
          0, true, historyRevision, historySequence, historyGeneration);
    }

    private Optional<GcCheckpoint> system(Domain domain, int bucket) {
      observed.add(domain + ":" + bucket);
      var completed = blocked.contains(domain + ":" + bucket) ? blockedCompletion : Optional.of(systemCompletion.get());
      if (completed.isEmpty()) return Optional.empty();
      var plan = new GcCheckpoint.Plan(receiptOperation, 101, target.baseSequence(), target.revision(), receiptRegistries);
      return Optional.of(new GcCheckpoint(GROUP, domain, systemEpoch, bucket, receiptBuckets, plan,
          GcCheckpoint.Position.start(), GcCheckpoint.Position.start(), receiptPhase,
          1, 1, receiptPhase == GcCheckpoint.Phase.SCANNING, 0, completed.orElseThrow()));
    }

    private void delayLastReceipt(CompletableFuture<Void> physical, CompletableFuture<Void> cleanup) {
      when(system.read(eq(GROUP), eq(Domain.LEASE_BINDING), eq(systemBuckets - 1), any())).thenAnswer(call -> {
        RequestScope child = call.getArgument(3);
        child.trackPhysicalProducer(physical);
        child.registerScopedCleanup(() -> {}, cleanup);
        return CompletableFuture.completedFuture(system(Domain.LEASE_BINDING, systemBuckets - 1));
      });
    }
  }

  private static RequestScope scope() { return RequestScope.withTimeout(Duration.ofSeconds(5)); }

  private static BudgetManager budgets() {
    var limits = new BudgetManager.Limits(8, 0, 8, 8, 8, 0, 256L << 20);
    return new BudgetManager(limits, Map.of(GROUP, limits), limits);
  }

  private static ByteKey bytes(int length, int value) {
    var bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return ByteKey.copyOf(bytes);
  }
}
