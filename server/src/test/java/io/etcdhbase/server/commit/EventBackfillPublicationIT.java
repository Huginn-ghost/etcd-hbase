package io.etcdhbase.server.commit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuxiliaryFormatUpgrade;
import io.etcdhbase.core.commit.AuxiliaryLeasePlanVerifier;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.CommitOutcomeResolver;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.AuthorizationBarrierUpgrade;
import io.etcdhbase.core.commit.CommitAuthorizationProof;
import io.etcdhbase.core.commit.CommitPlanVerifier;
import io.etcdhbase.core.commit.CommitPublisher;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.EventHistoryRegistryUpgrade;
import io.etcdhbase.core.commit.EventIndexBackfillCapture;
import io.etcdhbase.core.commit.EventIndexBackfillCheckpoint;
import io.etcdhbase.core.commit.EventIndexBackfillPlanner;
import io.etcdhbase.core.commit.EventIndexBackfillStep;
import io.etcdhbase.core.commit.EventIndexFormatUpgrade;
import io.etcdhbase.core.commit.EventRevisionIndex;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.InvocationService;
import io.etcdhbase.core.commit.LeaseBindingFormatUpgrade;
import io.etcdhbase.core.commit.LeaseExpiryFormatUpgrade;
import io.etcdhbase.core.commit.ManifestCatalog;
import io.etcdhbase.core.commit.ManifestPreparation;
import io.etcdhbase.core.commit.ResultPreparation;
import io.etcdhbase.core.commit.SelectedSequenceReader;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.kv.PutCommand;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.connection.HBaseRequestContext;
import io.etcdhbase.hbase.storage.M3TestEnvironment;
import io.etcdhbase.hbase.storage.HBaseEventRevisionIndexRepository;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.junit.jupiter.api.Test;

/** Exercises actual checkpoint selection and materialization on temporary HBase. */
class EventBackfillPublicationIT {
  private static final Duration TIMEOUT = Duration.ofMinutes(3);
  private static final ByteKey AUTHORIZATION = ByteKey.copyOf(new byte[32]);
  private static final SnapshotPinConfiguration PINS = new SnapshotPinConfiguration(2, 16, Duration.ofMinutes(1));

  @Test
  void resumesBackfillCycleAfterReopeningBothLayouts() throws Exception {
    for (var layout : List.of(StorageTableBinding.Layout.HISTORY, StorageTableBinding.Layout.NATIVE)) {
      try (var fixture = M3TestEnvironment.start(layout);
           var scope = RequestScope.withTimeout(TIMEOUT);
           var backfill = prepareBackfillFixture(fixture, scope, "backfill-cycle-test-owner")) {
        var stores = backfill.stores();
        backfill.registry().advanceRegistrationFloors(2, 1, scope).join();
        var cycle = backfillCycle(fixture, stores, backfill.registry(), backfill.budgets(),
            backfill.handoff(), backfill.ownerLane());
        var first = cycle.run(backfill.owner(), scope).join();
        assertTrue(first.progressed());
        assertFalse(first.complete());
        var firstState = stores.control().read(scope).join().orElseThrow().state();
        assertEquals(2, firstState.finalizedSequence());
        assertEquals(2, firstState.finalizedRevision());
        var storedCheckpoint = stores.records().latestAtOrBefore(SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
            EventIndexBackfillCheckpoint.routePrefix(), firstState.finalizedSequence(), scope).join().orElseThrow();
        var captured = EventIndexBackfillCheckpoint.decode(storedCheckpoint.value());
        assertEquals(2, captured.retainedRevisionFloor());
        assertEquals(1, captured.retainedSequenceFloor());
        assertTrue(new HBaseEventRevisionIndexRepository(stores.records()).read(2, scope).join().isEmpty());

        assertOldWriterRejectedWithoutChangingBackfill(fixture, backfill, scope);

        var reopened = TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
            fixture.primary(), fixture.current(), PINS, scope).join();
        var pins = EventHistoryPinManager.openSelected(
            reopened.records(), reopened.control(), PINS, Clock.systemUTC(), scope).join();
        cycle = backfillCycle(fixture, reopened, pins, backfill.budgets(),
            backfill.handoff(), backfill.ownerLane());
        var resumed = cycle.run(backfill.owner(), scope).join();
        assertTrue(resumed.progressed());
        assertTrue(resumed.complete());
        var resumedState = reopened.control().read(scope).join().orElseThrow().state();
        assertEquals(3, resumedState.finalizedSequence());
        assertEquals(2, resumedState.finalizedRevision());
        var alreadyComplete = cycle.run(backfill.owner(), scope).join();
        assertFalse(alreadyComplete.progressed());
        assertTrue(alreadyComplete.complete());
        assertEquals(3, reopened.control().read(scope).join().orElseThrow().state().finalizedSequence());
        var index = new HBaseEventRevisionIndexRepository(reopened.records()).read(2, scope).join().orElseThrow();
        var decision = reopened.decisions().read(1, scope).join().orElseThrow();
        var root = reopened.manifests().readRoot(decision.manifestRoot(), scope).join().orElseThrow();
        assertEquals(EventRevisionIndex.fromSelected(decision, root), index);
      }
    }
  }

  @Test
  void rejectsMissingEventPageWithoutAdvancingBackfillOnBothLayouts() throws Exception {
    for (var layout : List.of(StorageTableBinding.Layout.HISTORY, StorageTableBinding.Layout.NATIVE)) {
      try (var fixture = M3TestEnvironment.start(layout);
           var scope = RequestScope.withTimeout(TIMEOUT);
           var backfill = prepareBackfillFixture(fixture, scope, "backfill-closure-test-owner")) {
        var cycle = backfillCycle(fixture, backfill.stores(), backfill.registry(),
            backfill.budgets(), backfill.handoff(), backfill.ownerLane());
        var incomplete = startIncompleteBackfillWithEventPage(fixture, backfill, cycle, scope);
        deleteEventPage(fixture, backfill.stores(), incomplete, scope);
        assertMissingEventPageRejectedWithoutProgress(fixture, backfill, cycle, incomplete, scope);
      }
    }
  }

  private static BackfillFixture prepareBackfillFixture(
      M3TestEnvironment fixture, RequestScope scope, String ownerName) throws Exception {
    var original = TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
        fixture.primary(), fixture.current(), PINS, scope).join();
    long now = System.currentTimeMillis();
    var owner = new CommitOwnerService(original.control())
        .claim(ownerName, now, now + TIMEOUT.toMillis(), scope).join().orElseThrow();
    owner = new AuthorizationBarrierUpgrade(original.control()).enable(owner, now, scope).join();
    writeLegacyPut(fixture, original, owner);
    enableCapabilities(fixture, scope);
    var stores = TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
        fixture.primary(), fixture.current(), PINS, scope).join();
    var staleOwner = owner;
    owner = new AuxiliaryFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
    owner = new LeaseBindingFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
    owner = new LeaseExpiryFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
    owner = new EventIndexFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
    var selected = new EventHistoryRegistryUpgrade(stores.records(), stores.control(), PINS, Clock.systemUTC())
        .upgrade(owner, scope).join();
    owner = selected.owner();
    owner = new AuthorizationBarrierUpgrade(stores.control()).enable(owner, now, scope).join();

    var limits = new BudgetManager.Limits(4, 4, 4, 4, 4, 1_000_000, 1024L << 20);
    var tableGroup = fixture.system().tableGroupId();
    var reserved = LeaseBudgetProfile.perGroupCapacity(1_572_864);
    var budgets = new BudgetManager(limits, Map.of(tableGroup, limits), limits, reserved,
        Map.of(tableGroup, reserved));
    var handoff = new BoundedPublicationHandoff(1, 1, TIMEOUT);
    var ownerLane = new SerialMutationQueue(0, 1024, 1,
        LeaseBudgetProfile.RESERVED_OWNER_QUEUE_BYTES, TIMEOUT);
    return new BackfillFixture(stores, selected.registry(), staleOwner, owner,
        budgets, handoff, ownerLane);
  }

  private static void assertOldWriterRejectedWithoutChangingBackfill(
      M3TestEnvironment fixture, BackfillFixture backfill, RequestScope scope) throws Exception {
    var stores = backfill.stores();
    var before = stores.control().read(scope).join().orElseThrow();
    var currentState = before.state();
    assertTrue(currentState.ownerEpoch() > backfill.staleOwner().epoch());
    assertEquals(backfill.staleOwner().instance(), currentState.ownerInstance().orElseThrow());
    assertFalse(currentState.ownerLeaseExpired(System.currentTimeMillis()));
    var staleWriterBinding = InvocationBinding.begin(InvocationId.create(), AUTHORIZATION, AUTHORIZATION,
        TransactionId.create(), backfill.staleOwner().epoch(), currentState.publishedSequence(),
        currentState.publishedRevision());
    var beforeCheckpoint = stores.records().latestAtOrBefore(
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
        EventIndexBackfillCheckpoint.routePrefix(), currentState.finalizedSequence(), scope)
        .join().orElseThrow();
    assertFalse(EventIndexBackfillCheckpoint.decode(beforeCheckpoint.value()).complete());

    rejectLateLegacyPut(fixture, stores, backfill.staleOwner(), staleWriterBinding);

    var after = stores.control().read(scope).join().orElseThrow();
    assertArrayEquals(before.comparisonToken(), after.comparisonToken());
    var afterCheckpoint = stores.records().latestAtOrBefore(
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
        EventIndexBackfillCheckpoint.routePrefix(), after.state().finalizedSequence(), scope)
        .join().orElseThrow();
    assertEquals(beforeCheckpoint.value(), afterCheckpoint.value());
    assertTrue(new HBaseEventRevisionIndexRepository(stores.records()).read(2, scope).join().isEmpty());
  }

  private static MissingEventPageState startIncompleteBackfillWithEventPage(
      M3TestEnvironment fixture, BackfillFixture backfill,
      EventBackfillCycle cycle, RequestScope scope) {
    var initial = cycle.run(backfill.owner(), scope).join();
    assertTrue(initial.progressed());
    assertFalse(initial.complete());

    var stores = backfill.stores();
    var beforeControl = stores.control().read(scope).join().orElseThrow();
    var beforeState = beforeControl.state();
    var checkpointRecord = stores.records().latestAtOrBefore(
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
        EventIndexBackfillCheckpoint.routePrefix(), beforeState.finalizedSequence(), scope)
        .join().orElseThrow();
    var beforeCheckpoint = EventIndexBackfillCheckpoint.decode(checkpointRecord.value());
    assertFalse(beforeCheckpoint.complete());
    assertTrue(new HBaseEventRevisionIndexRepository(stores.records()).read(2, scope).join().isEmpty());

    var decision = stores.decisions().read(1, scope).join().orElseThrow();
    var root = stores.manifests().readRoot(decision.manifestRoot(), scope).join().orElseThrow();
    var eventPage = root.eventDirectory().orElseThrow();
    assertEquals(0, eventPage.level());
    assertTrue(stores.records().read(SystemRecordType.MANIFEST, eventPage.identity(), scope)
        .join().isPresent());

    var request = new HBaseRequestContext(scope);
    var connection = request.borrowConnection(fixture.factory(), fixture.identity()).join();
    var descriptorBefore = request.execute(
        () -> connection.getAdmin().getDescriptor(fixture.system().table())).join();
    return new MissingEventPageState(
        beforeControl, checkpointRecord.value(), beforeCheckpoint, eventPage.identity(),
        descriptorBefore, request, connection);
  }

  private static void deleteEventPage(
      M3TestEnvironment fixture, TableGroupStores stores,
      MissingEventPageState missingPage, RequestScope scope) {
    missingPage.request().execute(() -> missingPage.connection()
        .getTable(fixture.system().table()).delete(new Delete(
            fixture.system().row(SystemRecordType.MANIFEST, missingPage.eventPageIdentity())))).join();
    assertTrue(stores.records().read(SystemRecordType.MANIFEST,
        missingPage.eventPageIdentity(), scope).join().isEmpty());
  }

  private static void assertMissingEventPageRejectedWithoutProgress(
      M3TestEnvironment fixture, BackfillFixture backfill, EventBackfillCycle cycle,
      MissingEventPageState before, RequestScope scope) {
    var failure = assertThrows(CompletionException.class,
        () -> cycle.run(backfill.owner(), scope).join());
    assertEquals("sealed event page is missing", rootCause(failure).getMessage());

    var stores = backfill.stores();
    var afterControl = stores.control().read(scope).join().orElseThrow();
    var beforeState = before.control().state();
    var afterState = afterControl.state();
    assertBackfillBusinessStateUnchanged(beforeState, afterState);
    assertTrue(afterState.stateVersion() > beforeState.stateVersion(),
        "writer ticket admission and release advance the control CAS version");
    assertTrue(afterState.backupWriterTickets().isEmpty(), "the failed backfill must settle its tickets");
    var afterCheckpoint = stores.records().latestAtOrBefore(
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
        EventIndexBackfillCheckpoint.routePrefix(), afterState.finalizedSequence(), scope)
        .join().orElseThrow();
    assertEquals(before.checkpointValue(), afterCheckpoint.value());
    assertEquals(before.checkpoint(), EventIndexBackfillCheckpoint.decode(afterCheckpoint.value()));
    assertTrue(new HBaseEventRevisionIndexRepository(stores.records()).read(2, scope).join().isEmpty());

    var descriptorAfter = before.request().execute(
        () -> before.connection().getAdmin().getDescriptor(fixture.system().table())).join();
    assertEquals(before.descriptor(), descriptorAfter);
  }

  private static void assertBackfillBusinessStateUnchanged(
      CommitState before, CommitState after) {
    assertEquals(before.formatVersion(), after.formatVersion());
    assertEquals(before.profileFingerprint(), after.profileFingerprint());
    assertEquals(before.ownerInstance(), after.ownerInstance());
    assertEquals(before.ownerEpoch(), after.ownerEpoch());
    assertEquals(before.ownerLeaseDeadlineEpochMillis(), after.ownerLeaseDeadlineEpochMillis());
    assertEquals(before.publishedSequence(), after.publishedSequence());
    assertEquals(before.publishedRevision(), after.publishedRevision());
    assertEquals(before.finalizedSequence(), after.finalizedSequence());
    assertEquals(before.finalizedRevision(), after.finalizedRevision());
    assertEquals(before.publication(), after.publication());
    assertEquals(before.compactRevision(), after.compactRevision());
    assertEquals(before.eventRegistryNamespace(), after.eventRegistryNamespace());
    assertEquals(before.pendingEventRegistryNamespace(), after.pendingEventRegistryNamespace());
    assertEquals(before.eventRegistryAttempts(), after.eventRegistryAttempts());
    assertEquals(before.supportsAuthorizationBarrier(), after.supportsAuthorizationBarrier());
    assertEquals(before.authorizationBarrierGeneration(), after.authorizationBarrierGeneration());
    assertEquals(before.compactOperationId(), after.compactOperationId());
    assertEquals(before.physicalCompactionSummary(), after.physicalCompactionSummary());
    assertEquals(before.backupMaintenanceFence(), after.backupMaintenanceFence());
    assertEquals(before.backupFenceGeneration(), after.backupFenceGeneration());
    assertEquals(before.backupWriterTickets(), after.backupWriterTickets());
  }

  private static Throwable rootCause(Throwable failure) {
    Throwable cause = failure;
    while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();
    return cause;
  }

  private record BackfillFixture(
      TableGroupStores stores,
      EventHistoryPinManager registry,
      CommitOwnerService.OwnerToken staleOwner,
      CommitOwnerService.OwnerToken owner,
      BudgetManager budgets,
      BoundedPublicationHandoff handoff,
      SerialMutationQueue ownerLane) implements AutoCloseable {
    @Override
    public void close() throws InterruptedException {
      handoff.close();
      handoff.drained().join();
      ownerLane.close();
      ownerLane.drained().join();
      assertTrue(ownerLane.awaitTermination(Duration.ofSeconds(10)));
    }
  }

  private record MissingEventPageState(
      ControlSnapshot control,
      ByteKey checkpointValue,
      EventIndexBackfillCheckpoint checkpoint,
      ByteKey eventPageIdentity,
      TableDescriptor descriptor,
      HBaseRequestContext request,
      AsyncConnection connection) {}

  private static EventBackfillCycle backfillCycle(M3TestEnvironment fixture, TableGroupStores stores,
      io.etcdhbase.core.commit.EventHistoryPinManager pins, BudgetManager budgets,
      BoundedPublicationHandoff handoff, SerialMutationQueue ownerLane) {
    var invocations = new InvocationService(stores.invocations());
    var preparation = new EventBackfillPreparation(new LeaseAuxiliaryMutationPreparation(
        new ResultPreparation(stores.resultRepository()), stores.results(),
        new ManifestPreparation(stores.manifestRepository(), new ManifestPreparation.Limits(0, 0, 0, 0)),
        invocations));
    var publisher = new CommitPublisher(stores.control(), stores.outcomes(),
        new CommitPlanVerifier(stores.manifests(), stores.materialization(), stores.results(),
            stores.auxiliaryMaterialization(), new AuxiliaryLeasePlanVerifier(
                LeaseStateMessages::decode, LeaseBindingMessages::decode)),
        stores.invocations(), handoff, stores.finalizer());
    return new EventBackfillCycle(fixture.system().tableGroupId(), ownerLane, stores, pins, invocations,
        preparation, publisher, budgets, fixture.identity(), AUTHORIZATION, Clock.systemUTC());
  }

  private static void rejectLateLegacyPut(M3TestEnvironment fixture, TableGroupStores stores,
      CommitOwnerService.OwnerToken staleOwner, InvocationBinding staleBinding) throws Exception {
    var tableGroup = fixture.system().tableGroupId();
    var limits = new BudgetManager.Limits(4, 4, 4, 4, 4, 1L << 20, 256L << 20);
    var budgets = new BudgetManager(limits, Map.of(tableGroup, limits), limits);
    try (var scope = RequestScope.withTimeout(TIMEOUT);
         var account = budgets.admit(tableGroup, scope,
             new BudgetManager.Reservation(64L << 10, 64L << 10, 2L << 20, 16L << 20, 64L << 20))) {
      var worker = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
      var handoff = new BoundedPublicationHandoff(1, 1, TIMEOUT);
      try {
        var invocations = new InvocationService(stores.invocations());
        var preparation = new PutCommitPreparation(new ResultPreparation(stores.resultRepository()), stores.results(),
            new ManifestPreparation(stores.manifestRepository(),
                new ManifestPreparation.Limits(1, 4L << 20, 1, 8L << 20)), invocations);
        var publisher = new CommitPublisher(stores.control(), stores.outcomes(),
            new CommitPlanVerifier(stores.manifests(), stores.materialization(), stores.results(),
                stores.auxiliaryMaterialization(), new AuxiliaryLeasePlanVerifier(
                    LeaseStateMessages::decode, LeaseBindingMessages::decode)),
            stores.invocations(), handoff, stores.finalizer());
        var executor = new PutMutationExecutor(tableGroup, fixture.system().profileFingerprint(),
            stores.control(), stores.views(), stores.manifests(), fixture.factory(), fixture.primary(), worker,
            preparation, publisher, 5L << 20, 8L << 20);
        var failure = assertThrows(CompletionException.class,
            () -> executor.executeNew(new PutCommand(ByteKey.copyOf(new byte[] {9, 0, (byte) 0xff}),
                new byte[] {7, 3}, 0, false, false, false), staleBinding, staleOwner, fixture.identity(),
                serviceProof(fixture, stores, scope), scope, account).join());
        Throwable cause = rootCause(failure);
        assertEquals(BackendFailure.Category.UNAVAILABLE,
            ((BackendFailure) cause).category());
      } finally {
        handoff.close();
        handoff.drained().join();
        worker.shutdown();
        if (!worker.awaitTermination(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("late legacy Put worker did not stop");
        }
      }
    }
  }

  @Test
  void publishesAndReopensLegacyBackfillOnBothLayouts() throws Exception {
    for (var layout : List.of(StorageTableBinding.Layout.HISTORY, StorageTableBinding.Layout.NATIVE)) {
      try (var fixture = M3TestEnvironment.start(layout);
           var scope = RequestScope.withTimeout(TIMEOUT)) {
        var original = TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
            fixture.primary(), fixture.current(), PINS, scope).join();
        long now = System.currentTimeMillis();
        var owner = new CommitOwnerService(original.control())
            .claim("backfill-test-owner", now, now + TIMEOUT.toMillis(), scope).join().orElseThrow();
        owner = new AuthorizationBarrierUpgrade(original.control()).enable(owner, now, scope).join();
        writeLegacyPut(fixture, original, owner);
        enableCapabilities(fixture, scope);
        var stores = TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
            fixture.primary(), fixture.current(), PINS, scope).join();
        owner = new AuxiliaryFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
        owner = new LeaseBindingFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
        owner = new LeaseExpiryFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
        owner = new EventIndexFormatUpgrade(stores.control()).upgrade(owner, now, scope).join();
        var selected = new EventHistoryRegistryUpgrade(stores.records(), stores.control(), PINS, Clock.systemUTC())
            .upgrade(owner, scope).join();
        owner = selected.owner();
        owner = new AuthorizationBarrierUpgrade(stores.control()).enable(owner, now, scope).join();
        var pins = selected.registry();

        var limits = new BudgetManager.Limits(2, 2, 2, 2, 2, 1_000_000, 1024L << 20);
        var budgets = new BudgetManager(limits, Map.of(fixture.system().tableGroupId(), limits), limits);
        var account = budgets.admit(fixture.system().tableGroupId(), scope,
            new BudgetManager.Reservation(8192, 8192, 256L << 20, 8192, 8L << 20),
            new BudgetManager.ReadLimits(1000, 8L << 30, 1000, 1000, 1000));
        var budget = new ManifestCatalog.ProofReadBudget(scope, account, 64, 4L << 30);
        var checkpoint = new EventIndexBackfillPlanner(stores.control(), stores.decisions())
            .plan(owner, pins.namespace().orElseThrow(), pins.registryIdentity(), scope, budget).join();
        var capture = new EventIndexBackfillCapture(pins, stores.control(), stores.decisions());
        var window = capture.open(checkpoint, AUTHORIZATION, scope, budget).join();
        var invocations = new InvocationService(stores.invocations());
        var invocation = InvocationBinding.begin(InvocationId.create(), AUTHORIZATION, AUTHORIZATION,
            TransactionId.create(), owner.epoch(), checkpoint.sequence() - 1, checkpoint.upperRevision());
        invocation = invocations.bindOrJoin(invocation, scope).join();
        var preparation = new EventBackfillPreparation(new LeaseAuxiliaryMutationPreparation(
            new ResultPreparation(stores.resultRepository()), stores.results(),
            new ManifestPreparation(stores.manifestRepository(), new ManifestPreparation.Limits(0, 0, 0, 0)),
            invocations));
        var handoff = new BoundedPublicationHandoff(1, 1, TIMEOUT);
        try {
          var publisher = new CommitPublisher(stores.control(), stores.outcomes(),
              new CommitPlanVerifier(stores.manifests(), stores.materialization(), stores.results(),
                  stores.auxiliaryMaterialization(), new AuxiliaryLeasePlanVerifier(
                      LeaseStateMessages::decode, LeaseBindingMessages::decode)),
              stores.invocations(), handoff, stores.finalizer());
          var result = new EventBackfillExecutor(stores.control(), preparation, publisher, Clock.systemUTC())
              .publish(invocation, owner, checkpoint, window,
                  serviceProof(fixture, stores, scope), scope, account, budget).join();
          assertEquals(CommitOutcomeResolver.State.SELECTED_FINALIZED, result.state());
          var state = stores.control().read(scope).join().orElseThrow().state();
          assertEquals(2, state.finalizedSequence());
          assertEquals(2, state.finalizedRevision());
          assertFalse(checkpoint.complete());
          assertTrue(new HBaseEventRevisionIndexRepository(stores.records()).read(2, scope).join().isEmpty());
          var advanced = verifyLegacyAndPublish(fixture, stores, pins, owner, window, checkpoint,
              preparation, publisher, budgets, account, budget, scope);
          state = stores.control().read(scope).join().orElseThrow().state();
          assertEquals(3, state.finalizedSequence());
          assertEquals(2, state.finalizedRevision());
          var reopened = TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
              fixture.primary(), fixture.current(), PINS, scope).join();
          var durable = reopened.records().latestAtOrBefore(SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
              EventIndexBackfillCheckpoint.routePrefix(), state.finalizedSequence(), scope).join().orElseThrow();
          assertEquals(advanced, EventIndexBackfillCheckpoint.decode(durable.value()));
          assertTrue(advanced.complete());
          var index = new HBaseEventRevisionIndexRepository(reopened.records()).read(2, scope).join().orElseThrow();
          var decision = reopened.decisions().read(1, scope).join().orElseThrow();
          var root = reopened.manifests().readRoot(decision.manifestRoot(), scope).join().orElseThrow();
          assertEquals(EventRevisionIndex.fromSelected(decision, root), index);
        } finally {
          handoff.close();
          handoff.drained().join();
          window.close();
          window.releaseCompletion().toCompletableFuture().join();
        }
      }
    }
  }

  // Legacy here means no event-index capability; new publication still requires the auth fence.
  private static void writeLegacyPut(M3TestEnvironment fixture, TableGroupStores stores,
      CommitOwnerService.OwnerToken owner) throws Exception {
    var limits = new BudgetManager.Limits(4, 4, 4, 4, 4, 1L << 20, 256L << 20);
    var budgets = new BudgetManager(limits, Map.of(fixture.system().tableGroupId(), limits), limits);
    var worker = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
    var handoff = new BoundedPublicationHandoff(1, 1, TIMEOUT);
    try (var scope = RequestScope.withTimeout(TIMEOUT)) {
      var account = budgets.admit(fixture.system().tableGroupId(), scope,
          new BudgetManager.Reservation(64L << 10, 64L << 10, 2L << 20, 16L << 20, 64L << 20));
      var invocations = new InvocationService(stores.invocations());
      var binding = InvocationBinding.begin(InvocationId.create(), AUTHORIZATION, AUTHORIZATION,
          TransactionId.create(), owner.epoch(), 0, 1);
      binding = invocations.bindOrJoin(binding, scope).join();
      var preparation = new PutCommitPreparation(new ResultPreparation(stores.resultRepository()), stores.results(),
          new ManifestPreparation(stores.manifestRepository(),
              new ManifestPreparation.Limits(1, 4L << 20, 1, 8L << 20)), invocations);
      var publisher = new CommitPublisher(stores.control(), stores.outcomes(),
          new CommitPlanVerifier(stores.manifests(), stores.materialization(), stores.results()),
          stores.invocations(), handoff, stores.finalizer());
      var executor = new PutMutationExecutor(fixture.system().tableGroupId(), fixture.system().profileFingerprint(),
          stores.control(), stores.views(), stores.manifests(), fixture.factory(), fixture.primary(), worker,
          preparation, publisher, 5L << 20, 8L << 20);
      var command = new PutCommand(ByteKey.copyOf(new byte[] {1, 0, (byte) 0xff}),
          new byte[] {4, 2}, 0, false, false, false);
      assertEquals(binding.invocationId(), executor.executeNew(command, binding, owner,
          fixture.identity(), serviceProof(fixture, stores, scope), scope, account).join());
    } finally {
      handoff.close();
      handoff.drained().join();
      worker.shutdown();
      if (!worker.awaitTermination(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("legacy Put worker did not stop");
      }
    }
  }

  private static EventIndexBackfillCheckpoint verifyLegacyAndPublish(M3TestEnvironment fixture,
      TableGroupStores stores, io.etcdhbase.core.commit.EventHistoryPinManager pins,
      CommitOwnerService.OwnerToken owner, io.etcdhbase.core.commit.EventBackfillWindow window,
      EventIndexBackfillCheckpoint checkpoint, EventBackfillPreparation preparation,
      CommitPublisher publisher, BudgetManager budgets, BudgetManager.Account account,
      ManifestCatalog.ProofReadBudget windowBudget, RequestScope scope) throws Exception {
    var source = new SelectedSequenceReader(pins, stores.control(), stores.decisions(),
        stores.manifestRepository(), new HBaseEventRevisionIndexRepository(stores.records()));
    EventIndexBackfillStep.Prepared verified;
    try (var stepScope = RequestScope.withTimeout(TIMEOUT)) {
      var stepAccount = budgets.admit(fixture.system().tableGroupId(), stepScope,
          new BudgetManager.Reservation(8192, 8192, 256L << 20, 8192, 8192),
          new BudgetManager.ReadLimits(1000, 8L << 30, 1000, 1000, 1000));
      var stepBudget = new ManifestCatalog.ProofReadBudget(stepScope, stepAccount, 64, 4L << 30);
      try (var step = EventIndexBackfillStep.open(source, stores.control(), window, checkpoint,
          AUTHORIZATION, owner.epoch(), 3, stepScope, stepBudget, windowBudget).join()) {
        Optional<EventIndexBackfillStep.Prepared> result = Optional.empty();
        for (int event = 0; event < 8 && result.isEmpty(); event++) {
          result = step.next(stepBudget, windowBudget).join();
        }
        verified = result.orElseThrow(() -> new IllegalStateException("legacy event did not finish"));
      }
    }
    var advanced = verified.checkpoint();
    assertTrue(verified.index().isPresent());
    var invocations = new InvocationService(stores.invocations());
    var proposed = InvocationBinding.begin(InvocationId.create(), AUTHORIZATION, AUTHORIZATION,
        TransactionId.create(), owner.epoch(), 2, 2);
    var invocation = invocations.bindOrJoin(proposed, scope).join();
    var result = new EventBackfillExecutor(stores.control(), preparation, publisher, Clock.systemUTC())
        .publish(invocation, owner, advanced, window,
            serviceProof(fixture, stores, scope), scope, account, windowBudget).join();
    assertEquals(CommitOutcomeResolver.State.SELECTED_FINALIZED, result.state());
    return advanced;
  }

  private static void enableCapabilities(M3TestEnvironment fixture, RequestScope scope) {
    var request = new HBaseRequestContext(scope);
    var connection = request.borrowConnection(fixture.factory(), fixture.identity()).join();
    var admin = connection.getAdmin();
    var descriptor = request.execute(() -> admin.getDescriptor(fixture.system().table())).join();
    descriptor = fixture.system().withAuxiliaryCapability(descriptor);
    descriptor = fixture.system().withLeaseBindingCapability(descriptor);
    descriptor = fixture.system().withLeaseExpiryCheckpointCapability(descriptor);
    descriptor = fixture.system().withEventRevisionIndexCapability(descriptor);
    var replacement = descriptor;
    request.execute(() -> admin.modifyTable(replacement)).join();
  }

  private static CommitAuthorizationProof serviceProof(
      M3TestEnvironment fixture, TableGroupStores stores, RequestScope scope) {
    var state = stores.control().read(scope).join().orElseThrow().state();
    return ServiceAuthorizationContextReference.publicationProof(
        fixture.identity(), AUTHORIZATION, state.authorizationBarrierGeneration());
  }
}
