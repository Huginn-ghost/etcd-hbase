package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class InvocationResultResolverTest {
  @Test
  void lostQueryFenceAcknowledgementAndFreshReplayKeepDistinctAdmissionNonces() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.completeWithoutChanges();
      fixture.invocations.loseQueryFenceAcknowledgement = true;
      try (var first = fixture.resolveNoChanges()) {
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(first.payload()));
      }
      var firstFence = fixture.invocations.binding.resultQueryFence().orElseThrow();
      try (var replay = fixture.resolveNoChanges()) {
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(replay.payload()));
      }
      assertFalse(firstFence.equals(fixture.invocations.binding.resultQueryFence().orElseThrow()));
    }
  }

  @Test
  void lostAdmissionAckCanFinishAfterClosureStartsButNewQueriesCannotEnter() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.completeWithoutChanges();
      fixture.invocations.loseQueryFenceAcknowledgement = true;
      fixture.invocations.closeAdmissionAfterFence = true;
      try (var first = fixture.resolveNoChanges()) {
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(first.payload()));
      }
      assertTrue(fixture.invocations.binding.queryWindowClosing());
      var failure = assertThrows(CompletionException.class, fixture::resolveNoChanges);
      assertInstanceOf(ResultQueryUnavailable.class, failure.getCause());
    }
  }

  @Test
  void resolvesLostTransitionAcknowledgementAndReplaysTheSamePersistedBytes() throws Exception {
    try (Fixture fixture = new Fixture()) {
      fixture.invocations.loseAcknowledgement = true;
      try (var first = fixture.resolve()) {
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(first));
      }
      assertEquals(InvocationBinding.State.SELECTED, fixture.invocations.binding.state());
      assertEquals(fixture.reference.token(), fixture.invocations.binding.resultReference().orElseThrow());
      try (var replay = fixture.resolve()) {
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(replay));
      }
      assertEquals(1, fixture.invocations.casCalls);
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
    }
  }

  @Test
  void refusesMissingResultWrongAuthorizationAndClosedQueryWindow() throws Exception {
    try (Fixture fixture = new Fixture()) {
      fixture.results.missingPage = true;
      assertThrows(CompletionException.class, fixture::resolve);
      assertEquals(InvocationBinding.State.SEALED, fixture.invocations.binding.state());
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      byte[] wrongAuth = new byte[32];
      wrongAuth[0] = 1;
      assertThrows(CompletionException.class, () -> fixture.resolver.resolve(fixture.id, fixture.digest,
          ByteKey.copyOf(wrongAuth), fixture.scope, fixture.account).join());
      fixture.results.missingPage = false;
      fixture.invocations.closeAfterCas = true;
      assertThrows(CompletionException.class, fixture::resolve);
      assertEquals(InvocationBinding.State.WINDOW_CLOSED, fixture.invocations.binding.state());
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      assertThrows(CompletionException.class, fixture::resolve);
    }
  }

  @Test
  void closedWindowHasAnExplicitFailureForEveryResolutionEntryPoint() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.completeWithoutChanges();
      fixture.invocations.binding = fixture.invocations.binding.closeQueryWindow();
      List<Runnable> queries = List.of(
          () -> fixture.resolve(), () -> fixture.resolveNoChanges(),
          () -> fixture.resolver.resolveInvocation(fixture.id, fixture.digest, fixture.digest,
              fixture.scope, fixture.account).join(),
          () -> fixture.resolver.resolveTransaction(fixture.id, fixture.digest, fixture.digest,
              fixture.scope, fixture.account).join());
      for (Runnable query : queries) {
        var failure = assertThrows(CompletionException.class, query::run);
        assertInstanceOf(ResultQueryUnavailable.class, failure.getCause());
      }
      assertEquals(0, fixture.controlReads);
    }
  }

  @Test
  void replaysTheSameNoChangeResultWithoutReadingACommitDecision() throws Exception {
    try (Fixture fixture = new Fixture()) {
      fixture.completeWithoutChanges();
      try (var first = fixture.resolveNoChanges(); var replay = fixture.resolveNoChanges()) {
        assertEquals(1, first.revision());
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(first.payload()));
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(replay.payload()));
      }
      assertEquals(0, fixture.controlReads);
      assertEquals(0, fixture.invocations.casCalls);
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      byte[] wrongAuth = new byte[32];
      wrongAuth[0] = 1;
      assertThrows(CompletionException.class, () -> fixture.resolver.resolveNoChanges(fixture.id,
          fixture.digest, ByteKey.copyOf(wrongAuth), fixture.scope, fixture.account).join());
    }
  }

  @Test
  void resolvesEitherDurableInvocationOutcomeForProtocolProjection() throws Exception {
    try (Fixture fixture = new Fixture()) {
      fixture.completeWithoutChanges();
      try (var resolved = fixture.resolver.resolveInvocation(fixture.id, fixture.digest,
          fixture.digest, fixture.scope, fixture.account).join()) {
        assertEquals(1, resolved.revision());
        assertFalse(resolved.containsKeyChanges());
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(resolved.payload()));
      }
      assertEquals(0, fixture.controlReads);
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
    }
  }

  @Test
  void noChangeReplayRejectsMissingPagesAndAWindowClosedDuringLoad() throws Exception {
    try (Fixture fixture = new Fixture()) {
      fixture.completeWithoutChanges();
      fixture.results.missingPage = true;
      assertThrows(CompletionException.class, fixture::resolveNoChanges);
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      fixture.results.missingPage = false;
      fixture.results.afterRead = () -> fixture.invocations.binding =
          fixture.invocations.binding.closeQueryWindow();
      assertThrows(CompletionException.class, fixture::resolveNoChanges);
      assertEquals(InvocationBinding.State.WINDOW_CLOSED, fixture.invocations.binding.state());
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      assertThrows(CompletionException.class, fixture::resolveNoChanges);
      assertEquals(0, fixture.controlReads);
    }
  }

  @Test
  void transactionResolutionDistinguishesNoChangeFromMetadataOnlyPublication() throws Exception {
    try (Fixture fixture = new Fixture()) {
      assertThrows(CompletionException.class, () -> fixture.resolver.resolveTransaction(
          fixture.id, fixture.digest, fixture.digest, fixture.scope, fixture.account).join());
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      fixture.completeWithoutChanges();
      try (var result = fixture.resolver.resolveTransaction(fixture.id, fixture.digest,
          fixture.digest, fixture.scope, fixture.account).join()) {
        assertEquals(1, result.revision());
        assertFalse(result.changed());
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(result.payload()));
      }
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
    }
  }

  @Test
  void selectedAndNoChangeQueriesHoldExactTransactionUntilMaterialization() throws Exception {
    for (boolean noChanges : new boolean[] {false, true}) {
      try (var fixture = new Fixture()) {
        if (noChanges) fixture.completeWithoutChanges();
        fixture.results.afterRead = () -> {
          var boundary = fixture.pins.advanceRegistrationFloors(9, 8, fixture.scope).join();
          assertEquals(9, boundary.safeRevision());
          assertEquals(8, boundary.safeSequence());
          assertTrue(boundary.protections().stream().anyMatch(protection ->
              protection.transactionId().equals(Optional.of(fixture.invocations.binding.transactionId()))));
          var reopened = SnapshotPinManager.open(fixture.pinRecords, fixture.pinConfiguration,
              fixture.clock, fixture.scope).join();
          assertEquals(boundary, reopened.readBoundary(fixture.scope).join());
        };
        try (var result = fixture.resolver.resolveInvocation(fixture.id, fixture.digest,
            fixture.digest, fixture.scope, fixture.account).join()) {
          assertArrayEquals(new byte[] {1, 2, 3}, bytes(result.payload()));
          var boundary = fixture.pins.readBoundary(fixture.scope).join();
          assertEquals(9, boundary.safeRevision());
          assertEquals(8, boundary.safeSequence());
          assertTrue(boundary.protections().isEmpty());
        }
      }
    }
  }

  @Test
  void longAndUnboundedRequestDeadlinesCanRegisterExactResultProtection() throws Exception {
    try (var fixture = new Fixture()) {
      for (var queryScope : List.of(RequestScope.withTimeout(Duration.ofMinutes(10)),
          RequestScope.withoutDeadline())) {
        try (queryScope) {
          var pin = fixture.pins.registerResultQuery(fixture.invocations.binding, queryScope).join();
          var protection = fixture.pins.readBoundary(queryScope).join().protections().getFirst();
          assertEquals(Optional.of(fixture.invocations.binding.transactionId()), protection.transactionId());
          assertTrue(protection.rootIdentity().isEmpty());
          pin.complete(queryScope).join();
        }
      }
    }
  }

  @Test
  void resultQueryProtectionAcceptsTerminalRevisionAndSequence() throws Exception {
    try (var fixture = new Fixture()) {
      var binding = InvocationBinding.begin(fixture.id, fixture.digest, fixture.digest,
          TransactionId.create(), 1, Long.MAX_VALUE, Long.MAX_VALUE)
          .completeWithoutChanges(fixture.reference.token());
      var pin = fixture.pins.registerResultQuery(binding, fixture.scope).join();
      var boundary = fixture.pins.advanceRegistrationFloors(Long.MAX_VALUE, Long.MAX_VALUE, fixture.scope).join();
      assertEquals(Long.MAX_VALUE, boundary.safeRevision());
      assertEquals(Long.MAX_VALUE, boundary.safeSequence());
      assertEquals(1, boundary.protections().size());
      pin.complete(fixture.scope).join();
      assertTrue(fixture.pins.readBoundary(fixture.scope).join().protections().isEmpty());
    }
  }

  @Test
  void resultQueriesRemainAvailableAfterBothRegistrationFloorsAdvance() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.pins.advanceRegistrationFloors(9, 8, fixture.scope).join();
      fixture.results.afterRead = () -> {
        var boundary = fixture.pins.readBoundary(fixture.scope).join();
        assertEquals(9, boundary.safeRevision());
        assertEquals(8, boundary.safeSequence());
        assertTrue(boundary.protections().stream().anyMatch(protection ->
            protection.transactionId().equals(Optional.of(fixture.invocations.binding.transactionId()))));
      };
      try (var result = fixture.resolve()) {
        assertArrayEquals(new byte[] {1, 2, 3}, bytes(result));
      }
      assertTrue(fixture.invocations.binding.resultQueryFence().isPresent());
    }
  }

  @Test
  void expiredOrRevokedQueryCannotDeliverMaterializedBytes() throws Exception {
    for (boolean revoke : new boolean[] {false, true}) {
      try (var fixture = new Fixture()) {
        fixture.completeWithoutChanges();
        fixture.results.afterRead = () -> {
          fixture.now.addAndGet(61_000);
          if (revoke) fixture.pins.revokeExpiredPins(fixture.scope).join();
        };
        assertThrows(CompletionException.class, fixture::resolveNoChanges);
        assertEquals(62_000, fixture.now.get(), "the result must be read before invalidating its pin");
        if (fixture.scope.isClosed()) {
          // The renewal worker can cancel the request before asynchronous resource cleanup finishes.
          fixture.scope.cleanupCompletion().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        }
        assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
      }
    }
  }

  @Test
  void cancelledQueryKeepsDurableProtectionUntilTheActualProducerStops() throws Exception {
    try (var fixture = new Fixture(); var inspection = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      fixture.completeWithoutChanges();
      var producer = new CompletableFuture<Void>();
      fixture.scope.trackPhysicalProducer(producer);
      fixture.results.afterRead = () -> fixture.scope.cancel();
      assertThrows(CompletionException.class, fixture::resolveNoChanges);
      assertEquals(1, fixture.pins.readBoundary(inspection).join().protections().size());
      assertFalse(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
      producer.complete(null);
      fixture.scope.cleanupOutcomeCompletion().toCompletableFuture().join();
      assertTrue(fixture.pins.readBoundary(inspection).join().protections().isEmpty());
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
    }
  }

  @Test
  void cancelledProducerIsRenewedAcrossItsOriginalLeaseUntilPhysicalDrain() throws Exception {
    try (var fixture = new Fixture(Duration.ofMillis(90), Duration.ofSeconds(5));
        var inspection = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      fixture.completeWithoutChanges();
      var producer = new CompletableFuture<Void>();
      var renewed = new java.util.concurrent.CountDownLatch(1);
      fixture.pinRecords.shardUpdated = shard -> {
        if (shard.slots().stream().anyMatch(slot -> slot.status() == SnapshotPinShard.Status.ACTIVE
            && slot.expiresAtEpochMillis() >= 1170)) renewed.countDown();
      };
      fixture.scope.trackPhysicalProducer(producer);
      fixture.results.afterRead = () -> fixture.scope.cancel();
      try {
        assertThrows(CompletionException.class, fixture::resolveNoChanges);
        fixture.now.set(1080);
        assertTrue(renewed.await(5, java.util.concurrent.TimeUnit.SECONDS));
        fixture.now.set(1100); // The initial lease expired at 1090, the renewed one has not.
        var boundary = fixture.pins.advanceRegistrationFloors(9, 8, inspection).join();
        assertTrue(boundary.protections().stream().anyMatch(protection ->
            protection.transactionId().equals(Optional.of(fixture.invocations.binding.transactionId()))));
        assertFalse(fixture.scope.cleanupCompletion().toCompletableFuture().isDone());
      } finally {
        producer.complete(null);
      }
      fixture.scope.cleanupOutcomeCompletion().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(fixture.pins.readBoundary(inspection).join().protections().isEmpty());
    }
  }

  @Test
  void revokedDuringControlReadDoesNotDispatchTheCollectableDecision() throws Exception {
    try (var fixture = new Fixture()) {
      fixture.afterControlRead = () -> {
        fixture.now.addAndGet(61_000);
        fixture.pins.revokeExpiredPins(fixture.scope).join();
      };
      assertThrows(CompletionException.class, fixture::resolve);
      assertEquals(0, fixture.decisionReads);
      assertEquals(0, fixture.budgets.snapshot().allocatedBytes());
    }
  }

  @Test
  void longDeadlineStillResolvesTheAlreadyFinalizedOriginalResult() throws Exception {
    try (var fixture = new Fixture(Duration.ofMillis(90), Duration.ofMinutes(10));
        var result = fixture.resolve()) {
      assertArrayEquals(new byte[] {1, 2, 3}, bytes(result));
      assertEquals(InvocationBinding.State.SELECTED, fixture.invocations.binding.state());
      assertTrue(fixture.invocations.binding.resultQueryFence().isPresent());
    }
  }

  @Test
  void failedProducerDrainKeepsThePinAndSurfacesCleanupFailure() throws Exception {
    try (var fixture = new Fixture(); var inspection = RequestScope.withTimeout(Duration.ofSeconds(5))) {
      fixture.completeWithoutChanges();
      var producer = new CompletableFuture<Void>();
      fixture.scope.trackPhysicalProducer(producer);
      fixture.results.afterRead = () -> fixture.scope.cancel();
      assertThrows(CompletionException.class, fixture::resolveNoChanges);
      producer.completeExceptionally(new IllegalStateException("producer drain not confirmed"));
      assertThrows(CompletionException.class, () -> fixture.scope.cleanupOutcomeCompletion().toCompletableFuture().join());
      assertEquals(1, fixture.pins.readBoundary(inspection).join().protections().size());
    }
  }

  private static byte[] bytes(InvocationResultResolver.ResolvedResult value) {
    return bytes(value.payload());
  }

  private static byte[] bytes(ResultCatalog.RetainedResult value) {
    var buffer = value.buffer();
    byte[] bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    return bytes;
  }

  private static final class Fixture implements AutoCloseable {
    private final ByteKey digest = ByteKey.copyOf(new byte[32]);
    private final InvocationId id = InvocationId.create();
    private final RequestScope scope;
    private final BudgetManager budgets;
    private final BudgetManager.Account account;
    private final InvocationMemory invocations;
    private final ResultMemory results;
    private final ResultReference reference;
    private final InvocationResultResolver resolver;
    private final PinRecords pinRecords = new PinRecords();
    private final SnapshotPinConfiguration pinConfiguration;
    private final java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(1000);
    private final Clock clock = new Clock() {
      @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
      @Override public Clock withZone(java.time.ZoneId zone) { return this; }
      @Override public Instant instant() { return Instant.ofEpochMilli(now.get()); }
    };
    private final SnapshotPinManager pins;
    private int controlReads;
    private int decisionReads;
    private Runnable afterControlRead;

    private Fixture() throws Exception {
      this(Duration.ofMinutes(1), Duration.ofSeconds(5));
    }

    private Fixture(Duration lease, Duration timeout) throws Exception {
      scope = RequestScope.withTimeout(timeout);
      pinConfiguration = new SnapshotPinConfiguration(1, 16, lease);
      var limits = new BudgetManager.Limits(2, 0, 2, 1, 1, 0, 2_000_000);
      budgets = new BudgetManager(limits, Map.of("group", limits), limits);
      account = budgets.admit("group", scope, new BudgetManager.Reservation(0, 1, 1_000_000, 100));
      InvocationBinding preparing = InvocationBinding.begin(id, digest, digest, TransactionId.create(), 1, 0, 1);
      ResultIdentity identity = ResultIdentity.from(preparing);
      ResultPage page = new ResultPage(identity, 0, new byte[] {1, 2, 3});
      ResultDirectory directory = ResultDirectory.create(identity, List.of(ResultPageReference.from(page)));
      reference = directory.reference();
      ManifestRoot root = ManifestRoot.createWithResult(identity.transactionId(), 1, 0, 1,
          0, 0, Optional.empty(), 0, 0, Optional.empty(), reference);
      invocations = new InvocationMemory(preparing.seal(root.systemIdentity()));
      results = new ResultMemory(directory, page);
      PublicationSlot slot = new PublicationSlot(identity.transactionId(), id, 1, 0, 1,
          1, 1, false, root.systemIdentity(), root.digest());
      CommitState finalized = CommitState.initial(digest, 1).claimOwner("owner", 0, 1000)
          .publish(slot).finalizePublication(identity.transactionId());
      CommitControlStore control = new CommitControlStore() {
        @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope ignored) {
          controlReads++;
          if (afterControlRead != null) afterControlRead.run();
          return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(finalized, new byte[] {1})));
        }
        @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState state, RequestScope ignored) {
          throw new UnsupportedOperationException();
        }
        @Override public CompletableFuture<Boolean> compareAndSet(
            ControlSnapshot observed, CommitState state, RequestScope ignored) { throw new UnsupportedOperationException(); }
      };
      CommitDecision decision = CommitDecision.from(slot);
      CommitDecisionRepository decisions = new CommitDecisionRepository() {
        @Override public CompletableFuture<Optional<CommitDecision>> read(long sequence, RequestScope ignored) {
          decisionReads++;
          return CompletableFuture.completedFuture(sequence == 1 ? Optional.of(decision) : Optional.empty());
        }
        @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
            CommitDecision value, RequestScope ignored) { throw new UnsupportedOperationException(); }
      };
      pins = SnapshotPinManager.initializeFresh(pinRecords, pinConfiguration, clock, scope).join();
      resolver = new InvocationResultResolver(invocations, new CommitOutcomeResolver(control, decisions),
          new ManifestCatalog(new RootMemory(root)), new ResultCatalog(results), pins);
    }

    private InvocationResultResolver.ResolvedResult resolve() {
      return resolver.resolve(id, digest, digest, scope, account).join();
    }

    private void completeWithoutChanges() {
      var prior = invocations.binding;
      var preparing = InvocationBinding.begin(prior.invocationId(), prior.requestDigest(),
          prior.authorizationScopeDigest(), prior.transactionId(), prior.preparedOwnerEpoch(),
          prior.baseSequence(), prior.baseRevision());
      invocations.binding = preparing.completeWithoutChanges(reference.token());
    }

    private InvocationResultResolver.ResolvedNoChanges resolveNoChanges() {
      return resolver.resolveNoChanges(id, digest, digest, scope, account).join();
    }

    @Override public void close() { scope.close(); }
  }

  private static final class PinRecords implements SystemRecordStore {
    private record Key(SystemRecordType type, ByteKey identity) {}
    private final Map<Key, ByteKey> values = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile java.util.function.Consumer<SnapshotPinShard> shardUpdated = ignored -> {};
    @Override public int bucket(SystemRecordType type, ByteKey identity) { return 0; }
    @Override public CompletableFuture<Optional<ByteKey>> read(
        SystemRecordType type, ByteKey identity, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(values.get(new Key(type, identity))));
    }
    @Override public CompletableFuture<CreateResult> createIfAbsent(
        SystemRecordType type, ByteKey identity, ByteKey value, RequestScope scope) {
      var previous = values.putIfAbsent(new Key(type, identity), value);
      return CompletableFuture.completedFuture(previous == null ? CreateResult.CREATED
          : previous.equals(value) ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }
    @Override public CompletableFuture<Boolean> compareAndSet(SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) {
      var key = new Key(type, identity);
      boolean updated = expected.isPresent() ? values.replace(key, expected.orElseThrow(), replacement)
          : values.putIfAbsent(key, replacement) == null;
      if (updated && type == SystemRecordType.SNAPSHOT_PIN && identity.length() == 24) {
        shardUpdated.accept(SnapshotPinRecordCodec.decodeShard(replacement));
      }
      return CompletableFuture.completedFuture(updated);
    }
  }

  private static final class InvocationMemory implements InvocationRepository {
    private InvocationBinding binding;
    private boolean loseAcknowledgement;
    private boolean closeAfterCas;
    private boolean loseQueryFenceAcknowledgement;
    private boolean closeAdmissionAfterFence;
    private int casCalls;
    private InvocationMemory(InvocationBinding binding) { this.binding = binding; }
    @Override public CompletableFuture<Optional<InvocationBinding>> read(InvocationId id, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.of(binding));
    }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
        InvocationBinding binding, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Boolean> compareAndSet(
        InvocationBinding expected, InvocationBinding replacement, RequestScope scope) {
      boolean stateTransition = expected.state() != replacement.state();
      if (stateTransition) casCalls++;
      if (binding != expected) return CompletableFuture.completedFuture(false);
      binding = closeAfterCas && stateTransition ? replacement.closeQueryWindow() : replacement;
      boolean queryAdmission = !expected.resultQueryFence().equals(replacement.resultQueryFence());
      if (queryAdmission && closeAdmissionAfterFence) binding = binding.beginQueryWindowClosure();
      if (queryAdmission && loseQueryFenceAcknowledgement) {
        loseQueryFenceAcknowledgement = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      if (loseAcknowledgement && stateTransition) {
        loseAcknowledgement = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }
  }

  private static final class ResultMemory implements ResultRepository {
    private final ResultDirectory directory;
    private final ResultPage page;
    private boolean missingPage;
    private Runnable afterRead;
    private ResultMemory(ResultDirectory directory, ResultPage page) { this.directory = directory; this.page = page; }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createPage(ResultPage value, RequestScope scope) {
      throw new UnsupportedOperationException();
    }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createDirectory(
        ResultDirectory value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<ResultPage>> readPage(
        ResultIdentity identity, int index, RequestScope scope) {
      if (afterRead != null) afterRead.run();
      return CompletableFuture.completedFuture(missingPage ? Optional.empty() : Optional.of(page));
    }
    @Override public CompletableFuture<Optional<ResultDirectory>> readDirectory(ResultIdentity identity, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.of(directory));
    }
  }

  private static final class RootMemory implements ManifestRepository {
    private final ManifestRoot root;
    private RootMemory(ManifestRoot root) { this.root = root; }
    @Override public CompletableFuture<Optional<ManifestRoot>> readRoot(ByteKey id, RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.of(root));
    }
    @Override public int candidateBucket(PreparedCandidate value) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createCandidate(PreparedCandidate value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createPage(ManifestPage value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createDirectoryPage(ManifestDirectoryPage value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createEvent(PreparedEvent value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createEventPage(EventPage value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> createEventDirectoryPage(EventDirectoryPage value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<SystemRecordStore.CreateResult> seal(ManifestRoot value, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<PreparedCandidate>> readCandidate(ByteKey id, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<ManifestPage>> readPage(ByteKey id, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<ManifestDirectoryPage>> readDirectoryPage(ByteKey id, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<PreparedEvent>> readEvent(ByteKey id, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<EventPage>> readEventPage(ByteKey id, RequestScope scope) { throw new UnsupportedOperationException(); }
    @Override public CompletableFuture<Optional<EventDirectoryPage>> readEventDirectoryPage(ByteKey id, RequestScope scope) { throw new UnsupportedOperationException(); }
  }
}
