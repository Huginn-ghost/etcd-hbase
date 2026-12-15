package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.lease.ExpiryCandidateIdentity;
import io.etcdhbase.core.lease.ExpiryCandidateRecord;
import io.etcdhbase.core.lease.LeaseEnumerationPointer;
import io.etcdhbase.core.lease.LeaseBindingVersion;
import io.etcdhbase.core.lease.LeaseExpiryCheckpoint;
import io.etcdhbase.core.lease.EmptyLeaseExpiryWindowProof;
import io.etcdhbase.core.lease.LeaseIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class SystemRecordAuxiliaryMaterializationStoreTest {
  @Test
  void immutableVersionsArePreflightedAndAppliedIdempotently() {
    var records = new MemorySystemRecordStore();
    var materialization = materialization(records);
    TransactionId transactionId = TransactionId.create();
    long leaseId = -11;
    PreparedAuxiliaryRecord state = stateRecord(transactionId, 0, leaseId, 1, new byte[] {1, 2});
    CommitDecision decision = decision(transactionId, 1);

    try (RequestScope scope = scope()) {
      materialization.preflight(state, scope).join();
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.APPLIED,
          materialization.applySelected(decision, state, scope).join());
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.ALREADY_APPLIED,
          materialization.applySelected(decision, state, scope).join());

      PreparedAuxiliaryRecord conflict = stateRecord(transactionId, 0, leaseId, 1,
          new byte[] {9, 9});
      assertThrows(CompletionException.class, () -> materialization.preflight(conflict, scope).join());
      assertThrows(CompletionException.class,
          () -> materialization.applySelected(decision, conflict, scope).join());
    }
  }

  @Test
  void enumerationPointerOnlyMovesForwardAndUnknownCasIsResolvedByReadback() {
    var records = new MemorySystemRecordStore();
    var materialization = materialization(records);
    long leaseId = 23;
    ByteKey identity = LeaseRecordIdentity.enumeration(leaseId);
    TransactionId firstTransaction = TransactionId.create();
    PreparedAuxiliaryRecord first = pointerRecord(firstTransaction, 0, leaseId, 1);

    try (RequestScope scope = scope()) {
      records.failNextCasAfterApply = true;
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.ALREADY_APPLIED,
          materialization.applySelected(decision(firstTransaction, 1), first, scope).join());
      assertEquals(new LeaseEnumerationPointer(1).encode(), records.value(SystemRecordType.LEASE_ENUMERATION, identity));

      TransactionId secondTransaction = TransactionId.create();
      PreparedAuxiliaryRecord second = pointerRecord(secondTransaction, 1, leaseId, 2);
      materialization.preflight(second, scope).join();
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.APPLIED,
          materialization.applySelected(decision(secondTransaction, 2), second, scope).join());
      assertEquals(new LeaseEnumerationPointer(2).encode(), records.value(SystemRecordType.LEASE_ENUMERATION, identity));
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.SUPERSEDED,
          materialization.applySelected(decision(firstTransaction, 1), first, scope).join());

      PreparedAuxiliaryRecord stale = pointerRecord(TransactionId.create(), 0, leaseId, 1);
      assertThrows(CompletionException.class, () -> materialization.preflight(stale, scope).join());
    }
  }

  @Test
  void expiryCandidateMustNameTheSelectedLeaseVersion() {
    var records = new MemorySystemRecordStore();
    var materialization = materialization(records);
    TransactionId transactionId = TransactionId.create();
    PreparedAuxiliaryRecord candidate = PreparedAuxiliaryRecord.create(transactionId, 1, 0, 0,
        SystemRecordType.EXPIRY_CANDIDATE,
        new ExpiryCandidateIdentity(100_000, 17, 1, 0).encode(),
        new ExpiryCandidateRecord(2).encode());

    try (RequestScope scope = scope()) {
      assertThrows(CompletionException.class, () -> materialization.preflight(candidate, scope).join());
    }
  }

  @Test
  void expiryWindowJumpRequiresMatchingRequestScopedEmptyProof() throws Exception {
    var records = new MemorySystemRecordStore();
    var materialization = materialization(records);
    var before = new LeaseExpiryCheckpoint(1, 1, 4, 0, 1000, LeaseExpiryCheckpoint.idleAt(1000));
    var after = new LeaseExpiryCheckpoint(1, 2, 4, 1, 1100, LeaseExpiryCheckpoint.idleAt(1101));
    var candidate = PreparedAuxiliaryRecord.create(TransactionId.create(), 1, 1, 0,
        SystemRecordType.LEASE_EXPIRY_CHECKPOINT, LeaseExpiryCheckpoint.versionIdentity(2), after.encode());
    try (var scope = scope()) {
      records.createIfAbsent(SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
          LeaseExpiryCheckpoint.versionIdentity(1), before.encode(), scope).join();
      assertThrows(CompletionException.class, () -> materialization.preflight(candidate, scope).join());
      var limits = new BudgetManager.Limits(4, 4, 4, 4, 4, 1_000_000, 16L << 20);
      var account = new BudgetManager(limits, Map.of("group", limits), limits).admit("group", scope,
          new BudgetManager.Reservation(4096, 64L << 10, 1L << 20, 0, 0));
      var proof = EmptyLeaseExpiryWindowProof.capture(records, before, after, scope, account, ignored -> {})
          .join().orElseThrow();
      materialization.preflight(candidate, scope, Optional.of(proof)).join();
      try (var unrelated = scope()) {
        assertThrows(CompletionException.class,
            () -> materialization.preflight(candidate, unrelated, Optional.of(proof)).join());
      }
      var different = new LeaseExpiryCheckpoint(1, 2, 4, 1, 1200, LeaseExpiryCheckpoint.idleAt(1201));
      var other = PreparedAuxiliaryRecord.create(TransactionId.create(), 1, 1, 0,
          SystemRecordType.LEASE_EXPIRY_CHECKPOINT, LeaseExpiryCheckpoint.versionIdentity(2), different.encode());
      assertThrows(CompletionException.class, () -> materialization.preflight(other, scope, Optional.of(proof)).join());
    }
  }

  @Test
  void expiryCheckpointVersionsAreSelectedAndMaterializedIdempotently() {
    var records = new MemorySystemRecordStore();
    var materialization = materialization(records);
    TransactionId firstTransaction = TransactionId.create();
    PreparedAuxiliaryRecord first = checkpointRecord(firstTransaction, 0, 1,
        new LeaseExpiryCheckpoint.Position(0, 1_000, 0, Optional.empty()));
    CommitDecision firstDecision = decision(firstTransaction, 1);

    try (RequestScope scope = scope()) {
      materialization.preflight(first, scope).join();
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.APPLIED,
          materialization.applySelected(firstDecision, first, scope).join());

      TransactionId secondTransaction = TransactionId.create();
      PreparedAuxiliaryRecord second = checkpointRecord(secondTransaction, 1, 2,
          new LeaseExpiryCheckpoint.Position(0, 1_000, 0,
              Optional.of(new ExpiryCandidateIdentity(500, 17, 1, 0).encode())));
      CommitDecision secondDecision = decision(secondTransaction, 2);
      materialization.preflight(second, scope).join();
      records.failNextCreateAfterApply = true;
      assertThrows(CompletionException.class,
          () -> materialization.applySelected(secondDecision, second, scope).join());
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.ALREADY_APPLIED,
          materialization.applySelected(secondDecision, second, scope).join());
      assertEquals(second.payload(), records.value(SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
          LeaseExpiryCheckpoint.versionIdentity(2)));
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.ALREADY_APPLIED,
          materialization.applySelected(firstDecision, first, scope).join());
    }
  }

  @Test
  void eventBackfillCheckpointRequiresContiguousSelectedProgress() {
    var records = new MemorySystemRecordStore();
    TransactionId legacyTransaction = TransactionId.create();
    ManifestRoot legacyRoot = ManifestRoot.create(legacyTransaction, 1, 1, 10, 0, 0, Optional.empty());
    CommitDecision legacyDecision = new CommitDecision(legacyTransaction, InvocationId.create(), 2,
        10, 10, legacyRoot.systemIdentity(), legacyRoot.digest(), false);
    var control = new BackfillControl(4);
    var materialization = materializationWithBackfill(records, control, legacyRoot, legacyDecision);
    var initial = new EventIndexBackfillCheckpoint(1, 5, 2, 4, 2, 10, 10, 11, 11, ByteKey.copyOf(new byte[16]));
    TransactionId firstTransaction = TransactionId.create();
    var first = eventCheckpointRecord(firstTransaction, initial);
    try (RequestScope scope = scope()) {
      var skippedInitial = eventCheckpointRecord(TransactionId.create(),
          new EventIndexBackfillCheckpoint(1, 5, 2, 4, 3, 10, 10, 11, 11, ByteKey.copyOf(new byte[16])));
      assertThrows(CompletionException.class, () -> materialization.preflight(skippedInitial, scope).join());
      materialization.preflight(first, scope).join();
      control.sequence = 5;
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.APPLIED,
          materialization.applySelected(decision(firstTransaction, 5), first, scope).join());

      var next = new EventIndexBackfillCheckpoint(1, 6, 2, 4, 3, 10, 10, 11, 11, ByteKey.copyOf(new byte[16]));
      TransactionId secondTransaction = TransactionId.create();
      var second = eventCheckpointRecord(secondTransaction, next);
      materialization.preflight(second, scope).join();
      control.sequence = 6;
      records.failNextCreateAfterApply = true;
      assertThrows(CompletionException.class,
          () -> materialization.applySelected(decision(secondTransaction, 6), second, scope).join());
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.ALREADY_APPLIED,
          materialization.applySelected(decision(secondTransaction, 6), second, scope).join());

      var skipped = eventCheckpointRecord(TransactionId.create(),
          new EventIndexBackfillCheckpoint(1, 7, 2, 4, 5, 10, 11, 11, 11, ByteKey.copyOf(new byte[16])));
      assertThrows(CompletionException.class, () -> materialization.preflight(skipped, scope).join());
      var changedWindow = eventCheckpointRecord(TransactionId.create(),
          new EventIndexBackfillCheckpoint(1, 7, 1, 4, 4, 10, 10, 11, 11, ByteKey.copyOf(new byte[16])));
      assertThrows(CompletionException.class, () -> materialization.preflight(changedWindow, scope).join());
      assertThrows(CompletionException.class,
          () -> materialization.applySelected(decision(TransactionId.create(), 6), second, scope).join());
    }
  }

  @Test
  void preflightRejectsStateWithDifferentIdentityOrSequence() {
    var records = new MemorySystemRecordStore();
    TransactionId transactionId = TransactionId.create();
    PreparedAuxiliaryRecord record = stateRecord(transactionId, 0, -11, 1, new byte[] {1});
    try (RequestScope scope = scope()) {
      var wrongId = new SystemRecordAuxiliaryMaterializationStore(records,
          ignored -> LeaseState.grant(new LeaseIdentity(-12, 1), 1, 1, 1));
      var wrongSequence = new SystemRecordAuxiliaryMaterializationStore(records,
          ignored -> LeaseState.grant(new LeaseIdentity(-11, 1), 1, 1, 2));
      var corrupt = new SystemRecordAuxiliaryMaterializationStore(records, ignored -> {
        throw new IllegalArgumentException("invalid payload");
      });
      assertThrows(CompletionException.class, () -> wrongId.preflight(record, scope).join());
      assertThrows(CompletionException.class, () -> wrongSequence.preflight(record, scope).join());
      assertThrows(CompletionException.class, () -> corrupt.preflight(record, scope).join());
    }
  }

  @Test
  void leaseBindingVersionsAreValidatedAndAppliedIdempotently() {
    var records = new MemorySystemRecordStore();
    ByteKey key = ByteKey.copyOf(new byte[] {'k'});
    LeaseBindingVersion binding = new LeaseBindingVersion(
        new LeaseIdentity(-11, 1), key, true, 1, 1, 1);
    var materialization = new SystemRecordAuxiliaryMaterializationStore(records,
        payload -> LeaseState.grant(new LeaseIdentity(-11, 1), 1, 1, 1), ignored -> binding);
    TransactionId transactionId = TransactionId.create();
    PreparedAuxiliaryRecord record = PreparedAuxiliaryRecord.create(transactionId, 1, 0, 0,
        SystemRecordType.LEASE_BINDING, binding.recordIdentity().encode(),
        ByteKey.copyOf(new byte[] {1}));
    CommitDecision decision = decision(transactionId, 1);

    try (RequestScope scope = scope()) {
      materialization.preflight(record, scope).join();
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.APPLIED,
          materialization.applySelected(decision, record, scope).join());
      assertEquals(AuxiliaryMaterializationStore.ApplyResult.ALREADY_APPLIED,
          materialization.applySelected(decision, record, scope).join());

      var missingDecoder = materialization(records);
      assertThrows(CompletionException.class, () -> missingDecoder.preflight(record, scope).join());

      LeaseBindingVersion mismatchedBinding = new LeaseBindingVersion(
          new LeaseIdentity(-11, 1), ByteKey.copyOf(new byte[] {'x'}), true, 1, 1, 1);
      var mismatchedDecoder = new SystemRecordAuxiliaryMaterializationStore(records,
          payload -> LeaseState.grant(new LeaseIdentity(-11, 1), 1, 1, 1),
          ignored -> mismatchedBinding);
      assertThrows(CompletionException.class,
          () -> mismatchedDecoder.preflight(record, scope).join());
    }
  }

  private static SystemRecordAuxiliaryMaterializationStore materialization(
      MemorySystemRecordStore records) {
    return new SystemRecordAuxiliaryMaterializationStore(records,
        payload -> LeaseState.grant(new LeaseIdentity(-11, 1), 1, payload.bytes()[0], 1));
  }

  private static SystemRecordAuxiliaryMaterializationStore materializationWithBackfill(
      MemorySystemRecordStore records, CommitControlStore control, ManifestRoot root, CommitDecision decision) {
    CommitDecision previous = new CommitDecision(TransactionId.create(), InvocationId.create(), 1,
        10, 10, root.systemIdentity(), root.digest(), false);
    CommitDecision upper = new CommitDecision(TransactionId.create(), InvocationId.create(), 4,
        10, 11, root.systemIdentity(), root.digest(), true);
    CommitDecisionRepository decisions = new CommitDecisionRepository() {
      @Override public CompletableFuture<Optional<CommitDecision>> read(long sequence, RequestScope scope) {
        return CompletableFuture.completedFuture(sequence == decision.sequence() ? Optional.of(decision)
            : sequence == previous.sequence() ? Optional.of(previous)
            : sequence == upper.sequence() ? Optional.of(upper) : Optional.empty());
      }
      @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
          CommitDecision value, RequestScope scope) { throw new UnsupportedOperationException(); }
    };
    var manifests = (ManifestRepository) java.lang.reflect.Proxy.newProxyInstance(
        ManifestRepository.class.getClassLoader(), new Class<?>[] {ManifestRepository.class},
        (proxy, method, arguments) -> {
          if (method.getName().equals("readRoot")) {
            return CompletableFuture.completedFuture(arguments[0].equals(root.systemIdentity())
                ? Optional.of(root) : Optional.empty());
          }
          throw new UnsupportedOperationException(method.getName());
        });
    EventRevisionIndexRepository indexes = new EventRevisionIndexRepository() {
      @Override public CompletableFuture<Optional<EventRevisionIndex>> read(long revision, RequestScope scope) {
        throw new AssertionError("metadata-only history must not read an index");
      }
      @Override public CompletableFuture<SystemRecordStore.CreateResult> createIfAbsent(
          EventRevisionIndex value, RequestScope scope) {
        throw new AssertionError("metadata-only history must not write an index");
      }
    };
    var backfill = new EventIndexBackfillMaterializer(control, decisions, new ManifestCatalog(manifests), indexes);
    return new SystemRecordAuxiliaryMaterializationStore(records,
        payload -> LeaseState.grant(new LeaseIdentity(-11, 1), 1, payload.bytes()[0], 1), null, backfill);
  }

  private static final class BackfillControl implements CommitControlStore {
    private long sequence;
    private BackfillControl(long sequence) { this.sequence = sequence; }
    @Override public CompletableFuture<Optional<ControlSnapshot>> read(RequestScope scope) {
      var state = CommitState.restore(CommitState.EVENT_INDEX_FORMAT_VERSION, ByteKey.copyOf(new byte[32]),
          Optional.of("owner"), 1, 100, 1, sequence, 11, sequence, 11, Optional.empty(), 11);
      return CompletableFuture.completedFuture(Optional.of(new ControlSnapshot(state, new byte[] {1})));
    }
    @Override public CompletableFuture<Boolean> initializeIfAbsent(CommitState state, RequestScope scope) {
      throw new UnsupportedOperationException();
    }
    @Override public CompletableFuture<Boolean> compareAndSet(ControlSnapshot previous,
        CommitState replacement, RequestScope scope) { throw new UnsupportedOperationException(); }
  }

  private static PreparedAuxiliaryRecord stateRecord(TransactionId transactionId,
      long baseSequence, long leaseId, long sequence, byte[] payload) {
    return PreparedAuxiliaryRecord.create(transactionId, 1, baseSequence, 0,
        SystemRecordType.LEASE_STATE, LeaseRecordIdentity.stateVersion(leaseId, sequence),
        ByteKey.copyOf(payload));
  }

  private static PreparedAuxiliaryRecord pointerRecord(TransactionId transactionId,
      long baseSequence, long leaseId, long sequence) {
    return PreparedAuxiliaryRecord.create(transactionId, 1, baseSequence, 0,
        SystemRecordType.LEASE_ENUMERATION, LeaseRecordIdentity.enumeration(leaseId),
        new LeaseEnumerationPointer(sequence).encode());
  }

  private static PreparedAuxiliaryRecord checkpointRecord(TransactionId transactionId,
      long baseSequence, long sequence, LeaseExpiryCheckpoint.Position position) {
    LeaseExpiryCheckpoint checkpoint = new LeaseExpiryCheckpoint(1, sequence, 4,
        baseSequence, Math.max(1_000, position.windowStopExclusive()), position);
    return PreparedAuxiliaryRecord.create(transactionId, 1, baseSequence, 0,
        SystemRecordType.LEASE_EXPIRY_CHECKPOINT,
        LeaseExpiryCheckpoint.versionIdentity(sequence), checkpoint.encode());
  }

  private static PreparedAuxiliaryRecord eventCheckpointRecord(TransactionId transactionId,
      EventIndexBackfillCheckpoint checkpoint) {
    return PreparedAuxiliaryRecord.create(transactionId, checkpoint.ownerEpoch(), checkpoint.sequence() - 1, 0,
        SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT,
        EventIndexBackfillCheckpoint.versionIdentity(checkpoint.sequence()), checkpoint.encode());
  }

  private static CommitDecision decision(TransactionId transactionId, long sequence) {
    return new CommitDecision(transactionId, InvocationId.create(), sequence, 1, 1,
        ByteKey.copyOf(new byte[] {1}), ByteKey.copyOf(new byte[32]), false);
  }

  private static RequestScope scope() {
    return RequestScope.withTimeout(Duration.ofMinutes(1));
  }

  private static final class MemorySystemRecordStore implements SystemRecordStore {
    private final Map<Key, ByteKey> rows = new HashMap<>();
    private boolean failNextCasAfterApply;
    private boolean failNextCreateAfterApply;

    @Override
    public CompletableFuture<Optional<ByteKey>> read(SystemRecordType type, ByteKey identity,
        RequestScope scope) {
      return CompletableFuture.completedFuture(Optional.ofNullable(rows.get(new Key(type, identity))));
    }

    @Override
    public int bucket(SystemRecordType type, ByteKey identity) {
      return 0;
    }

    @Override
    public CompletableFuture<CreateResult> createIfAbsent(SystemRecordType type, ByteKey identity,
        ByteKey value, RequestScope scope) {
      Key key = new Key(type, identity);
      ByteKey old = rows.putIfAbsent(key, value);
      if (old == null && failNextCreateAfterApply) {
        failNextCreateAfterApply = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(old == null ? CreateResult.CREATED
          : old.equals(value) ? CreateResult.ALREADY_PRESENT : CreateResult.CONFLICT);
    }

    @Override
    public CompletableFuture<Boolean> compareAndSet(SystemRecordType type, ByteKey identity,
        Optional<ByteKey> expected, ByteKey replacement, RequestScope scope) {
      Key key = new Key(type, identity);
      ByteKey current = rows.get(key);
      if (!Optional.ofNullable(current).equals(expected)) {
        return CompletableFuture.completedFuture(false);
      }
      rows.put(key, replacement);
      if (failNextCasAfterApply) {
        failNextCasAfterApply = false;
        return CompletableFuture.failedFuture(new BackendFailure(BackendFailure.Category.UNKNOWN));
      }
      return CompletableFuture.completedFuture(true);
    }

    @Override
    public CompletableFuture<SystemRecordPage> scanExpiryWindow(int bucket, long start, long stop,
        Optional<ByteKey> afterIdentity, int maximumEntries, long maximumBytes, RequestScope scope) {
      return CompletableFuture.completedFuture(new SystemRecordPage(List.of(), Optional.empty(), true, 0));
    }

    @Override
    public CompletableFuture<Optional<SystemRecordEntry>> latestAtOrBefore(SystemRecordType type,
        ByteKey routePrefix, long sequence, RequestScope scope) {
      if (type != SystemRecordType.LEASE_EXPIRY_CHECKPOINT
          && type != SystemRecordType.EVENT_INDEX_BACKFILL_CHECKPOINT) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException(type.name()));
      }
      return CompletableFuture.completedFuture(rows.entrySet().stream()
          .filter(entry -> entry.getKey().type() == type
              && entry.getKey().identity().length() >= routePrefix.length()
              && Arrays.equals(entry.getKey().identity().bytes(), 0, routePrefix.length(),
                  routePrefix.bytes(), 0, routePrefix.length()))
          .filter(entry -> checkpointSequence(type, entry.getKey().identity()) <= sequence)
          .max(java.util.Comparator.comparingLong(entry -> checkpointSequence(type, entry.getKey().identity())))
          .map(entry -> new SystemRecordEntry(entry.getKey().identity(), entry.getValue())));
    }

    private long checkpointSequence(SystemRecordType type, ByteKey identity) {
      return type == SystemRecordType.LEASE_EXPIRY_CHECKPOINT
          ? LeaseExpiryCheckpoint.sequence(identity) : EventIndexBackfillCheckpoint.sequence(identity);
    }

    private ByteKey value(SystemRecordType type, ByteKey identity) {
      return rows.get(new Key(type, identity));
    }

    private record Key(SystemRecordType type, ByteKey identity) {}
  }
}
