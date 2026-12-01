package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuxiliaryDirectory;
import io.etcdhbase.core.commit.AuxiliaryPage;
import io.etcdhbase.core.commit.AuxiliaryRecordReference;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.EventPage;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.GcCheckpointStore;
import io.etcdhbase.core.commit.ManifestCandidateReference;
import io.etcdhbase.core.commit.ManifestPage;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.OnlineGcCheckpointStore;
import io.etcdhbase.core.commit.PreparedAuxiliaryRecord;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.PreparedEvent;
import io.etcdhbase.core.commit.PreparedEventReference;
import io.etcdhbase.core.commit.ResultDirectory;
import io.etcdhbase.core.commit.ResultIdentity;
import io.etcdhbase.core.commit.ResultPage;
import io.etcdhbase.core.commit.ResultPageReference;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.lease.LeaseBindingIdentity;
import io.etcdhbase.core.lease.LeaseBindingVersion;
import io.etcdhbase.core.lease.LeaseIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.codec.CommitDecisionMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.codec.ManifestMessages;
import io.etcdhbase.hbase.codec.ResultMessages;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;

/**
 * The closure must be conservative: a manifest that a surviving decision still references is
 * examined but never retired, and only an unreferenced manifest is actually collected.
 */
class HBaseSystemRecordClosureIT {
  private static final byte[] FAMILY = {'s'};
  private static final int SALT_BUCKETS = 1;
  private static final int PREPARATION_CANDIDATES = 20;
  private static final HashSaltStrategy SALT = new HashSaltStrategy(
      new io.etcdhbase.spi.salt.SaltProfile(HashSaltStrategy.STRATEGY_ID, 1, SALT_BUCKETS, 2));
  private static final String RECORD_CATEGORIES = String.join(",",
      "CONTROL", "INVOCATION", "CANDIDATE", "MANIFEST", "DECISION", "SNAPSHOT_PIN",
      "RESULT", "TABLE_GROUP_IDENTITY", "WORKSET", "LEASE_STATE", "LEASE_ENUMERATION",
      "EXPIRY_CANDIDATE", "AUXILIARY", "LEASE_RESULT", "LEASE_BINDING",
      "LEASE_EXPIRY_CHECKPOINT");
  private static final ByteKey AUTHORIZATION_DIGEST = ByteKey.copyOf(new byte[32]);

  private record UnselectedPreparation(HBaseSystemRecordStore records,
      SystemRecordRetirement.Permit permit, OnlineGcCheckpointStore checkpoints,
      GcCheckpoint start, ByteKey invocationIdentity, InvocationId invocationId,
      TransactionId transactionId, long epoch, List<PreparedCandidate> candidates) {}

  private record LegacyInvocationFixture(HBaseSystemRecordStore records,
      SystemRecordRetirement.Permit permit, HBaseSystemRecordClosure closure,
      ByteKey invocationIdentity, ManifestRoot root, PreparedCandidate missingCandidate) {}

  private record OnlineResultClosureFixture(HBaseSystemRecordStore records,
      SystemRecordRetirement.Permit permit, HBaseSystemRecordClosure closure,
      InvocationBinding invocation, ByteKey invocationIdentity, ByteKey decisionIdentity,
      ManifestRoot root, ResultDirectory resultDirectory, List<ResultPage> resultPages,
      int resultBucket) {}

  @Test
  void unselectedSealedGraphResumesAndRetainsMissingChildren() throws Exception {
    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      var preparation = prepareUnselectedPreparation(environment, scope);
      persistInitialPreparationProof(preparation, scope);
      assertMissingChildRemainsPending(preparation, scope);
      restoreMissingCandidate(preparation, scope);
      drainPreparationAndAssertRetirement(preparation, scope);
      assertRetiredInvocationCannotReplay(preparation, scope);
    }
  }

  private static UnselectedPreparation prepareUnselectedPreparation(
      M1TestEnvironment environment, RequestScope scope) throws Exception {
    var table = createSystemTable(environment);
    var store = HBaseSystemRecordStore.open(environment.factory(), environment.identity(), table, scope).join();
    var competing = new java.util.concurrent.atomic.AtomicReference<CommitDecision>();
    var authority = SystemRecordGcTestFixture.prepare(store, scope, decision -> {
      if (decision.sequence() == 1) competing.set(decision);
    });
    var permit = authority.authorize(scope);
    new HBaseCommitDecisionRepository(store).createIfAbsent(competing.get(), scope).join();

    var transaction = TransactionId.create();
    var invocationId = InvocationId.create();
    long epoch = authority.owner().epoch();
    var candidates = new java.util.ArrayList<PreparedCandidate>();
    for (int index = 1; index <= PREPARATION_CANDIDATES; index++) {
      var record = StoredRecord.live(ByteKey.copyOf(new byte[] {(byte) index}),
          new StorageMetadata(2, 2, 1, 0, StorageMetadata.State.LIVE, 1), new byte[] {1});
      candidates.add(new PreparedCandidate(transaction, epoch, 0, 1, record));
    }
    var leaf = ManifestPage.create(transaction, 0, candidates.stream()
        .map(candidate -> ManifestCandidateReference.from(candidate,
            store.bucket(SystemRecordType.CANDIDATE, candidate.systemIdentity()))).toList());
    var root = ManifestRoot.create(transaction, epoch, 0, 1, candidates.size(), candidates.size(),
        Optional.of(leaf.reference()));
    var binding = InvocationBinding.begin(invocationId, AUTHORIZATION_DIGEST, AUTHORIZATION_DIGEST,
        transaction, epoch, 0, 1).seal(root.systemIdentity());
    var invocationIdentity = ByteKey.copyOf(invocationId.bytes());
    create(store, SystemRecordType.INVOCATION, invocationIdentity, InvocationMessages.encode(binding), scope);
    create(store, SystemRecordType.MANIFEST, root.systemIdentity(), root, scope);
    create(store, SystemRecordType.MANIFEST, leaf.systemIdentity(), ManifestMessages.encode(leaf), scope);
    for (var candidate : candidates.subList(0, candidates.size() - 1)) {
      create(store, SystemRecordType.CANDIDATE, candidate.systemIdentity(), ManifestMessages.encode(candidate), scope);
    }
    SystemRecordGcTestFixture.prepareExpiredResultWindow(store, invocationIdentity, permit, scope);

    var domain = SystemRecordClosure.Domain.INVOCATION;
    int bucket = store.bucket(SystemRecordType.INVOCATION, invocationIdentity);
    var checkpoints = new OnlineGcCheckpointStore(store);
    var start = GcCheckpoint.start(table.tableGroupId(), domain, epoch, bucket, 1, permit);
    return new UnselectedPreparation(store, permit, checkpoints, start, invocationIdentity,
        invocationId, transaction, epoch, List.copyOf(candidates));
  }

  private static void persistInitialPreparationProof(UnselectedPreparation preparation, RequestScope scope) {
    var start = preparation.start();
    var held = (GcCheckpointStore.Held) preparation.checkpoints().claim(start, scope).join();
    var closure = new HBaseSystemRecordClosure(preparation.records(),
        SystemRecordGcTestFixture.resultWindowRetention());
    var fence = closure.fence(start.domain(), start.bucket(), Optional.empty(), 64,
        preparation.permit(), scope).join();
    assertTrue(preparation.checkpoints().advance(held, fence, scope).join());

    held = (GcCheckpointStore.Held) preparation.checkpoints().claim(start, scope).join();
    var first = closure.collectOnline(start.domain(), start.bucket(),
        held.checkpoint().position().afterIdentity(), held.checkpoint().proof(), 64,
        preparation.permit(), scope).join();
    assertTrue(first.proof().isPresent());
    assertTrue(preparation.checkpoints().advance(held, first, scope).join());
    var protectedCandidates = closure.collect(SystemRecordClosure.Domain.CANDIDATE, 0,
        Optional.empty(), 64, preparation.permit(), scope).join();
    assertEquals(0, protectedCandidates.retired());
  }

  private static void assertMissingChildRemainsPending(UnselectedPreparation preparation, RequestScope scope) {
    var closure = new HBaseSystemRecordClosure(preparation.records(),
        SystemRecordGcTestFixture.resultWindowRetention());
    SystemRecordClosure.Page missing = null;
    GcCheckpointStore.Held held = null;
    for (int attempts = 0; attempts < 5; attempts++) {
      held = (GcCheckpointStore.Held) preparation.checkpoints().claim(preparation.start(), scope).join();
      var checkpoint = held.checkpoint();
      missing = closure.collectOnline(preparation.start().domain(), preparation.start().bucket(),
          checkpoint.position().afterIdentity(), checkpoint.proof(), 64, preparation.permit(), scope).join();
      if (missing.pending() > 0) break;
      assertTrue(missing.proof().isPresent(), "missing child must remain under a resumable proof");
      assertTrue(preparation.checkpoints().advance(held, missing, scope).join());
    }
    assertTrue(missing != null);
    assertTrue(missing.pending() > 0);
    assertTrue(preparation.records().read(SystemRecordType.INVOCATION,
        preparation.invocationIdentity(), scope).join().isPresent());
    assertTrue(preparation.checkpoints().advance(held, missing, scope).join());
  }

  private static void restoreMissingCandidate(UnselectedPreparation preparation, RequestScope scope) {
    var missing = preparation.candidates().getLast();
    create(preparation.records(), SystemRecordType.CANDIDATE, missing.systemIdentity(),
        ManifestMessages.encode(missing), scope);
  }

  private static void drainPreparationAndAssertRetirement(
      UnselectedPreparation preparation, RequestScope scope) {
    var closure = new HBaseSystemRecordClosure(preparation.records(),
        SystemRecordGcTestFixture.resultWindowRetention());
    for (int attempts = 0; attempts < 5 && preparation.records().read(SystemRecordType.INVOCATION,
        preparation.invocationIdentity(), scope).join().isPresent(); attempts++) {
      var held = (GcCheckpointStore.Held) preparation.checkpoints().claim(preparation.start(), scope).join();
      var checkpoint = held.checkpoint();
      var page = closure.collectOnline(preparation.start().domain(), preparation.start().bucket(),
          checkpoint.position().afterIdentity(), checkpoint.proof(), 64, preparation.permit(), scope).join();
      assertTrue(preparation.checkpoints().advance(held, page, scope).join());
    }
    assertTrue(preparation.records().read(SystemRecordType.INVOCATION,
        preparation.invocationIdentity(), scope).join().isEmpty());
    assertTrue(preparation.records().readTombstone(SystemRecordType.INVOCATION,
        preparation.invocationIdentity(), scope).join().isPresent());
    assertTrue(preparation.records().readInvocationClosureEvidence(
        preparation.invocationIdentity(), scope).join().isEmpty());
  }

  private static void assertRetiredInvocationCannotReplay(UnselectedPreparation preparation, RequestScope scope) {
    var replay = InvocationBinding.begin(preparation.invocationId(), AUTHORIZATION_DIGEST,
        AUTHORIZATION_DIGEST, preparation.transactionId(), preparation.epoch(), 0, 1);
    assertThrows(CompletionException.class, () -> new io.etcdhbase.core.commit.InvocationService(
        new HBaseInvocationRepository(preparation.records())).bindOrJoin(replay, scope).join());
  }

  @Test
  void closedLegacyInvocationReprovesItsPreparationBeforeRetirement() throws Exception {
    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      var fixture = createClosedLegacyInvocationFixture(environment, scope);
      assertMissingLegacyCandidateKeepsInvocationAndRoot(fixture, scope);
      restoreMissingLegacyCandidate(fixture, scope);
      assertRecoveredLegacyInvocationRetires(fixture, scope);
    }
  }

  private static LegacyInvocationFixture createClosedLegacyInvocationFixture(
      M1TestEnvironment environment, RequestScope scope) throws Exception {
    var store = HBaseSystemRecordStore.open(environment.factory(), environment.identity(),
        createSystemTable(environment), scope).join();
    var competing = new java.util.concurrent.atomic.AtomicReference<CommitDecision>();
    var authority = SystemRecordGcTestFixture.prepare(store, scope, decision -> {
      if (decision.sequence() == 1) competing.set(decision);
    });
    var permit = authority.authorize(scope);
    new HBaseCommitDecisionRepository(store).createIfAbsent(competing.get(), scope).join();

    long epoch = authority.owner().epoch();
    var transaction = TransactionId.create();
    var invocationId = InvocationId.create();
    var candidate = new PreparedCandidate(transaction, epoch, 0, 1,
        StoredRecord.live(ByteKey.copyOf(new byte[] {1}),
            new StorageMetadata(2, 2, 1, 0, StorageMetadata.State.LIVE, 1), new byte[] {1}));
    var leaf = ManifestPage.create(transaction, 0, List.of(ManifestCandidateReference.from(candidate,
        store.bucket(SystemRecordType.CANDIDATE, candidate.systemIdentity()))));
    var root = ManifestRoot.create(transaction, epoch, 0, 1, 1, 1, Optional.of(leaf.reference()));
    var sealed = InvocationBinding.begin(invocationId, AUTHORIZATION_DIGEST, AUTHORIZATION_DIGEST,
        transaction, epoch, 0, 1).seal(root.systemIdentity());
    var outcome = new io.etcdhbase.core.commit.CommitOutcomeResolver(store.controlStore(),
        new HBaseCommitDecisionRepository(store)).resolve(sealed, scope).join();
    assertEquals(io.etcdhbase.core.commit.CommitOutcomeResolver.State.NOT_SELECTED, outcome.state());
    var closed = sealed.notSelected(outcome.notSelectedProof().orElseThrow()).closeQueryWindow();
    ByteKey invocationIdentity = ByteKey.copyOf(invocationId.bytes());
    create(store, SystemRecordType.INVOCATION, invocationIdentity, InvocationMessages.encode(closed), scope);
    create(store, SystemRecordType.MANIFEST, root.systemIdentity(), root, scope);
    create(store, SystemRecordType.MANIFEST, leaf.systemIdentity(), ManifestMessages.encode(leaf), scope);
    SystemRecordGcTestFixture.prepareExpiredResultWindow(store, invocationIdentity, permit, scope);

    var closure = new HBaseSystemRecordClosure(store, SystemRecordGcTestFixture.resultWindowRetention());
    return new LegacyInvocationFixture(store, permit, closure, invocationIdentity, root, candidate);
  }

  private static void assertMissingLegacyCandidateKeepsInvocationAndRoot(
      LegacyInvocationFixture fixture, RequestScope scope) {
    int invocationBucket = fixture.records().bucket(SystemRecordType.INVOCATION, fixture.invocationIdentity());
    var incomplete = fixture.closure().collectOnline(SystemRecordClosure.Domain.INVOCATION, invocationBucket,
        Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertTrue(incomplete.pending() > 0, "a missing prepared candidate must keep the legacy fence");
    assertTrue(fixture.records().read(SystemRecordType.INVOCATION, fixture.invocationIdentity(), scope)
        .join().isPresent());
    assertTrue(fixture.records().readInvocationClosureEvidence(fixture.invocationIdentity(), scope)
        .join().isEmpty());

    int rootBucket = fixture.records().bucket(SystemRecordType.MANIFEST, fixture.root().systemIdentity());
    fixture.closure().fence(SystemRecordClosure.Domain.MANIFEST, rootBucket, Optional.empty(),
        64, fixture.permit(), scope).join();
    var blockedRoot = fixture.closure().collectOnline(SystemRecordClosure.Domain.MANIFEST, rootBucket,
        Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertEquals(0, blockedRoot.retired(), "an unproven legacy preparation still protects its root");
    assertTrue(fixture.records().read(SystemRecordType.MANIFEST, fixture.root().systemIdentity(), scope)
        .join().isPresent());
  }

  private static void restoreMissingLegacyCandidate(LegacyInvocationFixture fixture, RequestScope scope) {
    var candidate = fixture.missingCandidate();
    create(fixture.records(), SystemRecordType.CANDIDATE, candidate.systemIdentity(),
        ManifestMessages.encode(candidate), scope);
  }

  private static void assertRecoveredLegacyInvocationRetires(
      LegacyInvocationFixture fixture, RequestScope scope) {
    int bucket = fixture.records().bucket(SystemRecordType.INVOCATION, fixture.invocationIdentity());
    var recovered = fixture.closure().collectOnline(SystemRecordClosure.Domain.INVOCATION, bucket,
        Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertEquals(1, recovered.retired(), "a complete legacy preparation can install its receipt and retire");
    assertTrue(fixture.records().read(SystemRecordType.INVOCATION, fixture.invocationIdentity(), scope)
        .join().isEmpty());
    assertTrue(fixture.records().readTombstone(SystemRecordType.INVOCATION, fixture.invocationIdentity(), scope)
        .join().isPresent());
  }

  @Test
  void auxiliaryClosureReleasesOldLeaseVersionsWhileKeepingSequenceBaselines() throws Exception {
    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      var store = HBaseSystemRecordStore.open(environment.factory(), environment.identity(),
          createSystemTable(environment), scope).join();
      var issued = SystemRecordGcTestFixture.authorize(store, scope);
      var permit = issued.restrictTo(issued.safeRevision(), 10);
      createLeaseHistory(store, scope);
      var graph = createAuxiliaryLeaseGraph(store, scope);
      var closure = new HBaseSystemRecordClosure(store);
      for (var domain : List.of(SystemRecordClosure.Domain.LEASE_STATE, SystemRecordClosure.Domain.LEASE_BINDING)) {
        var protectedPage = closure.collect(domain, 0, Optional.empty(), 16, permit, scope).join();
        assertEquals(1, protectedPage.pending());
        assertEquals(0, protectedPage.retired());
      }
      assertEquals(4, closure.collect(SystemRecordClosure.Domain.AUXILIARY, 0,
          Optional.empty(), 16, permit, scope).join().pending());
      assertEquals(1, closure.collect(SystemRecordClosure.Domain.MANIFEST, 0,
          Optional.empty(), 16, permit, scope).join().retired());
      for (int sweep = 0; sweep < 4; sweep++) closure.collect(SystemRecordClosure.Domain.AUXILIARY,
          0, Optional.empty(), 16, permit, scope).join();
      for (var identity : graph) assertTrue(store.read(SystemRecordType.AUXILIARY,
          identity, scope).join().isEmpty());
      for (var domain : List.of(SystemRecordClosure.Domain.LEASE_STATE, SystemRecordClosure.Domain.LEASE_BINDING)) {
        var collected = closure.collect(domain, 0, Optional.empty(), 16, permit, scope).join();
        assertEquals(1, collected.retired());
        assertEquals(0, collected.pending());
        ByteKey route = domain == SystemRecordClosure.Domain.LEASE_STATE
            ? LeaseRecordIdentity.routePrefix(8)
            : LeaseBindingIdentity.keyRoutePrefix(8, 1, ByteKey.copyOf(new byte[] {8}));
        assertEquals(5, LeaseHistoryGcVersion.decode(domain.recordType(),
            store.latestAtOrBefore(domain.recordType(), route, 10, scope).join().orElseThrow()).sequence());
        assertEquals(12, LeaseHistoryGcVersion.decode(domain.recordType(),
            store.latestAtOrBefore(domain.recordType(), route, 12, scope).join().orElseThrow()).sequence());
      }
    }
  }

  private static void createLeaseHistory(HBaseSystemRecordStore store, RequestScope scope) {
    var lease = new LeaseIdentity(8, 1);
    var key = ByteKey.copyOf(new byte[] {8});
    var oldState = LeaseState.grant(lease, 60, 60_000, 2);
    for (long sequence : new long[] {2, 5, 12}) {
      var state = sequence == 2 ? oldState : oldState.renew(60_000 + sequence, sequence);
      var binding = new LeaseBindingVersion(lease, key, sequence == 2, sequence, 1, 1);
      create(store, SystemRecordType.LEASE_STATE,
          LeaseRecordIdentity.stateVersion(8, sequence),
          LeaseStateMessages.encode(state).bytes(), scope);
      create(store, SystemRecordType.LEASE_BINDING,
          new LeaseBindingIdentity(8, 1, key, sequence).encode(),
          LeaseBindingMessages.encode(binding).bytes(), scope);
    }
  }

  private static List<ByteKey> createAuxiliaryLeaseGraph(HBaseSystemRecordStore store, RequestScope scope) {
    var lease = new LeaseIdentity(8, 1);
    var key = ByteKey.copyOf(new byte[] {8});
    var oldState = LeaseState.grant(lease, 60, 60_000, 2);
    var oldBinding = new LeaseBindingVersion(lease, key, true, 2, 1, 1);
    var transaction = TransactionId.create();
    var stateRecord = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
        SystemRecordType.LEASE_STATE, LeaseRecordIdentity.stateVersion(8, 2),
        LeaseStateMessages.encode(oldState));
    var bindingRecord = PreparedAuxiliaryRecord.create(transaction, 1, 1, 1,
        SystemRecordType.LEASE_BINDING,
        new LeaseBindingIdentity(8, 1, key, 2).encode(),
        LeaseBindingMessages.encode(oldBinding));
    var prepared = List.of(stateRecord, bindingRecord);
    var page = AuxiliaryPage.create(transaction, 0, prepared.stream()
        .map(record -> new AuxiliaryRecordReference(record.ordinal(),
            record.systemIdentity(), record.digest(), record.encodedBytes())).toList());
    var directory = AuxiliaryDirectory.create(transaction, List.of(page.reference()));
    var root = ManifestRoot.createWithAuxiliary(transaction, 1, 1, 1, Optional.of(directory.reference()));
    for (var record : prepared) create(store, SystemRecordType.AUXILIARY, record.systemIdentity(),
        ManifestMessages.encode(record), scope);
    create(store, SystemRecordType.AUXILIARY, page.systemIdentity(), ManifestMessages.encode(page), scope);
    create(store, SystemRecordType.AUXILIARY, directory.systemIdentity(), ManifestMessages.encode(directory), scope);
    create(store, SystemRecordType.MANIFEST, root.systemIdentity(), root, scope);
    return List.of(stateRecord.systemIdentity(), bindingRecord.systemIdentity(),
        page.systemIdentity(), directory.systemIdentity());
  }

  @Test
  void keepsAReferencedManifestAndCollectsAnUnreferencedOne() throws Exception {
    try (M1TestEnvironment environment = M1TestEnvironment.start(1);
        RequestScope scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      SystemTableBinding binding = createSystemTable(environment);
      HBaseSystemRecordStore store = HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), binding, scope).join();
      var permit = SystemRecordGcTestFixture.authorize(store, scope);

      var referenced = manifest(1);
      var orphan = manifest(2);
      var referencedIdentity = referenced.systemIdentity();
      var orphanIdentity = orphan.systemIdentity();
      create(store, SystemRecordType.MANIFEST, referencedIdentity, referenced, scope);
      create(store, SystemRecordType.MANIFEST, orphanIdentity, orphan, scope);

      var decision = new CommitDecision(TransactionId.create(), InvocationId.create(), 1, 1, 2,
          referencedIdentity, ByteKey.copyOf(new byte[32]), true);
      create(store, SystemRecordType.DECISION, ByteKey.copyOf(ByteBuffer.allocate(Long.BYTES).putLong(decision.sequence()).array()),
          CommitDecisionMessages.encode(decision), scope);

      var closure = new HBaseSystemRecordClosure(store);
      var page = closure.collect(SystemRecordClosure.Domain.MANIFEST, 0, Optional.empty(), 16, permit,
          scope).join();

      assertEquals(2, page.examined(), "both manifests are examined");
      assertEquals(1, page.retired(), "only the unreferenced manifest is collected");
      assertEquals(1, page.pending(), "the surviving decision is an unfinished old-range obligation");
      assertTrue(store.read(SystemRecordType.MANIFEST, referencedIdentity, scope).join().isPresent(),
          "a still-referenced manifest must survive");
      assertTrue(store.read(SystemRecordType.MANIFEST, orphanIdentity, scope).join().isEmpty(),
          "the unreferenced manifest is actually retired");
      assertTrue(store.readTombstone(SystemRecordType.MANIFEST, orphanIdentity, scope)
          .join().isPresent(), "the retired manifest keeps its tombstone");
    }
  }

  @Test
  void corruptReferenceStopsPageWithoutRetirement() throws Exception {
    try (M1TestEnvironment environment = M1TestEnvironment.start(1);
        RequestScope scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      SystemTableBinding binding = createSystemTable(environment);
      HBaseSystemRecordStore store = HBaseSystemRecordStore.open(
          environment.factory(), environment.identity(), binding, scope).join();
      var permit = SystemRecordGcTestFixture.authorize(store, scope);

      var root = manifest(3);
      var target = root.systemIdentity();
      create(store, SystemRecordType.MANIFEST, target, root, scope);
      // A decision that cannot be decoded might be the reference; it must keep the manifest alive.
      create(store, SystemRecordType.DECISION, ByteKey.copyOf(new byte[] {6, 6}),
          new byte[] {9, 9, 9}, scope);

      var closure = new HBaseSystemRecordClosure(store);
      assertThrows(CompletionException.class, () -> closure.collect(SystemRecordClosure.Domain.MANIFEST, 0,
          Optional.empty(), 16, permit, scope).join(), "a corrupt proof must not publish a checkpoint");
      assertTrue(store.read(SystemRecordType.MANIFEST, target, scope).join().isPresent());
    }
  }

  @Test
  void manifestPagesAndRootsProtectRealCandidateEventAndResultRecords() throws Exception {
    try (var environment = M1TestEnvironment.start(1);
        var scope = RequestScope.withTimeout(Duration.ofMinutes(3))) {
      var store = HBaseSystemRecordStore.open(environment.factory(), environment.identity(),
          createSystemTable(environment), scope).join();
      var transaction = TransactionId.create();
      var record = StoredRecord.live(ByteKey.copyOf(new byte[] {7}),
          new StorageMetadata(2, 2, 1, 0, StorageMetadata.State.LIVE, 1), new byte[] {8});
      var candidate = new PreparedCandidate(transaction, 1, 0, 1, record);
      var candidates = ManifestPage.create(transaction, 0, List.of(ManifestCandidateReference.from(candidate,
          store.bucket(SystemRecordType.CANDIDATE, candidate.systemIdentity()))));
      var event = new PreparedEvent(transaction, 1, 0, 1, 0, PreparedEvent.Kind.PUT, record, Optional.empty());
      var events = EventPage.create(transaction, 0, List.of(PreparedEventReference.from(event)));
      var resultIdentity = new ResultIdentity(InvocationId.create(), transaction, AUTHORIZATION_DIGEST,
          AUTHORIZATION_DIGEST, 1, 0, 1);
      var resultPage = new ResultPage(resultIdentity, 0, new byte[] {1});
      var result = ResultDirectory.create(resultIdentity, List.of(ResultPageReference.from(resultPage)));
      var root = ManifestRoot.createWithResult(transaction, 1, 0, 1, 1, 1, Optional.of(candidates.reference()),
          1, events.eventBytes(), Optional.of(events.reference()), result.reference());
      create(store, SystemRecordType.CANDIDATE, candidate.systemIdentity(), ManifestMessages.encode(candidate), scope);
      create(store, SystemRecordType.EVENT, event.systemIdentity(), ManifestMessages.encode(event), scope);
      create(store, SystemRecordType.RESULT, result.systemIdentity(), ResultMessages.encode(result), scope);
      create(store, SystemRecordType.RESULT, resultPage.systemIdentity(), ResultMessages.encode(resultPage), scope);
      create(store, SystemRecordType.MANIFEST, candidates.systemIdentity(), ManifestMessages.encode(candidates), scope);
      create(store, SystemRecordType.MANIFEST, events.systemIdentity(), ManifestMessages.encode(events), scope);
      create(store, SystemRecordType.MANIFEST, root.systemIdentity(), root, scope);
      var closure = new HBaseSystemRecordClosure(store);
      var permit = SystemRecordGcTestFixture.authorize(store, scope);
      for (var domain : List.of(SystemRecordClosure.Domain.CANDIDATE, SystemRecordClosure.Domain.EVENT,
          SystemRecordClosure.Domain.RESULT)) {
        var page = closure.collect(domain, 0, Optional.empty(), 16, permit, scope).join();
        assertEquals(0, page.retired(), "durable references protect " + domain);
        assertTrue(page.examined() > 0);
        assertEquals(page.examined(), page.pending());
      }
    }
  }

  @Test
  void onlineClosureReclaimsLargeResultPagesAfterWindowAndKeepsInvocationFence() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(3));
        var environment = M1TestEnvironment.start(1)) {
      var fixture = createOnlineResultClosureFixture(environment, scope);
      assertOpenWindowRetainsLargeResultPages(fixture, scope);
      assertClosedInvocationClosureIsProvedBeforeRetirement(fixture, scope);
      retireDecisionAndManifestRoot(fixture, scope);
      assertLargeResultPayloadsAreReclaimedAndInvocationFenceRemains(fixture, scope);
    }
  }

  private static OnlineResultClosureFixture createOnlineResultClosureFixture(
      M1TestEnvironment environment, RequestScope scope) throws Exception {
    var binding = createSystemTable(environment);
    var records = HBaseSystemRecordStore.open(environment.factory(), environment.identity(), binding, scope).join();
    var authority = SystemRecordGcTestFixture.prepare(records, scope);
    long ownerEpoch = authority.owner().epoch();
    var invocationId = InvocationId.create();
    var transactionId = TransactionId.create();
    var resultIdentity = new ResultIdentity(invocationId, transactionId, AUTHORIZATION_DIGEST,
        AUTHORIZATION_DIGEST, ownerEpoch, 0, 1);
    var resultPages = new java.util.ArrayList<ResultPage>();
    for (int index = 0; index < 16; index++) {
      resultPages.add(new ResultPage(resultIdentity, index, new byte[ResultPage.MAX_PAYLOAD_BYTES]));
    }
    var resultDirectory = ResultDirectory.create(resultIdentity,
        resultPages.stream().map(ResultPageReference::from).toList());
    var root = ManifestRoot.createWithResult(transactionId, ownerEpoch, 0, 1, 0, 0,
        Optional.empty(), 0, 0, Optional.empty(), resultDirectory.reference());
    var invocation = InvocationBinding.begin(invocationId, AUTHORIZATION_DIGEST, AUTHORIZATION_DIGEST,
        transactionId, ownerEpoch, 0, 1).seal(root.systemIdentity()).selected(resultDirectory.reference().token());
    var decision = new CommitDecision(transactionId, invocationId, 1, 1, 1,
        root.systemIdentity(), root.digest(), false);
    ByteKey invocationIdentity = ByteKey.copyOf(invocationId.bytes());
    ByteKey decisionIdentity = ByteKey.copyOf(ByteBuffer.allocate(Long.BYTES).putLong(decision.sequence()).array());
    create(records, SystemRecordType.INVOCATION, invocationIdentity, InvocationMessages.encode(invocation), scope);
    create(records, SystemRecordType.DECISION, decisionIdentity, CommitDecisionMessages.encode(decision), scope);
    create(records, SystemRecordType.MANIFEST, root.systemIdentity(), root, scope);
    create(records, SystemRecordType.RESULT, resultDirectory.systemIdentity(),
        ResultMessages.encode(resultDirectory), scope);
    for (var page : resultPages) {
      create(records, SystemRecordType.RESULT, page.systemIdentity(), ResultMessages.encode(page), scope);
    }

    var permit = authority.authorize(scope);
    var closure = new HBaseSystemRecordClosure(records, SystemRecordGcTestFixture.resultWindowRetention());
    int resultBucket = records.bucket(SystemRecordType.RESULT, resultPages.getFirst().systemIdentity());
    return new OnlineResultClosureFixture(records, permit, closure, invocation, invocationIdentity,
        decisionIdentity, root, resultDirectory, List.copyOf(resultPages), resultBucket);
  }

  private static void assertOpenWindowRetainsLargeResultPages(
      OnlineResultClosureFixture fixture, RequestScope scope) {
    var openWindow = fixture.closure().collectOnline(SystemRecordClosure.Domain.RESULT, fixture.resultBucket(),
        Optional.empty(), Optional.empty(), 64, fixture.permit(), scope).join();
    assertEquals(0, openWindow.retired(), "open result queries must retain the payload pages");
    for (var page : fixture.resultPages()) {
      assertTrue(fixture.records().read(SystemRecordType.RESULT, page.systemIdentity(), scope)
          .join().isPresent());
    }
  }

  private static void assertClosedInvocationClosureIsProvedBeforeRetirement(
      OnlineResultClosureFixture fixture, RequestScope scope) {
    SystemRecordGcTestFixture.prepareExpiredResultWindow(
        fixture.records(), fixture.invocationIdentity(), fixture.permit(), scope);
    int invocationBucket = fixture.records().bucket(SystemRecordType.INVOCATION, fixture.invocationIdentity());
    var invocationPage = fixture.closure().collectOnline(SystemRecordClosure.Domain.INVOCATION,
        invocationBucket, Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertTrue(fixture.records().readInvocationClosureEvidence(fixture.invocationIdentity(), scope)
        .join().isEmpty());

    int rootBucket = fixture.records().bucket(SystemRecordType.MANIFEST, fixture.root().systemIdentity());
    fixture.closure().fence(SystemRecordClosure.Domain.MANIFEST, rootBucket, Optional.empty(),
        64, fixture.permit(), scope).join();
    var protectedRoot = fixture.closure().collectOnline(SystemRecordClosure.Domain.MANIFEST, rootBucket,
        Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertEquals(0, protectedRoot.retired(), "a selected closed invocation protects its graph until verified");
    assertTrue(fixture.records().read(SystemRecordType.MANIFEST, fixture.root().systemIdentity(), scope)
        .join().isPresent());

    for (int attempt = 0; attempt < fixture.resultPages().size() + 4
        && fixture.records().readInvocationClosureEvidence(fixture.invocationIdentity(), scope).join().isEmpty();
        attempt++) {
      invocationPage = fixture.closure().collectOnline(SystemRecordClosure.Domain.INVOCATION,
          invocationBucket, invocationPage.lastIdentity(), invocationPage.proof(), 16, fixture.permit(), scope).join();
      if (invocationPage.proof().isEmpty()
          && fixture.records().readInvocationClosureEvidence(fixture.invocationIdentity(), scope).join().isEmpty()) {
        invocationPage = fixture.closure().collectOnline(SystemRecordClosure.Domain.INVOCATION,
            invocationBucket, Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
      }
    }
    assertEquals(0, invocationPage.retired(), "a selected invocation keeps its minimum replay fence");
    assertTrue(fixture.records().readInvocationClosureEvidence(fixture.invocationIdentity(), scope).join().isPresent(),
        "a selected finalized invocation records a complete preparation graph before releasing its children");
    var retainedFence = new HBaseInvocationRepository(fixture.records()).read(
        fixture.invocation().invocationId(), scope).join().orElseThrow();
    assertEquals(InvocationBinding.State.WINDOW_CLOSED, retainedFence.state());
    assertEquals(fixture.invocation().requestDigest(), retainedFence.requestDigest());
    assertEquals(fixture.invocation().transactionId(), retainedFence.transactionId());
    assertTrue(retainedFence.resultReference().isEmpty());
  }

  private static void retireDecisionAndManifestRoot(OnlineResultClosureFixture fixture, RequestScope scope) {
    var decisionPage = fixture.closure().collectOnline(SystemRecordClosure.Domain.DECISION,
        fixture.records().bucket(SystemRecordType.DECISION, fixture.decisionIdentity()),
        Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertEquals(1, decisionPage.retired(), "the completed decision can retire after the window closes");
    int rootBucket = fixture.records().bucket(SystemRecordType.MANIFEST, fixture.root().systemIdentity());
    var manifestPage = fixture.closure().collectOnline(SystemRecordClosure.Domain.MANIFEST, rootBucket,
        Optional.empty(), Optional.empty(), 16, fixture.permit(), scope).join();
    assertEquals(1, manifestPage.retired(), "the now-unreferenced result root can retire");
  }

  private static void assertLargeResultPayloadsAreReclaimedAndInvocationFenceRemains(
      OnlineResultClosureFixture fixture, RequestScope scope) {
    int retiredResults = 0;
    for (int pass = 0; pass < 3; pass++) {
      retiredResults += fixture.closure().collectOnline(SystemRecordClosure.Domain.RESULT, fixture.resultBucket(),
          Optional.empty(), Optional.empty(), 64, fixture.permit(), scope).join().retired();
    }
    assertEquals(fixture.resultPages().size() + 1, retiredResults,
        "the directory and its large result payload pages are reclaimed after references drain");
    assertTrue(fixture.records().read(SystemRecordType.INVOCATION, fixture.invocationIdentity(), scope)
        .join().isPresent());
    assertTrue(fixture.records().read(SystemRecordType.DECISION, fixture.decisionIdentity(), scope)
        .join().isEmpty());
    assertTrue(fixture.records().read(SystemRecordType.MANIFEST, fixture.root().systemIdentity(), scope)
        .join().isEmpty());
    assertTrue(fixture.records().read(SystemRecordType.RESULT, fixture.resultDirectory().systemIdentity(), scope)
        .join().isEmpty());
    for (var page : fixture.resultPages()) {
      assertTrue(fixture.records().read(SystemRecordType.RESULT, page.systemIdentity(), scope).join().isEmpty());
      assertTrue(fixture.records().readTombstone(SystemRecordType.RESULT, page.systemIdentity(), scope)
          .join().isPresent());
    }
  }

  private static ManifestRoot manifest(long sequence) {
    return ManifestRoot.create(TransactionId.create(), 2, sequence, sequence + 1, 0, 0,
        Optional.empty());
  }

  private static void create(SystemRecordStore store, SystemRecordType type, ByteKey identity,
      ManifestRoot root, RequestScope scope) {
    create(store, type, identity, ManifestMessages.encode(root), scope);
  }

  private static void create(SystemRecordStore store, SystemRecordType type, ByteKey identity,
      byte[] value, RequestScope scope) {
    assertEquals(SystemRecordStore.CreateResult.CREATED,
        store.createIfAbsent(type, identity, ByteKey.copyOf(value), scope).join());
  }

  private static SystemTableBinding createSystemTable(M1TestEnvironment environment)
      throws Exception {
    String suffix = UUID.randomUUID().toString().replace("-", "");
    String group = "j52-closure-" + suffix;
    String saltProfileId = "j52-closure-salt-" + suffix;
    HashSaltStrategy salt = SALT;
    TableName table = TableName.valueOf("j52_closure_" + suffix);
    SystemTableBinding binding = new SystemTableBinding(table, FAMILY, group, saltProfileId, salt);
    var descriptor = TableDescriptorBuilder.newBuilder(table)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
            .setTimeToLive(HConstants.FOREVER).setMaxVersions(1).build())
        .setDurability(Durability.SYNC_WAL)
        .setValue("etcdhbase.m0.table-group-id", group)
        .setValue("etcdhbase.m0.salt-profile-id", saltProfileId)
        .setValue("etcdhbase.m0.salt-strategy-id", salt.profile().strategyId())
        .setValue("etcdhbase.m0.salt-encoding-version",
            Integer.toString(salt.profile().encodingVersion()))
        .setValue("etcdhbase.m0.salt-bucket-count", Integer.toString(salt.profile().bucketCount()))
        .setValue("etcdhbase.m0.salt-width-bytes", Integer.toString(salt.profile().saltWidthBytes()))
        .setValue("etcdhbase.m0.record-categories", RECORD_CATEGORIES)
        .setValue("etcdhbase.m4.auxiliary-format", "3")
        .build();
    environment.create(table, SystemRecordGcTestFixture.descriptor(binding, descriptor), salt.splitKeys().toArray(byte[][]::new));
    return binding;
  }
}
