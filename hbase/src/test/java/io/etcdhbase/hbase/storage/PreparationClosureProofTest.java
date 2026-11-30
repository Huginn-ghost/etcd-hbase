package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuxiliaryDirectory;
import io.etcdhbase.core.commit.AuxiliaryPage;
import io.etcdhbase.core.commit.AuxiliaryRecordReference;
import io.etcdhbase.core.commit.EventPage;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.ManifestCandidateReference;
import io.etcdhbase.core.commit.ManifestDirectoryPage;
import io.etcdhbase.core.commit.ManifestPage;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.PreparedAuxiliaryRecord;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.PreparedEvent;
import io.etcdhbase.core.commit.PreparedEventReference;
import io.etcdhbase.core.commit.ResultDirectory;
import io.etcdhbase.core.commit.ResultIdentity;
import io.etcdhbase.core.commit.ResultPage;
import io.etcdhbase.core.commit.ResultPageReference;
import io.etcdhbase.core.commit.RetirementTombstone;
import io.etcdhbase.core.commit.SystemRecordClosure.Proof;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.ManifestMessages;
import io.etcdhbase.hbase.codec.ResultMessages;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class PreparationClosureProofTest {
  private static final ByteKey DIGEST = ByteKey.copyOf(new byte[32]);

  @Test
  void verifiesEveryGraphKindAcrossRestartedBoundedPages() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var fixture = new Fixture(scope);
      var first = fixture.verify(Optional.empty());
      assertFalse(first.complete());
      var cursor = first.continuation().orElseThrow();
      assertEquals(1, cursor.revision());
      var second = fixture.verify(Optional.of(cursor));
      assertFalse(second.complete());
      assertEquals(2, second.continuation().orElseThrow().revision());
      PreparationClosureProof.Result result = second;
      int pages = 2;
      while (result.continuation().isPresent()) {
        result = fixture.verify(result.continuation());
        pages++;
        assertTrue(pages < 16, "proof must make bounded progress");
      }
      assertTrue(result.complete());
      ByteKey rootIdentity = fixture.binding.manifestRoot().orElseThrow();
      ByteKey rootValue = fixture.values.get(new Row(SystemRecordType.MANIFEST, rootIdentity));
      assertEquals(Optional.of(PreparationClosureProof.receipt(fixture.binding, rootValue)), result.receipt());
    }
  }

  @Test
  void persistedReceiptMustMatchTheLiveRootOrItsRetirementTombstone() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var fixture = new Fixture(scope);
      var retirement = mock(HBaseSystemRecordStore.class);
      ByteKey rootIdentity = fixture.binding.manifestRoot().orElseThrow();
      var rootRow = new Row(SystemRecordType.MANIFEST, rootIdentity);
      ByteKey rootValue = fixture.values.get(rootRow);
      ByteKey receipt = PreparationClosureProof.receipt(fixture.binding, rootValue);
      when(retirement.readTombstone(SystemRecordType.MANIFEST, rootIdentity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));

      assertTrue(PreparationClosureProof.receiptMatchesBinding(
          receipt, fixture.binding, fixture.records, retirement, scope).join());
      byte[] changedRootDigest = receipt.bytes();
      changedRootDigest[63] ^= 1;
      assertFalse(PreparationClosureProof.receiptMatchesBinding(ByteKey.copyOf(changedRootDigest),
          fixture.binding, fixture.records, retirement, scope).join());

      fixture.values.remove(rootRow);
      var tombstone = new RetirementTombstone(SystemRecordType.MANIFEST, rootIdentity,
          PreparationClosureProof.rootDigest(rootValue), 1, InvocationId.create(),
          SystemRecordRetirement.Reason.UNREFERENCED_CLOSURE, 1, 1);
      when(retirement.readTombstone(SystemRecordType.MANIFEST, rootIdentity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(tombstone)));
      assertTrue(PreparationClosureProof.receiptMatchesBinding(
          receipt, fixture.binding, fixture.records, retirement, scope).join());

      when(retirement.readTombstone(SystemRecordType.MANIFEST, rootIdentity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
      assertFalse(PreparationClosureProof.receiptMatchesBinding(
          receipt, fixture.binding, fixture.records, retirement, scope).join());
    }
  }

  @Test
  void missingDirectoryOrPayloadCannotProduceACompletenessReceipt() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var fixture = new Fixture(scope);
      for (var missing : fixture.requiredRows) {
        ByteKey value = fixture.values.remove(missing);
        Optional<Proof> cursor = Optional.empty();
        PreparationClosureProof.Result result;
        do {
          result = fixture.verify(cursor);
          cursor = result.continuation();
        } while (cursor.isPresent());
        assertFalse(result.complete(), "missing " + missing.type());
        fixture.values.put(missing, value);
      }
    }
  }

  @Test
  void checkpointCannotBeReusedForAChangedInvocationOrRoot() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var fixture = new Fixture(scope);
      var cursor = fixture.verify(Optional.empty()).continuation().orElseThrow();
      var changed = new SystemRecordEntry(fixture.entry.identity(), ByteKey.copyOf(new byte[] {1}));
      assertThrows(IllegalArgumentException.class, () -> new PreparationClosureProof(fixture.records)
          .verify(changed, fixture.binding, Optional.of(cursor), scope).join());
      var replacement = ManifestRoot.create(fixture.binding.transactionId(), 1, 0, 1, 0, 0, Optional.empty());
      fixture.put(SystemRecordType.MANIFEST, replacement.systemIdentity(), ManifestMessages.encode(replacement));
      assertThrows(CompletionException.class, () -> fixture.verify(Optional.of(cursor)));
    }
  }

  private record Row(SystemRecordType type, ByteKey identity) {}

  private static final class Fixture {
    final SystemRecordStore records = mock(SystemRecordStore.class);
    final Map<Row, ByteKey> values = new HashMap<>();
    final List<Row> requiredRows = new ArrayList<>();
    final InvocationBinding binding;
    final SystemRecordEntry entry;
    final RequestScope scope;

    Fixture(RequestScope scope) {
      this.scope = scope;
      when(records.read(any(), any(), eq(scope))).thenAnswer(call -> CompletableFuture.completedFuture(
          Optional.ofNullable(values.get(new Row(call.getArgument(0), call.getArgument(1))))));
      var transaction = TransactionId.create();
      var invocation = InvocationId.create();
      var candidates = new ArrayList<PreparedCandidate>();
      for (int i = 0; i < 5; i++) {
        var key = ByteKey.copyOf(new byte[] {(byte) (i + 1)});
        var record = StoredRecord.live(key,
            new StorageMetadata(2, 2, 1, 0, StorageMetadata.State.LIVE, 1), new byte[] {1});
        candidates.add(new PreparedCandidate(transaction, 1, 0, 1, record));
      }
      var left = ManifestPage.create(transaction, 0, candidates.subList(0, 3).stream()
          .map(candidate -> ManifestCandidateReference.from(candidate, 0)).toList());
      var right = ManifestPage.create(transaction, 1, candidates.subList(3, 5).stream()
          .map(candidate -> ManifestCandidateReference.from(candidate, 0)).toList());
      var directory = ManifestDirectoryPage.create(transaction, 0, 1, List.of(left.reference(), right.reference()));
      for (var candidate : candidates) add(SystemRecordType.CANDIDATE, candidate.systemIdentity(), ManifestMessages.encode(candidate));
      add(SystemRecordType.MANIFEST, left.systemIdentity(), ManifestMessages.encode(left));
      add(SystemRecordType.MANIFEST, right.systemIdentity(), ManifestMessages.encode(right));
      add(SystemRecordType.MANIFEST, directory.systemIdentity(), ManifestMessages.encode(directory));
      var event = new PreparedEvent(transaction, 1, 0, 1, 0, PreparedEvent.Kind.PUT,
          candidates.getFirst().record(), Optional.empty());
      var eventPage = EventPage.create(transaction, 0, List.of(PreparedEventReference.from(event)));
      add(SystemRecordType.EVENT, event.systemIdentity(), ManifestMessages.encode(event));
      add(SystemRecordType.MANIFEST, eventPage.systemIdentity(), ManifestMessages.encode(eventPage));
      var resultId = new ResultIdentity(invocation, transaction, DIGEST, DIGEST, 1, 0, 1);
      var resultPage = new ResultPage(resultId, 0, new byte[] {1});
      var result = ResultDirectory.create(resultId, List.of(ResultPageReference.from(resultPage)));
      add(SystemRecordType.RESULT, resultPage.systemIdentity(), ResultMessages.encode(resultPage));
      add(SystemRecordType.RESULT, result.systemIdentity(), ResultMessages.encode(result));
      var auxiliary = PreparedAuxiliaryRecord.create(transaction, 1, 0, 0, SystemRecordType.LEASE_RESULT,
          ByteKey.copyOf(new byte[] {1}), ByteKey.copyOf(new byte[] {2}));
      var auxPage = AuxiliaryPage.create(transaction, 0, List.of(new AuxiliaryRecordReference(0,
          auxiliary.systemIdentity(), auxiliary.digest(), auxiliary.encodedBytes())));
      var auxDirectory = AuxiliaryDirectory.create(transaction, List.of(auxPage.reference()));
      add(SystemRecordType.AUXILIARY, auxiliary.systemIdentity(), ManifestMessages.encode(auxiliary));
      add(SystemRecordType.AUXILIARY, auxPage.systemIdentity(), ManifestMessages.encode(auxPage));
      add(SystemRecordType.AUXILIARY, auxDirectory.systemIdentity(), ManifestMessages.encode(auxDirectory));
      var root = ManifestRoot.createWithResultAndAuxiliary(transaction, 1, 0, 1, 5, 5,
          Optional.of(directory.reference()), 1, eventPage.eventBytes(), Optional.of(eventPage.reference()),
          result.reference(), auxDirectory.reference());
      add(SystemRecordType.MANIFEST, root.systemIdentity(), ManifestMessages.encode(root));
      binding = InvocationBinding.begin(invocation, DIGEST, DIGEST, transaction, 1, 0, 1).seal(root.systemIdentity());
      entry = new SystemRecordEntry(ByteKey.copyOf(invocation.bytes()), ByteKey.copyOf(InvocationMessages.encode(binding)));
    }

    void put(SystemRecordType type, ByteKey identity, byte[] value) { values.put(new Row(type, identity), ByteKey.copyOf(value)); }
    void add(SystemRecordType type, ByteKey identity, byte[] value) {
      put(type, identity, value);
      requiredRows.add(new Row(type, identity));
    }
    PreparationClosureProof.Result verify(Optional<Proof> resume) {
      return new PreparationClosureProof(records).verify(entry, binding, resume, scope).join();
    }
  }
}
