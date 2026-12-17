package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuxiliaryDirectory;
import io.etcdhbase.core.commit.AuxiliaryPage;
import io.etcdhbase.core.commit.AuxiliaryRecordReference;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventPage;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.ManifestCandidateReference;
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
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SystemRecordClosure;
import io.etcdhbase.core.commit.SystemRecordEntry;
import io.etcdhbase.core.commit.SystemRecordPage;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.codec.CommitDecisionMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.ManifestMessages;
import io.etcdhbase.hbase.codec.ResultMessages;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class HBaseSystemRecordClosureTest {
  private static final ByteKey DIGEST = ByteKey.copyOf(new byte[32]);

  @Test
  void aPublicationMidPagePreservesOnlyTheConfirmedPrefix() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var targets = java.util.stream.Stream.of(candidateEntry(), candidateEntry())
          .sorted(java.util.Comparator.comparing(SystemRecordEntry::identity)).toList();
      var first = targets.getFirst();
      var second = targets.getLast();
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenAnswer(call -> {
            Optional<ByteKey> after = call.getArgument(2);
            var entries = after.isEmpty() ? List.of(first, second) : List.of(second);
            return CompletableFuture.completedFuture(new SystemRecordPage(entries,
                Optional.of(second.identity()), true, 1024));
          });
      var interrupted = new java.util.concurrent.atomic.AtomicBoolean();
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope))).thenAnswer(call ->
          second.identity().equals(call.getArgument(1)) && interrupted.compareAndSet(false, true)
              ? CompletableFuture.failedFuture(new SystemRecordGcAuthority.PublicationInFlight())
              : CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var closure = closure(records, retirement, DIGEST, 1);
      var prefix = closure.collect(SystemRecordClosure.Domain.CANDIDATE, 0, Optional.empty(), 16,
          permit(scope), scope).join();
      assertFalse(prefix.exhausted());
      assertEquals(1, prefix.examined());
      assertEquals(1, prefix.retired());
      assertEquals(Optional.of(first.identity()), prefix.lastIdentity());
      var resumed = closure.collect(SystemRecordClosure.Domain.CANDIDATE, 0, prefix.lastIdentity(), 16,
          permit(scope), scope).join();
      assertTrue(resumed.exhausted());
      assertEquals(1, resumed.examined());
      assertEquals(1, resumed.retired());
      assertEquals(Optional.of(second.identity()), resumed.lastIdentity());
    }
  }

  @Test
  void aPublicationBeforeTheFirstRecordCannotPublishAProgressPage() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var entry = candidateEntry();
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(entry)));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.failedFuture(new SystemRecordGcAuthority.PublicationInFlight()));
      var failure = org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.CompletionException.class,
          () -> closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.CANDIDATE,
              0, Optional.empty(), 16, permit(scope), scope).join());
      org.junit.jupiter.api.Assertions.assertInstanceOf(SystemRecordGcAuthority.PublicationInFlight.class,
          failure.getCause());
    }
  }

  @Test
  void compactInvocationCollectionClosesWindowsButDoesNotRetireTheRecord() {
    var compact = collectClosedInvocation(true, controlState(2), false);
    assertEquals(0, compact.page().retired());
    assertEquals(0, compact.page().pending());
    verify(compact.retirement(), never()).retire(any(), any(), any(), any(), any(), any());
  }

  @Test
  void onlineClosedInvocationRetirementRequiresFencingACompleteRootAndAnExpiredWindow() {
    var sameEpoch = collectClosedInvocation(true, controlState(1), true);
    assertEquals(0, sameEpoch.page().retired());
    assertEquals(1, sameEpoch.page().pending());
    verify(sameEpoch.retirement(), never()).retire(
        any(), any(), any(), any(), any(), any());

    var missingRoot = collectClosedInvocation(false, controlState(2), true);
    assertEquals(0, missingRoot.page().retired());
    assertEquals(1, missingRoot.page().pending());
    verify(missingRoot.retirement(), never()).retire(
        any(), any(), any(), any(), any(), any());

    var retiredRoot = collectClosedInvocation(false, true, controlState(2), true);
    assertEquals(0, retiredRoot.page().retired());
    assertEquals(1, retiredRoot.page().pending());
    verify(retiredRoot.retirement(), never()).retire(any(), any(), any(), any(), any(), any());

    var completeRoot = collectClosedInvocation(true, controlState(2), true);
    assertEquals(0, completeRoot.page().retired());
    assertEquals(1, completeRoot.page().pending(), "an expired window witness is required before receipt CAS");
    verify(completeRoot.retirement(), never()).retire(any(), any(), any(), any(), any(), any());
  }

  @Test
  void onlineInvocationRetirementRejectsAReceiptWithAnotherRootDigest() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var transaction = TransactionId.create();
      var invocationId = InvocationId.create();
      var root = ManifestRoot.create(transaction, 1, 0, 1, 0, 0, Optional.empty());
      var binding = InvocationBinding.restore(invocationId, DIGEST, DIGEST, transaction, 1, 0, 1,
          InvocationBinding.State.WINDOW_CLOSED, Optional.of(root.systemIdentity()),
          Optional.empty(), Optional.empty(), false);
      ByteKey identity = ByteKey.copyOf(invocationId.bytes());
      ByteKey value = ByteKey.copyOf(InvocationMessages.encode(binding));
      ByteKey rootValue = ByteKey.copyOf(ManifestMessages.encode(root));
      ByteKey receipt = PreparationClosureProof.receipt(binding, rootValue);
      byte[] changedRootDigest = receipt.bytes();
      changedRootDigest[63] ^= 1;
      var entry = new SystemRecordEntry(identity, value);

      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(entry)));
      when(records.read(SystemRecordType.INVOCATION, identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(value)));
      when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(rootValue)));
      var closure = closure(records, retirement, DIGEST, 1);
      when(retirement.readInvocationClosureEvidence(identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(changedRootDigest))));

      org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> closure.collectOnline(SystemRecordClosure.Domain.INVOCATION, 0, Optional.empty(), Optional.empty(),
              16, permit(scope), scope).join());
      verify(retirement, never()).retire(any(), any(), any(), any(), any(), any());
    }
  }

  @Test
  void onlineInvocationRetirementRetainsTheFenceWhenAReferencedManifestPageIsMissing() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var control = mock(HBaseCommitControlStore.class);
      var state = CommitState.restore(DIGEST, Optional.of("owner"), 2, 50_000, 10,
          2, 3, 2, 3, Optional.empty(), 0);
      when(retirement.controlStore()).thenReturn(control);
      when(control.read(scope)).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(state, new byte[] {1}))));
      var candidate = new PreparedCandidate(TransactionId.create(), 1, 0, 1, storedValue());
      var leaf = ManifestPage.create(candidate.transactionId(), 0,
          List.of(ManifestCandidateReference.from(candidate, 0)));
      var root = ManifestRoot.create(candidate.transactionId(), 1, 0, 1, 1, 1,
          Optional.of(leaf.reference()));
      var invocation = InvocationBinding.restore(InvocationId.create(), DIGEST, DIGEST,
          candidate.transactionId(), 1, 0, 1, InvocationBinding.State.WINDOW_CLOSED,
          Optional.of(root.systemIdentity()), Optional.empty(), Optional.empty(), false);
      var identity = ByteKey.copyOf(invocation.invocationId().bytes());
      var encoded = ByteKey.copyOf(InvocationMessages.encode(invocation));
      var other = TransactionId.create();
      var decision = new CommitDecision(other, InvocationId.create(), 1, 1, 2,
          ManifestRoot.create(other, 1, 0, 1, 0, 0, Optional.empty()).systemIdentity(), DIGEST, true);
      var decisionIdentity = ByteKey.copyOf(ByteBuffer.allocate(Long.BYTES).putLong(1).array());
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(identity, encoded))));
      when(records.read(SystemRecordType.INVOCATION, identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(encoded)));
      when(records.read(SystemRecordType.DECISION, decisionIdentity, scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(CommitDecisionMessages.encode(decision)))));
      when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(ManifestMessages.encode(root)))));
      when(records.read(SystemRecordType.MANIFEST, leaf.systemIdentity(), scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
      when(retirement.readInvocationClosureEvidence(ByteKey.copyOf(invocation.invocationId().bytes()), scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope))).thenReturn(
          CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var permit = permit(scope);
      when(permit.safeRevision()).thenReturn(3L);
      when(permit.safeSequence()).thenReturn(2L);

      var result = closure(records, retirement, DIGEST, 1).collectOnline(SystemRecordClosure.Domain.INVOCATION,
          0, Optional.empty(), Optional.empty(), 16, permit, scope).join();
      assertEquals(0, result.retired());
      assertEquals(1, result.pending());
      verify(retirement, never()).retire(any(), any(), any(), any(), any(), any());
    }
  }

  @Test
  void aPublicationAfterReferenceScanningPreservesProofAcrossWorkerRecreation() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var target = candidateEntry();
      var scans = stubCandidateWithInvocationGuards(records, target, scope);
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.failedFuture(new SystemRecordGcAuthority.PublicationInFlight()))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var paused = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.CANDIDATE,
          0, Optional.empty(), 1, permit(scope), scope).join();
      assertFalse(paused.exhausted());
      assertEquals(0, paused.examined());
      assertEquals(0, paused.retired());
      assertTrue(paused.lastIdentity().isEmpty());
      assertTrue(paused.proof().isPresent());
      assertEquals(1, scans.get());
      var resumed = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.CANDIDATE,
          0, Optional.empty(), paused.proof(), 1, permit(scope), scope).join();
      assertTrue(resumed.exhausted());
      assertEquals(1, resumed.examined());
      assertEquals(1, resumed.retired());
      assertTrue(resumed.proof().isEmpty());
      assertEquals(1, scans.get(), "confirmed invocation absence must survive a publication and a new worker");
    }
  }

  @Test
  void anAuthorityFailureAfterReferenceScanningCannotPublishProof() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      stubCandidateWithInvocationGuards(records, candidateEntry(), scope);
      var mismatch = new IllegalStateException("authority changed");
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.failedFuture(mismatch));
      var failure = org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.CANDIDATE,
              0, Optional.empty(), 1, permit(scope), scope).join());
      org.junit.jupiter.api.Assertions.assertSame(mismatch, failure.getCause());
    }
  }

  private static AtomicInteger stubCandidateWithInvocationGuards(SystemRecordStore records,
      SystemRecordEntry target, RequestScope scope) {
    stubEmptyScans(records, scope);
    when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
        .thenReturn(CompletableFuture.completedFuture(page(target)));
    when(records.read(SystemRecordType.CANDIDATE, target.identity(), scope))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(target.value())));
    var scans = new AtomicInteger();
    when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
        .thenAnswer(call -> {
          scans.incrementAndGet();
          return CompletableFuture.completedFuture(new SystemRecordPage(List.of(),
              Optional.of(ByteKey.copyOf(new byte[16])), true, 1024, 1024, 1));
        });
    return scans;
  }

  @Test
  void auxiliaryPayloadUsesPreparationRevisionEvenWhenItsSequenceIsOld() {
    for (boolean rootPresent : new boolean[] {true, false}) {
      try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
        var records = mock(SystemRecordStore.class);
        var retirement = mock(HBaseSystemRecordStore.class);
        var transaction = TransactionId.create();
        var payload = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
            SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]), key(5));
        var target = new SystemRecordEntry(payload.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(payload)));
        var root = ManifestRoot.create(transaction, 1, 1, 20, 0, 0, Optional.empty());
        stubEmptyScans(records, scope);
        when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), anyInt(), anyLong(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(page(target)));
        when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
            CompletableFuture.completedFuture(rootPresent
                ? Optional.of(ByteKey.copyOf(ManifestMessages.encode(root))) : Optional.empty()));
        if (!rootPresent) {
          var binding = InvocationBinding.begin(InvocationId.create(), DIGEST, DIGEST, transaction, 1, 1, 20);
          when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
              .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
                  ByteKey.copyOf(binding.invocationId().bytes()), ByteKey.copyOf(InvocationMessages.encode(binding))))));
        }
        when(retirement.retire(any(), any(), any(), any(), any(), eq(scope))).thenReturn(
            CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
        var result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.AUXILIARY,
            0, Optional.empty(), 16, permit(scope), scope).join();
        assertTrue(result.exhausted());
        assertEquals(1, result.examined());
        assertEquals(0, result.pending());
        assertEquals(0, result.retired());
        org.mockito.Mockito.verifyNoInteractions(retirement);
      }
    }
  }

  @Test
  void orphanProofBeyondTheRowBudgetResumesAcrossWorkerRecreation() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var target = orphanManifest();
      stubEmptyScans(records, scope);
      when(records.read(eq(SystemRecordType.MANIFEST), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(target)));
      var firstPages = stubInvocationGuards(records, scope);
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope))).thenReturn(
          CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      when(records.read(SystemRecordType.MANIFEST, target.identity(), scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(target.value())));
      var result = finishProof(records, retirement, scope);
      assertEquals(2, firstPages.get(), "target lookup and incoming-reference proof each start only once");
      assertEquals(1, result.retired());
      assertTrue(result.exhausted());
    }
  }

  private static SystemRecordEntry orphanManifest() {
    var candidate = new PreparedCandidate(TransactionId.create(), 1, 0, 1, storedValue());
    var manifest = ManifestPage.create(candidate.transactionId(), 0,
        List.of(ManifestCandidateReference.from(candidate, 0)));
    return new SystemRecordEntry(manifest.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(manifest)));
  }

  private static java.util.concurrent.atomic.AtomicInteger stubInvocationGuards(
      SystemRecordStore records, RequestScope scope) {
    var firstPages = new java.util.concurrent.atomic.AtomicInteger();
    when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
        .thenAnswer(call -> {
          Optional<ByteKey> after = call.getArgument(2);
          if (after.isEmpty()) firstPages.incrementAndGet();
          int index = after.map(key -> java.nio.ByteBuffer.wrap(key.bytes()).getInt()).orElse(0) + 1;
          var cursor = ByteKey.copyOf(java.nio.ByteBuffer.allocate(16).putInt(index).array());
          // Each page contains 1024 physical retirement guards and no live match: 71,680 rows.
          return CompletableFuture.completedFuture(new SystemRecordPage(List.of(), Optional.of(cursor),
              index == 70, 1024, 1024, 1));
        });
    return firstPages;
  }

  private static SystemRecordClosure.Page finishProof(SystemRecordStore records,
      HBaseSystemRecordStore retirement, RequestScope scope) {
    Optional<SystemRecordClosure.Proof> resume = Optional.empty();
    SystemRecordClosure.Page result = null;
    int pauses = 0;
    do {
      result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.MANIFEST,
          0, Optional.empty(), resume, 1, permit(scope), scope).join();
      resume = result.proof();
      if (resume.isPresent()) {
        pauses++;
        assertFalse(result.exhausted());
        assertEquals(0, result.retired());
        assertTrue(result.lastIdentity().isEmpty(), "the unfinished target is not skipped");
      }
      assertTrue(pauses < 7, "bounded restarts must eventually complete the proof");
    } while (resume.isPresent());
    assertEquals(4, pauses);
    return result;
  }

  @Test
  void retiredTargetAfterALostCheckpointCasDiscardsItsSavedProof() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var target = orphanManifest();
      var saved = new SystemRecordClosure.Proof(target.identity(), DIGEST,
          SystemRecordClosure.ProofStage.INVOCATION, 0, Optional.empty(), 2, 2);
      stubEmptyScans(records, scope);
      when(records.read(SystemRecordType.MANIFEST, target.identity(), scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
      var result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.MANIFEST,
          0, Optional.empty(), Optional.of(saved), 1, permit(scope), scope).join();
      assertTrue(result.exhausted());
      assertTrue(result.proof().isEmpty());
      assertEquals(0, result.pending());
      org.mockito.Mockito.verifyNoInteractions(retirement);
    }
  }

  @Test
  void auxiliaryScanIncludesTheEnvelopeOutsideTheMaximumPayload() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var auxiliary = PreparedAuxiliaryRecord.create(TransactionId.create(), 1, 1, 0,
          SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]),
          ByteKey.copyOf(new byte[PreparedAuxiliaryRecord.MAX_PAYLOAD_BYTES]));
      var target = new SystemRecordEntry(auxiliary.systemIdentity(),
          ByteKey.copyOf(ManifestMessages.encode(auxiliary)));
      assertTrue(target.value().length() > PreparedAuxiliaryRecord.MAX_PAYLOAD_BYTES);
      stubEmptyScans(records, scope);
      when(records.read(eq(SystemRecordType.MANIFEST), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
      when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenAnswer(call -> {
            long bytes = call.getArgument(4);
            assertTrue(bytes >= target.value().length() + target.identity().length());
            return CompletableFuture.completedFuture(page(target));
          });
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope))).thenReturn(
          CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.AUXILIARY,
          0, Optional.empty(), 1, permit(scope), scope).join();
      assertEquals(1, result.retired());
    }
  }

  @Test
  void auxiliaryDirectoryAndPageProtectTheirActualChildren() {
    var transaction = TransactionId.create();
    var prepared = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
        SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]), key(5));
    var reference = new AuxiliaryRecordReference(0, prepared.systemIdentity(),
        prepared.digest(), prepared.encodedBytes());
    var page = AuxiliaryPage.create(transaction, 0, List.of(reference));
    var directory = AuxiliaryDirectory.create(transaction, List.of(page.reference()));
    assertTrue(SystemRecordReferences.auxiliaryReferences(new SystemRecordEntry(directory.systemIdentity(),
        ByteKey.copyOf(ManifestMessages.encode(directory))), SystemRecordType.AUXILIARY, page.systemIdentity()));
    assertTrue(SystemRecordReferences.auxiliaryReferences(new SystemRecordEntry(page.systemIdentity(),
        ByteKey.copyOf(ManifestMessages.encode(page))), SystemRecordType.AUXILIARY, prepared.systemIdentity()));
  }

  @Test
  void auxiliaryLeavesSkipManifestButRemainProtectedByAuxiliaryParents() {
    for (boolean pageTarget : new boolean[] {true, false}) {
      for (boolean parentPresent : new boolean[] {true, false}) {
        try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
          var records = mock(SystemRecordStore.class);
          var retirement = mock(HBaseSystemRecordStore.class);
          var transaction = TransactionId.create();
          var prepared = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
              SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]), key(5));
          var reference = new AuxiliaryRecordReference(0, prepared.systemIdentity(),
              prepared.digest(), prepared.encodedBytes());
          var page = AuxiliaryPage.create(transaction, 0, List.of(reference));
          var directory = AuxiliaryDirectory.create(transaction, List.of(page.reference()));
          var root = ManifestRoot.createWithAuxiliary(transaction, 1, 1, 1,
              Optional.of(directory.reference()));
          var rootEntry = new SystemRecordEntry(root.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(root)));
          var target = pageTarget
              ? new SystemRecordEntry(page.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(page)))
              : new SystemRecordEntry(prepared.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(prepared)));
          var parent = pageTarget
              ? new SystemRecordEntry(directory.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(directory)))
              : new SystemRecordEntry(page.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(page)));
          assertTrue(SystemRecordReferences.manifestReferences(rootEntry, SystemRecordType.AUXILIARY,
              directory.systemIdentity()));
          assertFalse(SystemRecordReferences.manifestReferences(rootEntry, SystemRecordType.AUXILIARY,
              target.identity()));
          stubEmptyScans(records, scope);
          when(records.read(eq(SystemRecordType.MANIFEST), any(), eq(scope)))
              .thenReturn(CompletableFuture.completedFuture(Optional.of(rootEntry.value())));
          when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), eq(1), anyLong(), eq(scope)))
              .thenReturn(CompletableFuture.completedFuture(page(target)));
          when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), eq(1024), anyLong(), eq(scope)))
              .thenReturn(CompletableFuture.completedFuture(parentPresent ? page(parent) : empty()));
          when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
              .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
          var result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.AUXILIARY,
              0, Optional.empty(), 1, permit(scope), scope).join();
          assertEquals(parentPresent ? 1 : 0, result.pending());
          assertEquals(parentPresent ? 0 : 1, result.retired());
          org.mockito.Mockito.verify(records, org.mockito.Mockito.never()).scanBucket(
              eq(SystemRecordType.MANIFEST), anyInt(), any(), anyInt(), anyLong(), any());
        }
      }
    }
  }

  @Test
  void auxiliaryDirectoryRemainsProtectedByManifestRoot() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var transaction = TransactionId.create();
      var prepared = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
          SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]), key(5));
      var page = AuxiliaryPage.create(transaction, 0, List.of(new AuxiliaryRecordReference(0,
          prepared.systemIdentity(), prepared.digest(), prepared.encodedBytes())));
      var directory = AuxiliaryDirectory.create(transaction, List.of(page.reference()));
      var root = ManifestRoot.createWithAuxiliary(transaction, 1, 1, 1, Optional.of(directory.reference()));
      var target = new SystemRecordEntry(directory.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(directory)));
      var rootEntry = new SystemRecordEntry(root.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(root)));
      stubEmptyScans(records, scope);
      when(records.read(eq(SystemRecordType.MANIFEST), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(rootEntry.value())));
      when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), eq(1), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(target)));
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), any(), eq(1024), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(rootEntry)));
      var result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.AUXILIARY,
          0, Optional.empty(), 1, permit(scope), scope).join();
      assertEquals(1, result.pending());
      assertEquals(0, result.retired());
      org.mockito.Mockito.verify(records, org.mockito.Mockito.never()).scanBucket(
          eq(SystemRecordType.MANIFEST), anyInt(), any(), anyInt(), anyLong(), eq(scope));
      org.mockito.Mockito.verify(records, org.mockito.Mockito.times(2))
          .read(SystemRecordType.MANIFEST, root.systemIdentity(), scope);
      org.mockito.Mockito.verify(retirement, org.mockito.Mockito.never())
          .retire(any(), any(), any(), any(), any(), any());
    }
  }

  @Test
  void auxiliaryDirectoryWithoutRootStillChecksArbitraryAuxiliaryParents() {
    for (boolean parentPresent : new boolean[] {true, false}) {
      try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
        var records = mock(SystemRecordStore.class);
        var retirement = mock(HBaseSystemRecordStore.class);
        var transaction = TransactionId.create();
        var prepared = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
            SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]), key(5));
        var child = AuxiliaryPage.create(transaction, 0, List.of(new AuxiliaryRecordReference(0,
            prepared.systemIdentity(), prepared.digest(), prepared.encodedBytes())));
        var directory = AuxiliaryDirectory.create(transaction, List.of(child.reference()));
        var target = new SystemRecordEntry(directory.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(directory)));
        // An arbitrary cross-transaction pointer must remain conservative even if it is not a
        // valid sealed graph; direct root addressing cannot replace the auxiliary-parent scan.
        var parent = AuxiliaryPage.create(TransactionId.create(), 0,
            List.of(new AuxiliaryRecordReference(0, directory.systemIdentity(), DIGEST, 1)));
        var parentEntry = new SystemRecordEntry(parent.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(parent)));
        stubEmptyScans(records, scope);
        when(records.read(eq(SystemRecordType.MANIFEST), any(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), eq(1), anyLong(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(page(target)));
        when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), eq(1024), anyLong(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(parentPresent ? page(parentEntry) : empty()));
        when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
        var result = closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.AUXILIARY,
            0, Optional.empty(), 1, permit(scope), scope).join();
        assertEquals(parentPresent ? 1 : 0, result.pending());
        assertEquals(parentPresent ? 0 : 1, result.retired());
        verify(records, never()).scanBucket(eq(SystemRecordType.MANIFEST), anyInt(), any(), anyInt(), anyLong(), any());
      }
    }
  }

  @Test
  void auxiliaryDirectoryRejectsCorruptRootDuringReferenceProof() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var transaction = TransactionId.create();
      var prepared = PreparedAuxiliaryRecord.create(transaction, 1, 1, 0,
          SystemRecordType.LEASE_RESULT, ByteKey.copyOf(new byte[16]), key(5));
      var page = AuxiliaryPage.create(transaction, 0, List.of(new AuxiliaryRecordReference(0,
          prepared.systemIdentity(), prepared.digest(), prepared.encodedBytes())));
      var directory = AuxiliaryDirectory.create(transaction, List.of(page.reference()));
      var root = ManifestRoot.createWithAuxiliary(transaction, 1, 1, 1, Optional.of(directory.reference()));
      var target = new SystemRecordEntry(directory.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(directory)));
      stubEmptyScans(records, scope);
      when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(ManifestMessages.encode(root)))),
          CompletableFuture.completedFuture(Optional.of(key(9))));
      when(records.scanBucket(eq(SystemRecordType.AUXILIARY), eq(0), any(), eq(1), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(target)));
      org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> closure(records, retirement, DIGEST, 1).collect(SystemRecordClosure.Domain.AUXILIARY,
              0, Optional.empty(), 1, permit(scope), scope).join());
      verify(retirement, never()).retire(any(), any(), any(), any(), any(), any());
    }
  }

  @Test
  void terminalPreparedCountersRemainAtTheNonRetireableUpperBound() {
    var transaction = TransactionId.create();
    for (long base : new long[] {Long.MAX_VALUE - 1, Long.MAX_VALUE}) {
      var target = SystemRecordGcTarget.prepared(transaction, base, base);
      assertEquals(Long.MAX_VALUE, target.revision());
      assertEquals(Long.MAX_VALUE, target.sequence());
    }
  }

  @Test
  void newerManifestPagesUseRootOrPermanentInvocationBoundsWithoutBlockingOldCompletion() {
    for (boolean rootPresent : new boolean[] {true, false}) {
      try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
        var records = mock(SystemRecordStore.class);
        var retirement = mock(HBaseSystemRecordStore.class);
        var transaction = TransactionId.create();
        var candidate = new PreparedCandidate(transaction, 1, 20, 20, StoredRecord.live(key(2),
            new StorageMetadata(21, 21, 1, 0, StorageMetadata.State.LIVE, 1), new byte[] {1}));
        var page = ManifestPage.create(transaction, 0, List.of(ManifestCandidateReference.from(candidate, 0)));
        var root = ManifestRoot.create(transaction, 1, 20, 20, 1, 1, Optional.of(page.reference()));
        stubEmptyScans(records, scope);
        when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), any(), anyInt(), anyLong(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
                page.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(page))))));
        when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
            CompletableFuture.completedFuture(rootPresent
                ? Optional.of(ByteKey.copyOf(ManifestMessages.encode(root))) : Optional.empty()));
        if (!rootPresent) {
          var binding = InvocationBinding.begin(InvocationId.create(), DIGEST, DIGEST, transaction, 1, 20, 20);
          when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
              .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
                  ByteKey.copyOf(binding.invocationId().bytes()), ByteKey.copyOf(InvocationMessages.encode(binding))))));
        }
        var result = closure(records, retirement, DIGEST, 1)
            .collect(SystemRecordClosure.Domain.MANIFEST, 0, Optional.empty(), 16, permit(scope), scope).join();
        assertEquals(1, result.examined());
        assertEquals(0, result.pending());
        assertEquals(0, result.retired());
        org.mockito.Mockito.verifyNoInteractions(retirement);
      }
    }
  }

  @Test
  void exactRootProtectionCountsAsPendingEvenAboveNumericFloors() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var root = ManifestRoot.create(TransactionId.create(), 1, 0, 1, 0, 0, Optional.empty());
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
              root.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(root))))));
      var authority = mock(SystemRecordGcAuthority.class);
      var protection = new SnapshotGcBoundary.Protection(0, 0, 1, ByteKey.copyOf(new byte[16]), 20, 20,
          Optional.of(root.transactionId()), Optional.of(root.systemIdentity()), Optional.of(root.digest()));
      when(authority.validate(any(), any())).thenReturn(CompletableFuture.completedFuture(List.of(protection)));
      var result = new HBaseSystemRecordClosure(records, retirement, DIGEST, 1, authority,
          ResultWindowRetention.unconfigured())
          .collect(SystemRecordClosure.Domain.MANIFEST, 0, Optional.empty(), 16, permit(scope), scope).join();
      assertEquals(1, result.pending());
      assertTrue(result.exhausted());
      org.mockito.Mockito.verifyNoInteractions(retirement);
    }
  }

  @Test
  void changedRetirementOutcomeRemainsPending() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var candidate = new PreparedCandidate(TransactionId.create(), 1, 0, 1, storedValue());
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
              candidate.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(candidate))))));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(false, false, 1)));
      var result = closure(records, retirement, DIGEST, 1)
          .collect(SystemRecordClosure.Domain.CANDIDATE, 0, Optional.empty(), 16, permit(scope), scope).join();
      assertEquals(1, result.pending());
      assertEquals(0, result.retired());
    }
  }

  @Test
  void retainsCandidateReferencedByManifestPage() {
    var transaction = TransactionId.create();
    var candidate = new PreparedCandidate(transaction, 1, 0, 1, storedValue());
    var target = candidate.systemIdentity();
    var reference = ManifestCandidateReference.from(candidate, 0);
    var page = ManifestPage.create(transaction, 0, List.of(reference));
    assertReferenced(SystemRecordClosure.Domain.CANDIDATE,
        new SystemRecordEntry(target, ByteKey.copyOf(ManifestMessages.encode(candidate))),
        new SystemRecordEntry(page.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(page))));
  }

  @Test
  void retainsEventReferencedByEventPage() {
    var transaction = TransactionId.create();
    var event = new PreparedEvent(transaction, 1, 0, 1, 0, PreparedEvent.Kind.PUT,
        storedValue(), Optional.empty());
    var target = event.systemIdentity();
    var page = EventPage.create(transaction, 0, List.of(PreparedEventReference.from(event)));
    assertReferenced(SystemRecordClosure.Domain.EVENT,
        new SystemRecordEntry(target, ByteKey.copyOf(ManifestMessages.encode(event))),
        new SystemRecordEntry(page.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(page))));
  }

  @Test
  void retainsResultReferencedByManifestRoot() {
    var transaction = TransactionId.create();
    var identity = new ResultIdentity(InvocationId.create(), transaction, DIGEST, DIGEST, 1, 0, 1);
    var resultPage = new ResultPage(identity, 0, new byte[] {1});
    var result = ResultDirectory.create(identity, List.of(ResultPageReference.from(resultPage)));
    var root = ManifestRoot.createWithResult(transaction, 1, 0, 1, 0, 0, Optional.empty(),
        0, 0, Optional.empty(), result.reference());
    var rootEntry = new SystemRecordEntry(root.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(root)));
    assertTrue(SystemRecordReferences.manifestReferences(rootEntry, SystemRecordType.RESULT, result.systemIdentity()));
    assertFalse(SystemRecordReferences.manifestReferences(rootEntry, SystemRecordType.RESULT, resultPage.systemIdentity()));
    assertReferenced(SystemRecordClosure.Domain.RESULT,
        new SystemRecordEntry(result.systemIdentity(), ByteKey.copyOf(ResultMessages.encode(result))), rootEntry);
  }

  @Test
  void followsReferencePagesIncludingAnEmptyTombstonePage() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var candidate = new PreparedCandidate(TransactionId.create(), 1, 0, 1, storedValue());
      var target = new SystemRecordEntry(candidate.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(candidate)));
      var reference = ManifestPage.create(candidate.transactionId(), 0,
          List.of(ManifestCandidateReference.from(candidate, 0)));
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(target)));
      var cursor = key(8);
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), eq(Optional.empty()), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordPage(List.of(),
              Optional.of(cursor), false, 10, 1, 1)));
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), eq(Optional.of(cursor)), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(reference.systemIdentity(),
              ByteKey.copyOf(ManifestMessages.encode(reference))))));
      var page = closure(records, retirement, DIGEST, 1)
          .collect(SystemRecordClosure.Domain.CANDIDATE, 0, Optional.empty(), 16, permit(scope), scope).join();
      assertEquals(0, page.retired());
    }
  }

  @Test
  void resumesFromPhysicalCursorWithoutRestartingEarlierBuckets() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var cursor = key(8);
      var next = key(9);
      when(records.bucket(SystemRecordType.INVOCATION, cursor)).thenReturn(1);
      when(records.scanBucket(SystemRecordType.INVOCATION, 1, Optional.of(cursor), 1, 8L << 20, scope))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordPage(List.of(), Optional.of(next), false, 10, 1, 1)));
      var page = closure(records, retirement, DIGEST, 2)
          .collect(SystemRecordClosure.Domain.INVOCATION, 1, Optional.of(cursor), 1, permit(scope), scope).join();
      assertEquals(0, page.examined());
      assertEquals(Optional.of(next), page.lastIdentity());
      assertFalse(page.exhausted());
    }
  }

  @Test
  void aFullLastBucketCanStillBeExhausted() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var binding = InvocationBinding.begin(InvocationId.create(), DIGEST, DIGEST,
          TransactionId.create(), 1, 0, 1);
      var identity = ByteKey.copyOf(binding.invocationId().bytes());
      var encoded = ByteKey.copyOf(InvocationMessages.encode(binding));
      when(records.read(SystemRecordType.INVOCATION, identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(encoded)));
      when(records.scanBucket(SystemRecordType.INVOCATION, 0, Optional.empty(), 1, 8L << 20, scope))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(identity, encoded))));
      var page = closure(records, unresolvedRetirement(records, scope), DIGEST, 1)
          .collect(SystemRecordClosure.Domain.INVOCATION, 0, Optional.empty(), 1, permit(scope), scope).join();
      assertEquals(1, page.examined());
      assertTrue(page.exhausted());
      assertEquals(1, page.pending(), "an unresolved eligible invocation prevents completion");
    }
  }

  @Test
  void preparingInvocationProtectsRecordsBeforeItsManifestIsWritten() {
    assertCandidateRetirement(InvocationBinding.State.PREPARING, 0);
  }

  @Test
  void closedInvocationDoesNotRetainItsTransactionForever() {
    assertCandidateRetirement(InvocationBinding.State.WINDOW_CLOSED, 1);
  }

  @Test
  void unselectedInvocationProtectsRecordsUntilItsClosureIsProven() {
    assertCandidateRetirement(InvocationBinding.State.NOT_SELECTED, 0);
  }

  @Test
  void preparationPageReadBudgetStopsBeforeUnprocessedInvocationRoot() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var control = mock(HBaseCommitControlStore.class);
      when(retirement.controlStore()).thenReturn(control);
      when(control.read(eq(scope))).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(controlState(2), new byte[] {1}))));

      var invocations = java.util.stream.IntStream.range(0, 33)
          .mapToObj(ignored -> sealedInvocationWithMissingRoot())
          .sorted(java.util.Comparator.comparing(SystemRecordEntry::identity))
          .toList();
      var rootReads = new AtomicInteger();
      when(records.read(eq(SystemRecordType.MANIFEST), any(), eq(scope))).thenAnswer(call -> {
        rootReads.incrementAndGet();
        return CompletableFuture.completedFuture(Optional.empty());
      });
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenAnswer(call -> {
            Optional<ByteKey> after = call.getArgument(2);
            int maximumRecords = call.getArgument(3);
            var remaining = invocations.stream()
                .filter(entry -> after.isEmpty() || entry.identity().compareTo(after.orElseThrow()) > 0)
                .toList();
            var entries = remaining.subList(0, Math.min(maximumRecords, remaining.size()));
            Optional<ByteKey> lastIdentity = entries.isEmpty()
                ? Optional.empty() : Optional.of(entries.getLast().identity());
            long encodedBytes = entries.stream().mapToLong(entry -> entry.value().length()).sum();
            return CompletableFuture.completedFuture(new SystemRecordPage(entries, lastIdentity,
                entries.size() == remaining.size(), encodedBytes));
          });

      var closure = closure(records, retirement, DIGEST, 1);
      var firstPage = closure.collectOnline(SystemRecordClosure.Domain.INVOCATION, 0,
          Optional.empty(), Optional.empty(), 64, permit(scope), scope).join();
      assertFalse(firstPage.exhausted());
      assertEquals(32, firstPage.examined());
      assertEquals(32, firstPage.pending());
      assertEquals(Optional.of(invocations.get(31).identity()), firstPage.lastIdentity());
      assertEquals(32, rootReads.get());

      var secondPage = closure.collectOnline(SystemRecordClosure.Domain.INVOCATION, 0,
          firstPage.lastIdentity(), firstPage.proof(), 64, permit(scope), scope).join();
      assertTrue(secondPage.exhausted());
      assertEquals(1, secondPage.examined());
      assertEquals(1, secondPage.pending());
      assertEquals(Optional.of(invocations.get(32).identity()), secondPage.lastIdentity());
      assertEquals(33, rootReads.get());
    }
  }

  @Test
  void lookaheadRowsDoNotMakeTheRemainingPageBudgetNegative() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var entry = preparingInvocation(records, scope);
      when(records.scanBucket(SystemRecordType.INVOCATION, 0, Optional.empty(), 1, 8L << 20, scope))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordPage(List.of(entry),
              Optional.of(entry.identity()), false, 2, 2, 1)));
      var result = closure(records, unresolvedRetirement(records, scope), DIGEST, 1)
          .collect(SystemRecordClosure.Domain.INVOCATION, 0, Optional.empty(), 1, permit(scope), scope).join();
      assertEquals(1, result.examined());
      assertFalse(result.exhausted());
    }
  }

  private static void assertCandidateRetirement(InvocationBinding.State state, int expectedRetired) {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var candidate = new PreparedCandidate(TransactionId.create(), 1, 0, 1, storedValue());
      var target = new SystemRecordEntry(candidate.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(candidate)));
      var invocation = InvocationBinding.restore(InvocationId.create(), DIGEST, DIGEST,
          candidate.transactionId(), 1, 0, 1, state, Optional.empty(), Optional.empty(), Optional.empty(), false);
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(target)));
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
              ByteKey.copyOf(invocation.invocationId().bytes()), ByteKey.copyOf(InvocationMessages.encode(invocation))))));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var result = closure(records, retirement, DIGEST, 1)
          .collect(SystemRecordClosure.Domain.CANDIDATE, 0, Optional.empty(), 16, permit(scope), scope).join();
      assertEquals(expectedRetired, result.retired());
      assertEquals(1 - expectedRetired, result.pending());
    }
  }

  @Test
  void byteLimitedPageDoesNotEndCollectionBeforeTheContinuation() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var first = preparingInvocation(records, scope);
      var second = preparingInvocation(records, scope);
      when(records.scanBucket(SystemRecordType.INVOCATION, 0, Optional.empty(), 16, 8L << 20, scope))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordPage(List.of(first),
              Optional.of(first.identity()), false, 2, 2, 1)));
      when(records.scanBucket(SystemRecordType.INVOCATION, 0, Optional.of(first.identity()), 14, 8L << 20, scope))
          .thenReturn(CompletableFuture.completedFuture(page(second)));
      var result = closure(records, unresolvedRetirement(records, scope), DIGEST, 1)
          .collect(SystemRecordClosure.Domain.INVOCATION, 0, Optional.empty(), 16, permit(scope), scope).join();
      assertEquals(2, result.examined());
      assertEquals(Optional.of(second.identity()), result.lastIdentity());
      assertTrue(result.exhausted());
    }
  }

  private static StoredRecord storedValue() {
    return StoredRecord.live(key(2), new StorageMetadata(2, 2, 1, 0, StorageMetadata.State.LIVE, 1), new byte[] {1});
  }

  private static SystemRecordEntry preparingInvocation(SystemRecordStore records, RequestScope scope) {
    var binding = InvocationBinding.begin(InvocationId.create(), DIGEST, DIGEST,
        TransactionId.create(), 1, 0, 1);
    var identity = ByteKey.copyOf(binding.invocationId().bytes());
    var encoded = ByteKey.copyOf(InvocationMessages.encode(binding));
    when(records.read(SystemRecordType.INVOCATION, identity, scope))
        .thenReturn(CompletableFuture.completedFuture(Optional.of(encoded)));
    return new SystemRecordEntry(identity, encoded);
  }

  private static SystemRecordRetirement.Permit permit(RequestScope scope) {
    var permit = mock(SystemRecordRetirement.Permit.class);
    when(permit.safeRevision()).thenReturn(10L);
    when(permit.safeSequence()).thenReturn(10L);
    return permit;
  }

  private static HBaseSystemRecordStore unresolvedRetirement(SystemRecordStore records, RequestScope scope) {
    var retirement = mock(HBaseSystemRecordStore.class);
    var control = mock(HBaseCommitControlStore.class);
    var state = CommitState.restore(DIGEST, Optional.of("owner"), 2, 50_000, 10,
        10, 11, 10, 11, Optional.empty(), 0);
    when(retirement.controlStore()).thenReturn(control);
    when(control.read(scope)).thenReturn(CompletableFuture.completedFuture(
        Optional.of(new ControlSnapshot(state, new byte[] {1}))));
    when(records.read(eq(SystemRecordType.DECISION), any(), eq(scope)))
        .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    return retirement;
  }

  private static void stubEmptyScans(SystemRecordStore records, RequestScope scope) {
    when(records.scanBucket(any(), anyInt(), any(), anyInt(), anyLong(), eq(scope)))
        .thenReturn(CompletableFuture.completedFuture(empty()));
  }

  private static void assertReferenced(SystemRecordClosure.Domain domain, SystemRecordEntry target,
      SystemRecordEntry reference) {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var targetPage = page(target);
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(domain.recordType()), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(targetPage));
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(reference)));
      if (domain == SystemRecordClosure.Domain.RESULT) {
        when(records.read(SystemRecordType.MANIFEST, reference.identity(), scope))
            .thenReturn(CompletableFuture.completedFuture(Optional.of(reference.value())));
      }
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var permit = permit(scope);
      var result = closure(records, retirement, DIGEST, 1)
          .collect(domain, 0, Optional.empty(), 16, permit, scope).join();
      assertEquals(1, result.examined());
      assertEquals(0, result.retired(), "a durable manifest reference must prevent retirement");
      assertEquals(1, result.pending());
    }
  }

  private static HBaseSystemRecordClosure closure(SystemRecordStore records, HBaseSystemRecordStore retirement,
      ByteKey profile, int buckets) {
    return closure(records, retirement, profile, buckets, ResultWindowRetention.unconfigured());
  }

  private static HBaseSystemRecordClosure closure(SystemRecordStore records, HBaseSystemRecordStore retirement,
      ByteKey profile, int buckets, ResultWindowRetention retention) {
    var authority = mock(SystemRecordGcAuthority.class);
    when(authority.validate(any(), any())).thenReturn(CompletableFuture.completedFuture(List.of()));
    when(retirement.readInvocationClosureEvidence(any(), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    when(retirement.readInvocationWindowEvidence(any(), any()))
        .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
    return new HBaseSystemRecordClosure(records, retirement, profile, buckets, authority, retention);
  }

  private static InvocationGcResult collectClosedInvocation(boolean rootPresent, CommitState controlState,
      boolean online) {
    return collectClosedInvocation(rootPresent, false, controlState, online);
  }

  private static InvocationGcResult collectClosedInvocation(boolean rootPresent, boolean rootRetired,
      CommitState controlState, boolean online) {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var control = mock(HBaseCommitControlStore.class);
      when(retirement.controlStore()).thenReturn(control);
      when(control.read(eq(scope))).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(controlState, new byte[] {1}))));

      var transaction = TransactionId.create();
      var invocationId = InvocationId.create();
      var root = ManifestRoot.create(transaction, 1, 0, 1, 0, 0, Optional.empty());
      ByteKey identity = ByteKey.copyOf(invocationId.bytes());
      ByteKey value = ByteKey.copyOf(InvocationMessages.encode(InvocationBinding.restore(
          invocationId, DIGEST, DIGEST, transaction, 1, 0, 1,
          InvocationBinding.State.WINDOW_CLOSED, Optional.of(root.systemIdentity()),
          Optional.empty(), Optional.empty(), false)));
      ByteKey rootValue = ByteKey.copyOf(ManifestMessages.encode(root));
      var invocationEntry = new SystemRecordEntry(identity, value);
      var rootEntry = new SystemRecordEntry(root.systemIdentity(), rootValue);

      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(invocationEntry)));
      when(records.scanBucket(eq(SystemRecordType.MANIFEST), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(rootPresent ? page(rootEntry) : empty()));
      when(records.read(SystemRecordType.INVOCATION, identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(value)));
      when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope))
          .thenReturn(CompletableFuture.completedFuture(rootPresent ? Optional.of(rootValue) : Optional.empty()));
      when(retirement.readTombstone(SystemRecordType.MANIFEST, root.systemIdentity(), scope))
          .thenReturn(CompletableFuture.completedFuture(rootRetired
              ? Optional.of(new RetirementTombstone(SystemRecordType.MANIFEST, root.systemIdentity(), DIGEST,
                  1, InvocationId.create(), SystemRecordRetirement.Reason.UNREFERENCED_CLOSURE, 1, 1))
              : Optional.empty()));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(
              new SystemRecordRetirement.Outcome(true, false, 0)));

      var permit = permit(scope);
      var closure = closure(records, retirement, DIGEST, 1);
      var collected = online
          ? closure.collectOnline(SystemRecordClosure.Domain.INVOCATION, 0, Optional.empty(), Optional.empty(),
              16, permit, scope).join()
          : closure.collect(SystemRecordClosure.Domain.INVOCATION, 0, Optional.empty(),
              16, permit, scope).join();
      return new InvocationGcResult(collected, retirement, identity, value);
    }
  }

  private static CommitState controlState(long ownerEpoch) {
    return CommitState.restore(DIGEST, Optional.of("owner-" + ownerEpoch), ownerEpoch,
        50_000, 10, 0, 1, 0, 1, Optional.empty(), 0);
  }

  private record InvocationGcResult(SystemRecordClosure.Page page,
      HBaseSystemRecordStore retirement, ByteKey identity, ByteKey value) {}

  private static SystemRecordPage page(SystemRecordEntry entry) {
    return new SystemRecordPage(List.of(entry), Optional.of(entry.identity()), true, entry.value().length());
  }

  private static SystemRecordPage empty() {
    return new SystemRecordPage(List.of(), Optional.empty(), true, 0);
  }

  private static ByteKey key(int value) { return ByteKey.copyOf(new byte[] {(byte) value}); }

  private static SystemRecordEntry sealedInvocationWithMissingRoot() {
    var transaction = TransactionId.create();
    var invocationId = InvocationId.create();
    var root = ManifestRoot.create(transaction, 1, 0, 1, 0, 0, Optional.empty());
    var binding = InvocationBinding.begin(invocationId, DIGEST, DIGEST, transaction, 1, 0, 1)
        .seal(root.systemIdentity());
    return new SystemRecordEntry(ByteKey.copyOf(invocationId.bytes()),
        ByteKey.copyOf(InvocationMessages.encode(binding)));
  }

  @Test
  void resultDirectoryChecksItsCanonicalManifestRoot() {
    for (int state = 0; state < 4; state++) {
      try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
        var records = mock(SystemRecordStore.class);
        var retirement = mock(HBaseSystemRecordStore.class);
        var identity = new ResultIdentity(InvocationId.create(), TransactionId.create(), DIGEST, DIGEST, 1, 0, 1);
        var resultPage = new ResultPage(identity, 0, new byte[] {1});
        var directory = ResultDirectory.create(identity, List.of(ResultPageReference.from(resultPage)));
        var target = new SystemRecordEntry(directory.systemIdentity(), ByteKey.copyOf(ResultMessages.encode(directory)));
        var root = ManifestRoot.createWithResult(identity.transactionId(), 1, 0, 1, 0, 0,
            Optional.empty(), 0, 0, Optional.empty(), directory.reference());
        var other = ManifestRoot.create(TransactionId.create(), 1, 0, 1, 0, 0, Optional.empty());
        stubEmptyScans(records, scope);
        when(records.scanBucket(eq(SystemRecordType.RESULT), eq(0), any(), eq(1), anyLong(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(page(target)));
        when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
            CompletableFuture.completedFuture(state == 1 ? Optional.empty() : Optional.of(state == 3 ? key(9)
                : ByteKey.copyOf(ManifestMessages.encode(state == 2 ? other : root)))));
        when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
        var collected = closure(records, retirement, DIGEST, 1)
            .collect(SystemRecordClosure.Domain.RESULT, 0, Optional.empty(), 1, permit(scope), scope);
        if (state >= 2) {
          org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class, collected::join);
          org.mockito.Mockito.verify(retirement, never()).retire(any(), any(), any(), any(), any(), any());
        } else {
          var result = collected.join();
          assertEquals(state == 0 ? 1 : 0, result.pending());
          assertEquals(state == 1 ? 1 : 0, result.retired());
        }
        org.mockito.Mockito.verify(records, never()).scanBucket(
            eq(SystemRecordType.MANIFEST), anyInt(), any(), anyInt(), anyLong(), any());
      }
    }
  }

  @Test
  void resultDirectoryRootReadResumesAfterReferenceBudgetIsExhausted() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var identity = new ResultIdentity(InvocationId.create(), TransactionId.create(), DIGEST, DIGEST, 1, 0, 1);
      var resultPage = new ResultPage(identity, 0, new byte[] {1});
      var directory = ResultDirectory.create(identity, List.of(ResultPageReference.from(resultPage)));
      var target = new SystemRecordEntry(directory.systemIdentity(), ByteKey.copyOf(ResultMessages.encode(directory)));
      var root = ManifestRoot.createWithResult(identity.transactionId(), 1, 0, 1, 0, 0,
          Optional.empty(), 0, 0, Optional.empty(), directory.reference());
      when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(ManifestMessages.encode(root)))));
      ByteKey digest = ByteKey.copyOf(java.security.MessageDigest.getInstance("SHA-256").digest(target.value().bytes()));
      var checkpoint = new SystemRecordClosure.Proof(target.identity(), digest,
          SystemRecordClosure.ProofStage.MANIFEST, 0, Optional.empty(), 2, 1);
      var budget = new ClosureReferenceProof.Budget();
      budget.charge(new SystemRecordPage(List.of(), Optional.empty(), true, (48L << 20) + 1, 0, 1));
      var paused = new ClosureReferenceProof(records, 1, target, Optional.of(checkpoint), budget,
          retirement, ignored -> CompletableFuture.completedFuture(false));
      var failure = org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> paused.referenced(SystemRecordClosure.Domain.RESULT,
              SystemRecordGcTarget.prepared(identity.transactionId(), 1, 0), permit(scope), scope).join());
      assertTrue(failure.getCause() instanceof ClosureReferenceProof.Paused);
      verify(records, never()).read(eq(SystemRecordType.MANIFEST), any(), eq(scope));
      var resumed = new ClosureReferenceProof(records, 1, target,
          Optional.of(((ClosureReferenceProof.Paused) failure.getCause()).proof()),
          new ClosureReferenceProof.Budget(), retirement, ignored -> CompletableFuture.completedFuture(false));
      assertTrue(resumed.referenced(SystemRecordClosure.Domain.RESULT,
          SystemRecordGcTarget.prepared(identity.transactionId(), 1, 0), permit(scope), scope).join());
      verify(records).read(SystemRecordType.MANIFEST, root.systemIdentity(), scope);
    }
  }

  @Test
  void targetRootReadUsesBudgetAndResumesAfterExhaustion() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var transaction = TransactionId.create();
      var target = candidateEntry();
      var root = ManifestRoot.create(transaction, 1, 0, 1, 0, 0, Optional.empty());
      when(records.read(SystemRecordType.MANIFEST, root.systemIdentity(), scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(ManifestMessages.encode(root)))));
      var exhausted = new ClosureReferenceProof.Budget();
      exhausted.charge(new SystemRecordPage(List.of(), Optional.empty(), true, (48L << 20) + 1, 0, 1));
      var paused = new ClosureReferenceProof(records, 1, target, Optional.empty(), exhausted,
          retirement, ignored -> CompletableFuture.completedFuture(false));
      var decoded = new SystemRecordGcTarget(transaction, 0, 0);
      var failure = org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> paused.bounds(decoded, scope).join());
      assertTrue(failure.getCause() instanceof ClosureReferenceProof.Paused);
      verify(records, never()).read(eq(SystemRecordType.MANIFEST), any(), eq(scope));
      var firstProof = ((ClosureReferenceProof.Paused) failure.getCause()).proof();
      var priorProgress = new SystemRecordClosure.Proof(target.identity(), firstProof.digest(),
          SystemRecordClosure.ProofStage.TARGET, 0, Optional.of(key(42)), 0, 0);
      var pausedWithProgress = new ClosureReferenceProof(records, 1, target, Optional.of(priorProgress),
          exhausted, retirement, ignored -> CompletableFuture.completedFuture(false));
      var repeated = org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> pausedWithProgress.bounds(decoded, scope).join());
      assertEquals(priorProgress, ((ClosureReferenceProof.Paused) repeated.getCause()).proof());
      var remaining = new ClosureReferenceProof.Budget();
      remaining.charge(new SystemRecordPage(List.of(), Optional.empty(), true, 48L << 20, 0, 1));
      var resumed = new ClosureReferenceProof(records, 1, target,
          Optional.of(firstProof), remaining,
          retirement, ignored -> CompletableFuture.completedFuture(false));
      assertEquals(SystemRecordGcTarget.prepared(transaction, 1, 0), resumed.bounds(decoded, scope).join());
      verify(records).read(SystemRecordType.MANIFEST, root.systemIdentity(), scope);
      assertFalse(remaining.available());
    }
  }

  @Test
  void resultPageDirectoryReadUsesBudgetAndResumesAfterExhaustion() throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var identity = new ResultIdentity(InvocationId.create(), TransactionId.create(), DIGEST, DIGEST, 1, 0, 1);
      var page = new ResultPage(identity, 0, new byte[] {1});
      var directory = ResultDirectory.create(identity, List.of(ResultPageReference.from(page)));
      var target = new SystemRecordEntry(page.systemIdentity(), ByteKey.copyOf(ResultMessages.encode(page)));
      when(records.read(SystemRecordType.RESULT, directory.systemIdentity(), scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(ResultMessages.encode(directory)))));
      ByteKey digest = ByteKey.copyOf(java.security.MessageDigest.getInstance("SHA-256").digest(target.value().bytes()));
      var checkpoint = new SystemRecordClosure.Proof(target.identity(), digest,
          SystemRecordClosure.ProofStage.MANIFEST, 0, Optional.empty(), 2, 1);
      var exhausted = new ClosureReferenceProof.Budget();
      exhausted.charge(new SystemRecordPage(List.of(), Optional.empty(), true, (48L << 20) + 1, 0, 1));
      var paused = new ClosureReferenceProof(records, 1, target, Optional.of(checkpoint), exhausted,
          retirement, ignored -> CompletableFuture.completedFuture(false));
      var failure = org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class,
          () -> paused.referenced(SystemRecordClosure.Domain.RESULT,
              SystemRecordGcTarget.prepared(identity.transactionId(), 1, 0), permit(scope), scope).join());
      assertTrue(failure.getCause() instanceof ClosureReferenceProof.Paused);
      verify(records, never()).read(eq(SystemRecordType.RESULT), any(), eq(scope));
      var remaining = new ClosureReferenceProof.Budget();
      remaining.charge(new SystemRecordPage(List.of(), Optional.empty(), true, 48L << 20, 0, 1));
      var resumed = new ClosureReferenceProof(records, 1, target,
          Optional.of(((ClosureReferenceProof.Paused) failure.getCause()).proof()), remaining,
          retirement, ignored -> CompletableFuture.completedFuture(false));
      assertTrue(resumed.referenced(SystemRecordClosure.Domain.RESULT,
          SystemRecordGcTarget.prepared(identity.transactionId(), 1, 0), permit(scope), scope).join());
      verify(records).read(SystemRecordType.RESULT, directory.systemIdentity(), scope);
      assertFalse(remaining.available());
    }
  }

  @Test
  void resultPageChecksOnlyItsCanonicalDirectoryAndRejectsDifferentOrMalformedPreparations() {
    for (int state = 0; state < 4; state++) {
      try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
        var records = mock(SystemRecordStore.class);
        var retirement = mock(HBaseSystemRecordStore.class);
        var identity = new ResultIdentity(InvocationId.create(), TransactionId.create(), DIGEST, DIGEST, 1, 0, 1);
        var page = new ResultPage(identity, 0, new byte[] {1});
        var target = new SystemRecordEntry(page.systemIdentity(), ByteKey.copyOf(ResultMessages.encode(page)));
        var different = new ResultIdentity(InvocationId.create(), identity.transactionId(), DIGEST, DIGEST, 1, 0, 1);
        var directoryIdentity = state == 2 ? different : identity;
        var directory = ResultDirectory.create(directoryIdentity,
            List.of(ResultPageReference.from(new ResultPage(directoryIdentity, 0, new byte[] {1}))));
        stubEmptyScans(records, scope);
        when(records.scanBucket(eq(SystemRecordType.RESULT), eq(0), any(), anyInt(), anyLong(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(page(target)));
        when(records.read(SystemRecordType.RESULT, directory.systemIdentity(), scope)).thenReturn(
            CompletableFuture.completedFuture(state == 1 ? Optional.empty()
                : Optional.of(state == 3 ? key(9) : ByteKey.copyOf(ResultMessages.encode(directory)))));
        when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
            .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
        var collected = closure(records, retirement, DIGEST, 1)
            .collect(SystemRecordClosure.Domain.RESULT, 0, Optional.empty(), 64, permit(scope), scope);
        if (state >= 2) {
          org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.CompletionException.class, collected::join);
          org.mockito.Mockito.verifyNoInteractions(retirement);
        } else {
          var result = collected.join();
          assertEquals(state == 0 ? 1 : 0, result.pending());
          assertEquals(state == 1 ? 1 : 0, result.retired());
        }
        org.mockito.Mockito.verify(records, org.mockito.Mockito.never()).scanBucket(
            eq(SystemRecordType.RESULT), anyInt(), any(), eq(1024), anyLong(), any());
        org.mockito.Mockito.verify(records, org.mockito.Mockito.never()).scanBucket(
            eq(SystemRecordType.MANIFEST), anyInt(), any(), anyInt(), anyLong(), any());
      }
    }
  }

  @Test
  void malformedRecordAfterACompletedPrefixStillAbortsThePage() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var first = candidateEntry();
      byte[] malformedIdentity = java.util.Arrays.copyOf(
          first.identity().bytes(), first.identity().length() + 1);
      var malformed = new SystemRecordEntry(ByteKey.copyOf(malformedIdentity), key(9));
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.CANDIDATE), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordPage(List.of(first, malformed),
              Optional.of(malformed.identity()), true, 1024)));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var closure = closure(records, retirement, DIGEST, 1);
      org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.CompletionException.class,
          () -> closure.collect(SystemRecordClosure.Domain.CANDIDATE, 0, Optional.empty(), 64, permit(scope), scope).join());
      org.mockito.Mockito.verify(retirement).retire(any(), eq(first.identity()), any(), any(), any(), any());
    }
  }

  @Test
  void metadataOnlyDecisionStaysOutsideThePreviousWindowAndCollectsAfterItsReferencesDrain() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var binding = InvocationBinding.begin(InvocationId.create(), DIGEST, DIGEST,
          TransactionId.create(), 1, 4, 9);
      var decision = new CommitDecision(binding.transactionId(), binding.invocationId(),
          5, 9, 9, key(1), DIGEST, false);
      var target = new SystemRecordEntry(ByteKey.copyOf(ByteBuffer.allocate(8).putLong(5).array()),
          ByteKey.copyOf(CommitDecisionMessages.encode(decision)));
      stubEmptyScans(records, scope);
      when(records.scanBucket(eq(SystemRecordType.DECISION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(target)));
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(page(new SystemRecordEntry(
              ByteKey.copyOf(binding.invocationId().bytes()), ByteKey.copyOf(InvocationMessages.encode(binding))))));
      var closure = closure(records, retirement, DIGEST, 1);
      var permit = permit(scope);
      var previous = closure.collect(SystemRecordClosure.Domain.DECISION, 0, Optional.empty(), 16, permit, scope).join();
      assertEquals(0, previous.pending());
      assertEquals(0, previous.retired());
      org.mockito.Mockito.verifyNoInteractions(retirement);
      when(permit.safeRevision()).thenReturn(11L);
      assertEquals(1, closure.collect(SystemRecordClosure.Domain.DECISION, 0, Optional.empty(), 16,
          permit, scope).join().pending());
      when(records.scanBucket(eq(SystemRecordType.INVOCATION), eq(0), any(), anyInt(), anyLong(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(empty()));
      when(retirement.retire(any(), any(), any(), any(), any(), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(new SystemRecordRetirement.Outcome(true, false, 0)));
      var drained = closure.collect(SystemRecordClosure.Domain.DECISION, 0, Optional.empty(), 16, permit, scope).join();
      assertEquals(0, drained.pending());
      assertEquals(1, drained.retired());
    }
  }

  private static SystemRecordEntry candidateEntry() {
    var candidate = new PreparedCandidate(TransactionId.create(), 1, 0, 1, storedValue());
    return new SystemRecordEntry(candidate.systemIdentity(), ByteKey.copyOf(ManifestMessages.encode(candidate)));
  }

}
