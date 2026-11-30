package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.ManifestRoot;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.SystemRecordRetirement;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.CommitDecisionMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class InvocationWindowCloserTest {
  @Test
  void compactCannotCloseAnUnselectedSealedGraphBeforeItsProof() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var authority = mock(SystemRecordGcAuthority.class);
      var control = mock(HBaseCommitControlStore.class);
      var permit = mock(SystemRecordRetirement.Permit.class);
      var digest = ByteKey.copyOf(new byte[32]);
      var root = ManifestRoot.create(TransactionId.create(), 1, 0, 1, 0, 0, Optional.empty());
      var binding = InvocationBinding.begin(InvocationId.create(), digest, digest,
          root.transactionId(), 1, 0, 1).seal(root.systemIdentity());
      var identity = ByteKey.copyOf(binding.invocationId().bytes());
      var state = CommitState.restore(digest, Optional.of("owner"), 2, 50_000, 10,
          0, 1, 0, 1, Optional.empty(), 0);
      when(permit.safeRevision()).thenReturn(10L);
      when(permit.safeSequence()).thenReturn(10L);
      when(authority.validate(permit, scope)).thenReturn(CompletableFuture.completedFuture(List.of()));
      when(retirement.controlStore()).thenReturn(control);
      when(control.read(scope)).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(state, new byte[] {1}))));
      when(records.read(SystemRecordType.INVOCATION, identity, scope)).thenReturn(
          CompletableFuture.completedFuture(Optional.of(ByteKey.copyOf(InvocationMessages.encode(binding)))));
      var closer = new InvocationWindowCloser(records, retirement, authority,
          SystemRecordGcTestFixture.resultWindowRetention());

      var retained = assertInstanceOf(InvocationWindowCloser.Retained.class,
          closer.close(identity, permit, scope).join());
      assertEquals(InvocationWindowCloser.Skip.CLOSURE_UNPROVEN, retained.skip());
      verify(retirement, never()).transitionInvocationWindow(any(), any(), any(), any(), any(), any());
    }
  }

  @Test
  void preparingWindowClosesOnlyAfterACompetingDecisionIsDurable() {
    try (var scope = RequestScope.withTimeout(Duration.ofMinutes(1))) {
      var records = mock(SystemRecordStore.class);
      var retirement = mock(HBaseSystemRecordStore.class);
      var authority = mock(SystemRecordGcAuthority.class);
      var control = mock(HBaseCommitControlStore.class);
      var permit = mock(SystemRecordRetirement.Permit.class);
      var digest = ByteKey.copyOf(new byte[32]);
      var preparing = InvocationBinding.begin(InvocationId.create(), digest, digest,
          TransactionId.create(), 1, 0, 1);
      var identity = ByteKey.copyOf(preparing.invocationId().bytes());
      var original = ByteKey.copyOf(InvocationMessages.encode(preparing));
      var decisionKey = ByteKey.copyOf(ByteBuffer.allocate(Long.BYTES).putLong(1).array());
      var competitor = TransactionId.create();
      var root = ManifestRoot.create(competitor, 1, 0, 1, 0, 0, Optional.empty());
      var decision = CommitDecision.from(new PublicationSlot(competitor, InvocationId.create(),
          1, 0, 1, 1, 2, true, root.systemIdentity(), root.digest()));
      var state = CommitState.restore(digest, Optional.of("owner"), 2, 50_000, 10,
          1, 2, 1, 2, Optional.empty(), 0);
      var evidence = new InvocationWindowEvidence(
          ResultWindowRetention.DEFAULT_MINIMUM.toMillis(), 1_800_000).encode();
      when(permit.safeRevision()).thenReturn(10L);
      when(permit.safeSequence()).thenReturn(10L);
      when(authority.validate(permit, scope)).thenReturn(CompletableFuture.completedFuture(List.of()));
      when(retirement.controlStore()).thenReturn(control);
      when(control.read(scope)).thenReturn(CompletableFuture.completedFuture(
          Optional.of(new ControlSnapshot(state, new byte[] {1}))));
      when(records.read(SystemRecordType.INVOCATION, identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(original)));
      when(records.read(SystemRecordType.DECISION, decisionKey, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.empty()))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(
              ByteKey.copyOf(CommitDecisionMessages.encode(decision)))));
      when(retirement.readInvocationWindowEvidence(identity, scope))
          .thenReturn(CompletableFuture.completedFuture(Optional.of(evidence)));
      when(retirement.transitionInvocationWindow(eq(identity), any(), any(), eq(evidence), eq(permit), eq(scope)))
          .thenReturn(CompletableFuture.completedFuture(false))
          .thenReturn(CompletableFuture.completedFuture(true));
      var closer = new InvocationWindowCloser(records, retirement, authority,
          SystemRecordGcTestFixture.resultWindowRetention());

      var unresolved = assertInstanceOf(InvocationWindowCloser.Retained.class,
          closer.close(identity, permit, scope).join());
      assertEquals(InvocationWindowCloser.Skip.UNRESOLVED, unresolved.skip());
      verify(retirement, never()).transitionInvocationWindow(any(), any(), any(), any(), any(), any());
      var raced = assertInstanceOf(InvocationWindowCloser.Retained.class,
          closer.close(identity, permit, scope).join());
      assertEquals(InvocationWindowCloser.Skip.ROW_CHANGED, raced.skip());
      assertInstanceOf(InvocationWindowCloser.Closed.class, closer.close(identity, permit, scope).join());
      verify(retirement, times(2)).transitionInvocationWindow(
          eq(identity), eq(original), any(), eq(evidence), eq(permit), eq(scope));
    }
  }
}
