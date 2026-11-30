package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.List;
import java.util.Optional;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class PhysicalCompactionSummaryTest {
  private static final ByteKey PROFILE = bytes(32, 1);
  private static final InvocationId OPERATION = InvocationId.create();
  private static final GcCheckpoint.RegistryBinding REGISTRIES =
      new GcCheckpoint.RegistryBinding(PROFILE, bytes(16, 2), bytes(16, 3), bytes(16, 4));

  @Test
  void encodingBindsBothTopologiesAndRejectsTruncatedForeignOrIncompleteReceipts() {
    var summary = summary(OPERATION, 11, 3, 4, REGISTRIES, bytes(32, 5));
    assertEquals(PhysicalCompactionSummary.ENCODED_BYTES, summary.encode().length());
    assertEquals(summary, PhysicalCompactionSummary.decode(summary.encode()));
    assertThrows(IllegalArgumentException.class, () -> PhysicalCompactionSummary.decode(bytes(203, 0)));
    assertThrows(IllegalArgumentException.class, () -> PhysicalCompactionSummary.decode(bytes(205, 0)));
    assertThrows(IllegalArgumentException.class, () -> PhysicalCompactionSummary.decode(bytes(204, 0)));
    assertThrows(IllegalArgumentException.class, () -> new PhysicalCompactionSummary(OPERATION,
        11, 3, 4, 10, 20, 10, 20, REGISTRIES, 2, 3, 1, bytes(32, 5)));
  }

  @Test
  void laterOperationMustDominateEveryBoundAndRegistryAndBothTopologies() {
    var target = operation(OPERATION, 10, 20, 10);
    var later = new PhysicalCompactionSummary(InvocationId.create(), 21, 4, 4,
        20, 40, 20, 40, REGISTRIES, 2, 3, PhysicalCompactionSummary.allDomains(), bytes(32, 5));
    assertTrue(later.covers(target, REGISTRIES, 2, 3));
    assertFalse(later.covers(operation(OPERATION, 21, 20, 10), REGISTRIES, 2, 3));
    assertFalse(later.covers(operation(OPERATION, 10, 41, 10), REGISTRIES, 2, 3));
    assertFalse(later.covers(operation(OPERATION, 10, 20, 21), REGISTRIES, 2, 3));
    assertFalse(later.covers(target, REGISTRIES, 3, 2));
    var replacement = new GcCheckpoint.RegistryBinding(PROFILE, REGISTRIES.kvIdentity(),
        REGISTRIES.eventIdentity(), bytes(16, 9));
    assertFalse(later.covers(target, replacement, 2, 3));
  }

  @Test
  void equalGenerationCannotCoverAnotherOperation() {
    var summary = summary(OPERATION, 11, 3, 4, REGISTRIES, bytes(32, 5));
    assertTrue(summary.covers(operation(OPERATION, 10, 20, 10), REGISTRIES, 2, 3));
    assertFalse(summary.covers(operation(InvocationId.create(), 10, 20, 10), REGISTRIES, 2, 3));
  }

  @Test
  void publishingPreservesPublicationAndLogicalStateAndSurvivesTakeoverAndLaterSelection() {
    var state = state();
    var transaction = TransactionId.create();
    var slot = new PublicationSlot(transaction, InvocationId.create(), 3, 50, 30, 51, 30,
        false, bytes(1, 1), bytes(32, 1));
    var publishing = state.publish(slot);
    var summary = summary(OPERATION, 11, 3, 4, REGISTRIES, bytes(32, 5));
    var confirmed = publishing.publishPhysicalCompaction(summary);
    assertEquals(publishing.stateVersion() + 1, confirmed.stateVersion());
    assertEquals(publishing.publication(), confirmed.publication());
    assertEquals(publishing.publishedSequence(), confirmed.publishedSequence());
    assertEquals(publishing.publishedRevision(), confirmed.publishedRevision());
    assertEquals(publishing.finalizedSequence(), confirmed.finalizedSequence());
    assertEquals(publishing.authorizationBarrierGeneration(), confirmed.authorizationBarrierGeneration());
    assertEquals(Optional.of(summary), confirmed.heartbeat("owner", 3, 20_000).physicalCompactionSummary());
    assertEquals(Optional.of(summary), confirmed.advanceAuthorizationBarrier("owner", 3, 4).physicalCompactionSummary());
    var successor = confirmed.finalizePublication(transaction).claimOwner("next", 10_000, 20_000)
        .selectCompaction(20, InvocationId.create());
    assertEquals(Optional.of(summary), successor.physicalCompactionSummary());
    assertTrue(summary.covers(operation(OPERATION, 10, 20, 10), REGISTRIES, 2, 3));
  }

  @Test
  void staleOwnerAuthorizationOperationOrNamespaceCannotPublish() {
    var foreignNamespace = new GcCheckpoint.RegistryBinding(PROFILE, REGISTRIES.kvIdentity(),
        REGISTRIES.eventIdentity(), bytes(16, 8));
    for (var invalid : List.of(
        summary(OPERATION, 11, 2, 4, REGISTRIES, bytes(32, 5)),
        summary(OPERATION, 11, 3, 3, REGISTRIES, bytes(32, 5)),
        summary(InvocationId.create(), 11, 3, 4, REGISTRIES, bytes(32, 5)),
        summary(OPERATION, 11, 3, 4, foreignNamespace, bytes(32, 5)))) {
      assertThrows(IllegalArgumentException.class, () -> state().publishPhysicalCompaction(invalid));
    }
  }

  @Test
  void anOperationSummaryCannotBeChangedOrRegressAfterPublication() {
    var confirmed = state().publishPhysicalCompaction(summary(OPERATION, 11, 3, 4, REGISTRIES, bytes(32, 5)));
    assertThrows(IllegalArgumentException.class, () -> confirmed.publishPhysicalCompaction(
        summary(OPERATION, 11, 3, 4, REGISTRIES, bytes(32, 6))));
    assertThrows(IllegalArgumentException.class, () -> confirmed.publishPhysicalCompaction(
        summary(OPERATION, 10, 3, 4, REGISTRIES, bytes(32, 5))));
    assertThrows(IllegalArgumentException.class, () -> state().publishPhysicalCompaction(
        new PhysicalCompactionSummary(OPERATION, 11, 3, 4, 10, 20, 10, 51, REGISTRIES,
            2, 3, PhysicalCompactionSummary.allDomains(), bytes(32, 5))));
  }

  private static CommitState state() {
    return CommitState.restore(6, PROFILE, Optional.of("owner"), 3, 10_000, 100,
        50, 30, 50, 30, Optional.empty(), 10, Optional.of(REGISTRIES.eventNamespace()),
        Optional.empty(), 1, true, 4, Optional.of(OPERATION));
  }

  private static PhysicalCompactionSummary summary(InvocationId id, long generation, long epoch,
      long authorization, GcCheckpoint.RegistryBinding registries, ByteKey digest) {
    return new PhysicalCompactionSummary(id, generation, epoch, authorization, 10, 20, 10, 20,
        registries, 2, 3, PhysicalCompactionSummary.allDomains(), digest);
  }

  private static CompactionOperation operation(InvocationId id, long revision, long sequence, long version) {
    return new CompactionOperation(id, bytes(32, 1), bytes(32, 1), PROFILE, revision, 30, 3,
        sequence, version, bytes(32, 1), CompactionOperation.Stage.LOGICAL);
  }

  private static ByteKey bytes(int length, int value) {
    var bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return ByteKey.copyOf(bytes);
  }
}
