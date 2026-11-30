package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class HBaseCommitControlStoreTest {
  private static final ByteKey FINGERPRINT = ByteKey.copyOf(new byte[32]);

  @Test
  void physicalSummaryCannotBeDroppedRewrittenOrPublishedTogetherWithAnOwnerChange() {
    var operation = InvocationId.create();
    var registries = new GcCheckpoint.RegistryBinding(FINGERPRINT, ByteKey.copyOf(new byte[16]),
        ByteKey.copyOf(new byte[16]), ByteKey.copyOf(new byte[16]));
    var state = CommitState.restore(6, FINGERPRINT, Optional.of("owner"), 3, 10_000, 100,
        50, 30, 50, 30, Optional.empty(), 10, Optional.of(registries.eventNamespace()),
        Optional.empty(), 1, true, 4, Optional.of(operation));
    var summary = new PhysicalCompactionSummary(operation, 11, 3, 4, 10, 20, 10, 20,
        registries, 2, 3, PhysicalCompactionSummary.allDomains(), FINGERPRINT);
    var sealed = state.publishPhysicalCompaction(summary);
    assertTrue(HBaseCommitControlStore.isValidPhysicalSummaryTransition(state, sealed));
    assertTrue(HBaseCommitControlStore.isValidPhysicalSummaryTransition(sealed, sealed.heartbeat("owner", 3, 20_000)));
    assertFalse(HBaseCommitControlStore.isValidPhysicalSummaryTransition(sealed,
        restoreSummary(sealed, Optional.empty(), sealed.stateVersion() + 1)));
    var changed = new PhysicalCompactionSummary(operation, 11, 3, 4, 10, 20, 10, 21,
        registries, 2, 3, PhysicalCompactionSummary.allDomains(), FINGERPRINT);
    assertFalse(HBaseCommitControlStore.isValidPhysicalSummaryTransition(sealed,
        restoreSummary(sealed, Optional.of(changed), sealed.stateVersion() + 1)));
    var nextOwner = state.claimOwner("next", 10_000, 20_000);
    var foreignEpoch = new PhysicalCompactionSummary(operation, 11, 4, 4, 10, 20, 10, 20,
        registries, 2, 3, PhysicalCompactionSummary.allDomains(), FINGERPRINT);
    assertFalse(HBaseCommitControlStore.isValidPhysicalSummaryTransition(state,
        restoreSummary(nextOwner, Optional.of(foreignEpoch), state.stateVersion() + 1)));
  }

  private static CommitState restoreSummary(CommitState state, Optional<PhysicalCompactionSummary> summary, long version) {
    return CommitState.restore(state.formatVersion(), state.profileFingerprint(), state.ownerInstance(),
        state.ownerEpoch(), state.ownerLeaseDeadlineEpochMillis(), version, state.publishedSequence(),
        state.publishedRevision(), state.finalizedSequence(), state.finalizedRevision(), state.publication(),
        state.compactRevision(), state.eventRegistryNamespace(), state.pendingEventRegistryNamespace(),
        state.eventRegistryAttempts(), state.supportsAuthorizationBarrier(), state.authorizationBarrierGeneration(),
        state.compactOperationId(), summary);
  }

  @Test
  void authorizationBarrierTransitionIsIndependentOfEventRegistryFormat() {
    var formatOne = CommitState.initial(FINGERPRINT, 7).claimOwner("owner-a", 10, 100);
    var barrierOne = formatOne.enableAuthorizationBarrier("owner-a", 1, 11);
    assertTrue(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(formatOne, barrierOne));
    assertFalse(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(
        formatOne, restoreBarrier(formatOne, 0, formatOne.stateVersion() + 1)));

    var formatFour = formatOne.upgradeAuxiliaryFormat("owner-a", 1, 11)
        .upgradeLeaseBindingFormat("owner-a", 2, 12)
        .upgradeLeaseExpiryFormat("owner-a", 3, 13);
    var barrierFour = formatFour.enableAuthorizationBarrier("owner-a", 4, 14);
    assertTrue(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(formatFour, barrierFour));
    assertTrue(barrierFour.eventRegistryNamespace().isEmpty());

    var namespace = ByteKey.copyOf(new byte[16]);
    var formatSix = formatFour.upgradeEventIndexFormat("owner-a", 4, 14)
        .reserveEventRegistry("owner-a", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner-a", 6, 16, namespace);
    var barrierSix = formatSix.enableAuthorizationBarrier("owner-a", 7, 17);

    assertTrue(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(formatSix, barrierSix));
    assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, barrierSix.formatVersion());

    var advanced = barrierSix.advanceAuthorizationBarrier("owner-a", 8, 0);
    assertTrue(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(barrierSix, advanced));

    var decreased = restoreBarrier(advanced, 0, advanced.stateVersion() + 1);
    assertFalse(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(advanced, decreased));

    var heartbeat = advanced.heartbeat("owner-a", 8, 200);
    var combinedHeartbeatAndBarrier = restoreBarrier(heartbeat, 2, heartbeat.stateVersion());
    assertFalse(HBaseCommitControlStore.isValidAuthorizationBarrierTransition(
        advanced, combinedHeartbeatAndBarrier));

    var exhausted = restoreBarrier(advanced, Long.MAX_VALUE, advanced.stateVersion() + 1);
    assertThrows(ArithmeticException.class, () -> exhausted.advanceAuthorizationBarrier(
        "owner-a", exhausted.ownerEpoch(), Long.MAX_VALUE));
  }

  private static CommitState restoreBarrier(CommitState state, long barrier, long stateVersion) {
    return CommitState.restore(state.formatVersion(), state.profileFingerprint(), state.ownerInstance(),
        state.ownerEpoch(), state.ownerLeaseDeadlineEpochMillis(), stateVersion,
        state.publishedSequence(), state.publishedRevision(), state.finalizedSequence(),
        state.finalizedRevision(), state.publication(), state.compactRevision(),
        state.eventRegistryNamespace(), state.pendingEventRegistryNamespace(),
        state.eventRegistryAttempts(), true, barrier);
  }
}
