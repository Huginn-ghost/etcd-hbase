package io.etcdhbase.hbase.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class HBaseCommitControlStoreTest {
  private static final ByteKey FINGERPRINT = ByteKey.copyOf(new byte[32]);

  @Test
  void backupStateInvariantAllowsOrdinaryPreMaintenanceFormatUpgrades() {
    var initial = CommitState.initial(FINGERPRINT, 7).claimOwner("owner", 10, 100);
    var auxiliary = initial.upgradeAuxiliaryFormat("owner", 1, 11);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(initial, auxiliary));

    var bindings = auxiliary.upgradeLeaseBindingFormat("owner", 2, 12);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(auxiliary, bindings));
    var expiry = bindings.upgradeLeaseExpiryFormat("owner", 3, 13);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(bindings, expiry));
    var index = expiry.upgradeEventIndexFormat("owner", 4, 14);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(expiry, index));

    var namespace = ByteKey.copyOf(new byte[16]);
    var pending = index.reserveEventRegistry("owner", 5, 15, namespace);
    var registry = pending.upgradeEventRegistryFormat("owner", 6, 16, namespace);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(pending, registry));

    var fenced = registry.enableAuthorizationBarrier("owner", 7, 17);
    var maintenance = fenced.beginBackupMaintenance(UUID.fromString(
        "00000000-0000-0000-0000-000000000057"));
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(fenced, maintenance));
  }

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

  @Test
  void legacyFormatUpgradesPreserveTheUninitializedBackupFenceState() {
    var state = CommitState.initial(FINGERPRINT, 1).claimOwner("owner", 1, 10_000);
    var auxiliary = state.upgradeAuxiliaryFormat("owner", state.ownerEpoch(), 2);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(state, auxiliary));

    var leaseBindings = auxiliary.upgradeLeaseBindingFormat("owner", auxiliary.ownerEpoch(), 3);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(auxiliary, leaseBindings));

    var leaseExpiry = leaseBindings.upgradeLeaseExpiryFormat("owner", leaseBindings.ownerEpoch(), 4);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(leaseBindings, leaseExpiry));

    var eventIndex = leaseExpiry.upgradeEventIndexFormat("owner", leaseExpiry.ownerEpoch(), 5);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(leaseExpiry, eventIndex));

    var namespace = ByteKey.copyOf(new byte[16]);
    var registryReserved = eventIndex.reserveEventRegistry("owner", eventIndex.ownerEpoch(), 6, namespace);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(eventIndex, registryReserved));

    var eventRegistry = registryReserved.upgradeEventRegistryFormat(
        "owner", registryReserved.ownerEpoch(), 7, namespace);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(registryReserved, eventRegistry));
  }

  @Test
  void backupTicketAndFreezeTransitionsShareOneControlCasOrder() {
    var observed = backupReadyState();
    var ticket = new BackupWriterTicket(UUID.fromString("00000000-0000-0000-0000-000000000058"),
        "group-a", FINGERPRINT, 1, "owner", observed.ownerEpoch(), BackupWriterTicket.Kind.OWNER_MUTATION);
    var admitted = observed.admitBackupWriter(ticket);
    assertTrue(HBaseCommitControlStore.ticketsMatchTableGroup(admitted, "group-a"));
    assertFalse(HBaseCommitControlStore.ticketsMatchTableGroup(admitted, "other-group"));
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(observed, admitted));

    var operationId = UUID.fromString("00000000-0000-0000-0000-000000000057");
    var frozen = admitted.beginBackupMaintenance(operationId);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(admitted, frozen));
    assertEquals(1, frozen.backupWriterTickets().size());
    assertFalse(HBaseCommitControlStore.isValidBackupMaintenanceTransition(frozen, admitted));

    var drained = frozen.releaseBackupWriter(ticket.ticketId());
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(frozen, drained));
    var draining = drained.markBackupDraining(operationId);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(drained, draining));
    var verifying = draining.beginBackupClosure(operationId);
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(draining, verifying));
    var blocked = verifying.blockBackupMaintenance(operationId, "CLOSURE_UNPROVEN");
    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(verifying, blocked));

    var forgedCut = CommitState.restore(blocked.formatVersion(),
        blocked.profileFingerprint(), blocked.ownerInstance(), blocked.ownerEpoch(),
        blocked.ownerLeaseDeadlineEpochMillis(), blocked.stateVersion() + 1,
        blocked.publishedSequence(), blocked.publishedRevision(), blocked.finalizedSequence(),
        blocked.finalizedRevision(), blocked.publication(), blocked.compactRevision(),
        blocked.eventRegistryNamespace(), blocked.pendingEventRegistryNamespace(),
        blocked.eventRegistryAttempts(), blocked.supportsAuthorizationBarrier(),
        blocked.authorizationBarrierGeneration(), blocked.compactOperationId(),
        blocked.physicalCompactionSummary(), Optional.of(new BackupMaintenanceFence(operationId,
            blocked.backupFenceGeneration(), "owner", blocked.ownerEpoch(),
            BackupMaintenanceFence.Phase.CUT_ESTABLISHED,
            Optional.of(new BackupMaintenanceFence.Cut("table-group", FINGERPRINT,
                blocked.backupFenceGeneration(), 0, 7, FINGERPRINT, FINGERPRINT)), "")), List.of(),
        blocked.backupFenceGeneration());
    assertFalse(HBaseCommitControlStore.isValidBackupMaintenanceTransition(blocked, forgedCut),
        "a structurally valid decoded cut cannot bypass the persisted phase transition");
  }

  @Test
  void selectedPublicationTicketRebindIsAnExactSameCountControlTransition() {
    var initial = backupReadyState();
    var invocation = new io.etcdhbase.core.commit.InvocationId(UUID.fromString(
        "00000000-0000-0000-0000-0000000000a1"));
    UUID ticketId = io.etcdhbase.core.commit.BackupWriterTicketWork.ticketIdForInvocation(invocation);
    var oldTicket = new BackupWriterTicket(ticketId, "group-a", FINGERPRINT,
        writerAdmissionGeneration(initial), "owner", initial.ownerEpoch(),
        BackupWriterTicket.Kind.OWNER_MUTATION);
    var selected = initial.admitBackupWriter(oldTicket).publish(new io.etcdhbase.core.commit.PublicationSlot(
        new io.etcdhbase.core.commit.TransactionId(UUID.fromString(
            "00000000-0000-0000-0000-0000000000a2")), invocation, initial.ownerEpoch(),
        0, 7, 1, 8, true, FINGERPRINT, FINGERPRINT)).claimOwner("next", 100, 200);
    var newTicket = new BackupWriterTicket(ticketId, "group-a", FINGERPRINT,
        selected.backupFenceGeneration(), "next", selected.ownerEpoch(), BackupWriterTicket.Kind.OWNER_MUTATION);
    var recovered = selected.rebindSelectedPublicationWriter(newTicket);

    assertTrue(HBaseCommitControlStore.isValidBackupMaintenanceTransition(selected, recovered));
    assertEquals(1, recovered.backupWriterTickets().size());
    assertFalse(HBaseCommitControlStore.isValidBackupMaintenanceTransition(selected,
        recovered.releaseBackupWriter(ticketId)));

    var forgedTicket = new BackupWriterTicket(ticketId, "group-a", FINGERPRINT,
        selected.backupFenceGeneration(), "unrelated-owner", selected.ownerEpoch(),
        BackupWriterTicket.Kind.OWNER_MUTATION);
    var forgedRebind = CommitState.restore(selected.formatVersion(), selected.profileFingerprint(),
        selected.ownerInstance(), selected.ownerEpoch(), selected.ownerLeaseDeadlineEpochMillis(),
        selected.stateVersion() + 1, selected.publishedSequence(), selected.publishedRevision(),
        selected.finalizedSequence(), selected.finalizedRevision(), selected.publication(),
        selected.compactRevision(), selected.eventRegistryNamespace(),
        selected.pendingEventRegistryNamespace(), selected.eventRegistryAttempts(),
        selected.supportsAuthorizationBarrier(), selected.authorizationBarrierGeneration(),
        selected.compactOperationId(), selected.physicalCompactionSummary(),
        selected.backupMaintenanceFence(), List.of(forgedTicket), selected.backupFenceGeneration());
    assertFalse(HBaseCommitControlStore.isValidBackupMaintenanceTransition(selected, forgedRebind));
  }

  private static CommitState backupReadyState() {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(FINGERPRINT, 7).claimOwner("owner", 10, 100)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }

  private static long writerAdmissionGeneration(CommitState state) {
    return state.formatVersion() < CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
        ? 1 : state.backupFenceGeneration();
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
