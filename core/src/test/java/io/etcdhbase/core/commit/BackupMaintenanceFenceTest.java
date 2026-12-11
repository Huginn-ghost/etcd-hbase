package io.etcdhbase.core.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class BackupMaintenanceFenceTest {
  private static final ByteKey PROFILE = ByteKey.copyOf(new byte[32]);

  @Test
  void backgroundTicketIsCountedBeforeFreezeAndCannotEnterAfterIt() {
    CommitState open = readyState();
    UUID ticketId = UUID.fromString("00000000-0000-0000-0000-000000000101");
    long admissionGeneration = open.formatVersion() < CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
        ? 1 : open.backupFenceGeneration();
    var ticket = new BackupWriterTicket(ticketId, "table-group", PROFILE,
        admissionGeneration, open.ownerInstance().orElseThrow(), open.ownerEpoch(),
        BackupWriterTicket.Kind.WATCH_UPDATE);

    CommitState admitted = open.admitBackupWriter(ticket);
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000102");
    CommitState frozen = admitted.beginBackupMaintenance(operationId);

    assertEquals(1, frozen.backupWriterTickets().size());
    assertEquals(ticket, frozen.backupWriterTickets().getFirst());
    assertEquals(frozen, frozen.beginBackupMaintenance(operationId));
    assertThrows(IllegalStateException.class, () -> frozen.admitBackupWriter(
        new BackupWriterTicket(UUID.fromString("00000000-0000-0000-0000-000000000103"),
            "table-group", PROFILE, frozen.backupFenceGeneration(),
            frozen.ownerInstance().orElseThrow(), frozen.ownerEpoch(),
            BackupWriterTicket.Kind.HISTORY_GC)));
    assertThrows(IllegalStateException.class, () -> frozen.beginBackupClosure(operationId));

    CommitState drained = frozen.releaseBackupWriter(ticketId).markBackupDraining(operationId);
    assertEquals(BackupMaintenanceFence.Phase.VERIFYING_CLOSURE,
        drained.beginBackupClosure(operationId).backupMaintenanceFence().orElseThrow().phase());
  }

  @Test
  void cutWatermarksMustMatchTheDrainedPublishedAndFinalizedState() {
    CommitState ready = readyState();
    CommitState selected = ready.publish(new PublicationSlot(
        new TransactionId(UUID.fromString("00000000-0000-0000-0000-000000000104")),
        new InvocationId(UUID.fromString("00000000-0000-0000-0000-000000000105")),
        ready.ownerEpoch(), 0, 7, 1, 8, true,
        ByteKey.copyOf(new byte[] {1}), ByteKey.copyOf(new byte[32])));
    UUID operationId = UUID.fromString("00000000-0000-0000-0000-000000000106");

    CommitState frozen = selected.beginBackupMaintenance(operationId);
    assertThrows(IllegalStateException.class, () -> frozen.beginBackupClosure(operationId));
    CommitState verifying = frozen.finalizePublication(
        new TransactionId(UUID.fromString("00000000-0000-0000-0000-000000000104")))
        .markBackupDraining(operationId).beginBackupClosure(operationId);

    assertEquals(1, verifying.publishedSequence());
    assertEquals(verifying.publishedSequence(), verifying.finalizedSequence());
    assertEquals(verifying.publishedRevision(), verifying.finalizedRevision());
    assertThrows(IllegalStateException.class, () -> verifying.establishBackupCut(operationId,
        "table-group", 0, verifying.publishedRevision(), ByteKey.copyOf(new byte[32]),
        ByteKey.copyOf(new byte[32])));
    assertThrows(IllegalStateException.class, () -> verifying.establishBackupCut(operationId,
        "table-group", verifying.publishedSequence(), verifying.publishedRevision() + 1,
        ByteKey.copyOf(new byte[32]), ByteKey.copyOf(new byte[32])));
    assertEquals(BackupMaintenanceFence.Phase.VERIFYING_CLOSURE,
        verifying.backupMaintenanceFence().orElseThrow().phase());
    assertTrue(verifying.backupMaintenanceFence().orElseThrow().cut().isEmpty());

    byte[] digestBytes = new byte[32];
    digestBytes[0] = 1;
    byte[] tokenBytes = new byte[32];
    tokenBytes[0] = 2;
    ByteKey digest = ByteKey.copyOf(digestBytes);
    ByteKey token = ByteKey.copyOf(tokenBytes);
    CommitState cut = verifying.establishBackupCut(operationId, "table-group",
        verifying.publishedSequence(), verifying.publishedRevision(), digest, token);
    var established = cut.backupMaintenanceFence().orElseThrow();
    assertEquals(BackupMaintenanceFence.Phase.CUT_ESTABLISHED, established.phase());
    var proof = established.cut().orElseThrow();
    assertEquals(verifying.backupFenceGeneration(), proof.generation());
    assertEquals(verifying.publishedSequence(), proof.sequence());
    assertEquals(verifying.finalizedSequence(), proof.sequence());
    assertEquals(verifying.publishedRevision(), proof.revision());
    assertEquals(verifying.finalizedRevision(), proof.revision());
    assertEquals(digest, proof.closureDigest());
    assertEquals(token, proof.token());
    assertThrows(IllegalStateException.class, () -> cut.admitBackupWriter(new BackupWriterTicket(
        UUID.fromString("00000000-0000-0000-0000-000000000107"), "table-group", PROFILE,
        cut.backupFenceGeneration(), cut.ownerInstance().orElseThrow(), cut.ownerEpoch(),
        BackupWriterTicket.Kind.GC)));
  }

  private static CommitState readyState() {
    var namespace = ByteKey.copyOf(new byte[16]);
    return CommitState.initial(PROFILE, 7).claimOwner("owner", 10, 100)
        .upgradeAuxiliaryFormat("owner", 1, 11)
        .upgradeLeaseBindingFormat("owner", 2, 12)
        .upgradeLeaseExpiryFormat("owner", 3, 13)
        .upgradeEventIndexFormat("owner", 4, 14)
        .reserveEventRegistry("owner", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner", 6, 16, namespace)
        .enableAuthorizationBarrier("owner", 7, 17);
  }
}
