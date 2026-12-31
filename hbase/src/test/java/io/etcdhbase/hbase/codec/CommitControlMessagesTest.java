package io.etcdhbase.hbase.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.BackupWriterTicket.InvalidRecordException;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.hbase.storage.proto.CommitProtos;
import java.util.UUID;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class CommitControlMessagesTest {
  private static final int MAX_MANIFEST_ROOT_BYTES = 8192;
  private static final ByteKey FINGERPRINT = ByteKey.copyOf(new byte[32]);
  private static final TransactionId TXN =
      new TransactionId(UUID.fromString("00000000-0000-0000-0000-000000000011"));
  private static final InvocationId INVOCATION =
      new InvocationId(UUID.fromString("00000000-0000-0000-0000-000000000012"));

  @Test
  void physicalSummaryRoundTripsWithoutWeakeningStrictControlDecoding() throws Exception {
    var registries = new GcCheckpoint.RegistryBinding(FINGERPRINT, ByteKey.copyOf(new byte[16]),
        ByteKey.copyOf(new byte[16]), ByteKey.copyOf(new byte[16]));
    var state = CommitState.restore(6, FINGERPRINT, Optional.of("owner"), 3, 10_000, 100,
        50, 30, 50, 30, Optional.empty(), 10, Optional.of(registries.eventNamespace()),
        Optional.empty(), 1, true, 4, Optional.of(INVOCATION));
    assertFalse(CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(state))
        .hasPhysicalCompactionSummary());
    var summary = new PhysicalCompactionSummary(INVOCATION, 11, 3, 4, 10, 20, 10, 20,
        registries, 2, 3, PhysicalCompactionSummary.allDomains(), FINGERPRINT);
    var sealed = state.publishPhysicalCompaction(summary);
    assertStateEquals(sealed, roundTrip(sealed));
    var wire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(sealed));
    assertTrue(wire.hasPhysicalCompactionSummary());
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        wire.toBuilder().clearCompactOperationId().build().toByteArray()));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        wire.toBuilder().setPhysicalCompactionSummary(ByteString.EMPTY).build().toByteArray()));
    var beyondControl = new PhysicalCompactionSummary(INVOCATION, 11, 3, 4, 10, 20, 10, 51,
        registries, 2, 3, PhysicalCompactionSummary.allDomains(), FINGERPRINT);
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(wire.toBuilder()
        .setPhysicalCompactionSummary(ByteString.copyFrom(beyondControl.encode().bytes())).build().toByteArray()));
  }

  @Test
  void auxiliaryControlFormatRoundTripsWithoutChangingLegacyBytes() throws Exception {
    var legacy = CommitState.initial(FINGERPRINT, 5).claimOwner("owner-a", 10, 100);
    var upgraded = legacy.upgradeAuxiliaryFormat("owner-a", 1, 11);
    var bindingEnabled = upgraded.upgradeLeaseBindingFormat("owner-a", 2, 12);
    var expiryEnabled = bindingEnabled.upgradeLeaseExpiryFormat("owner-a", 3, 13);
    var eventIndexEnabled = expiryEnabled.upgradeEventIndexFormat("owner-a", 4, 14);
    var namespace = ByteKey.copyOf(new byte[16]);
    var registryReserved = eventIndexEnabled.reserveEventRegistry("owner-a", 5, 15, namespace);
    var registryEnabled = registryReserved.upgradeEventRegistryFormat("owner-a", 6, 16, namespace);
    var barrierEnabled = registryEnabled.enableAuthorizationBarrier("owner-a", 7, 17);
    var oldWire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(legacy));
    var newWire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(upgraded));
    var bindingWire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(bindingEnabled));
    var expiryWire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(expiryEnabled));
    assertEquals(1, oldWire.getFormatVersion());
    assertEquals(2, newWire.getFormatVersion());
    assertStateEquals(upgraded, roundTrip(upgraded));
    assertEquals(3, bindingWire.getFormatVersion());
    assertStateEquals(bindingEnabled, roundTrip(bindingEnabled));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        expiryWire.toBuilder().setFormatVersion(6).build().toByteArray()));
    assertEquals(4, expiryWire.getFormatVersion());
    assertStateEquals(expiryEnabled, roundTrip(expiryEnabled));
    assertStateEquals(eventIndexEnabled, roundTrip(eventIndexEnabled));
    assertStateEquals(registryReserved, roundTrip(registryReserved));
    assertStateEquals(registryEnabled, roundTrip(registryEnabled));
    var barrierWire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(barrierEnabled));
    assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION, barrierWire.getFormatVersion());
    assertTrue(barrierWire.hasAuthorizationBarrierGeneration());
    assertEquals(0, barrierWire.getAuthorizationBarrierGeneration());
    assertStateEquals(barrierEnabled, roundTrip(barrierEnabled));
    var withoutBarrier = CommitControlMessages.decode(
        barrierWire.toBuilder().clearAuthorizationBarrierGeneration().build().toByteArray());
    assertFalse(withoutBarrier.supportsAuthorizationBarrier());
    assertEquals(0, withoutBarrier.authorizationBarrierGeneration());
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        barrierWire.toBuilder().setAuthorizationBarrierGeneration(-1).build().toByteArray()));
    var barrierWithoutRegistry = CommitState.initial(FINGERPRINT, 1)
        .claimOwner("owner-a", 10, 100).enableAuthorizationBarrier("owner-a", 1, 11);
    assertEquals(CommitState.FORMAT_VERSION, barrierWithoutRegistry.formatVersion());
    assertTrue(roundTrip(barrierWithoutRegistry).supportsAuthorizationBarrier());
    assertTrue(roundTrip(barrierWithoutRegistry).eventRegistryNamespace().isEmpty());
    assertFalse(oldWire.hasAuthorizationBarrierGeneration());
    var registryWire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(registryEnabled));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        registryWire.toBuilder().clearEventRegistryNamespace().build().toByteArray()));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        registryWire.toBuilder().setEventRegistryNamespace(ByteString.copyFrom(new byte[15])).build().toByteArray()));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        registryWire.toBuilder().setFormatVersion(5).build().toByteArray()));
  }

  @Test
  void compactIdentitySurvivesOwnerPublicationAndAuthorizationUpdates() throws Exception {
    var selected = CommitState.initial(FINGERPRINT, 5).claimOwner("owner-a", 10, 100)
        .selectCompaction(3, INVOCATION);
    assertEquals(java.util.Optional.of(INVOCATION), roundTrip(selected).compactOperationId());
    assertStateEquals(selected, roundTrip(selected));
    assertStateEquals(selected.heartbeat("owner-a", 1, 200),
        roundTrip(selected.heartbeat("owner-a", 1, 200)));
    var takeover = selected.claimOwner("owner-b", 101, 200);
    assertEquals(java.util.Optional.of(INVOCATION), roundTrip(takeover).compactOperationId());
    var next = new PublicationSlot(TXN, INVOCATION, 2, 0, 5, 1, 6, true,
        ByteKey.copyOf(new byte[] {1}), FINGERPRINT);
    var finalized = takeover.publish(next).finalizePublication(TXN);
    assertEquals(java.util.Optional.of(INVOCATION), roundTrip(finalized).compactOperationId());
    var barrier = selected.enableAuthorizationBarrier("owner-a", 1, 20);
    assertStateEquals(barrier, roundTrip(barrier));
    var wire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(selected));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(
        wire.toBuilder().setCompactOperationId(ByteString.copyFrom(new byte[15])).build().toByteArray()));
    assertFalse(CommitProtos.CommitControlState.parseFrom(
        CommitControlMessages.encode(CommitState.initial(FINGERPRINT, 5))).hasCompactOperationId());
  }

  @Test
  void initialAndPendingPublicationStatesRoundTrip() {
    CommitState initial = CommitState.initial(FINGERPRINT, 5);
    assertStateEquals(initial, roundTrip(initial));
    CommitState pending = CommitState.initial(FINGERPRINT, 5)
        .claimOwner("owner-a", 10, 100)
        .publish(slot(0, 5, true, new byte[] {1, 2, 3}));
    assertStateEquals(pending, roundTrip(pending));
  }

  @Test
  void authorizationBarrierPresenceIsIndependentOfControlFormatAndEventRegistry() {
    var formatFour = CommitState.initial(FINGERPRINT, 1).claimOwner("owner-a", 10, 100)
        .upgradeAuxiliaryFormat("owner-a", 1, 11)
        .upgradeLeaseBindingFormat("owner-a", 2, 12)
        .upgradeLeaseExpiryFormat("owner-a", 3, 13)
        .enableAuthorizationBarrier("owner-a", 4, 14);

    var restored = roundTrip(formatFour);

    assertEquals(CommitState.LEASE_EXPIRY_FORMAT_VERSION, restored.formatVersion());
    assertTrue(restored.supportsAuthorizationBarrier());
    assertTrue(restored.eventRegistryNamespace().isEmpty());
    assertStateEquals(formatFour, restored);
  }

  @Test
  void backupFenceAndWriterTicketsRoundTripWhileLegacyFormatsStayUnchanged() throws Exception {
    var namespace = ByteKey.copyOf(new byte[16]);
    var ready = CommitState.initial(FINGERPRINT, 7).claimOwner("owner-a", 10, 100)
        .upgradeAuxiliaryFormat("owner-a", 1, 11)
        .upgradeLeaseBindingFormat("owner-a", 2, 12)
        .upgradeLeaseExpiryFormat("owner-a", 3, 13)
        .upgradeEventIndexFormat("owner-a", 4, 14)
        .reserveEventRegistry("owner-a", 5, 15, namespace)
        .upgradeEventRegistryFormat("owner-a", 6, 16, namespace)
        .enableAuthorizationBarrier("owner-a", 7, 17);
    var ticket = new BackupWriterTicket(UUID.fromString("00000000-0000-0000-0000-000000000058"),
        "test-group", FINGERPRINT, 1, "owner-a", ready.ownerEpoch(), BackupWriterTicket.Kind.OWNER_MUTATION);
    var admitted = ready.admitBackupWriter(ticket);
    var operationId = UUID.fromString("00000000-0000-0000-0000-000000000057");
    var fenced = admitted.beginBackupMaintenance(operationId);

    assertStateEquals(fenced, roundTrip(fenced));
    var wire = CommitProtos.CommitControlState.parseFrom(CommitControlMessages.encode(fenced));
    assertEquals(CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION, wire.getFormatVersion());
    assertTrue(wire.hasBackupMaintenance());
    assertEquals(1, wire.getBackupWriterTicketsCount());
    assertEquals(operationId.toString(), roundTrip(fenced)
        .backupMaintenanceFence().orElseThrow().operationId().toString());
    assertEquals(ticket, roundTrip(fenced).backupWriterTickets().getFirst());
    var blocked = fenced.blockBackupMaintenance(operationId, "CLOSURE_PROOF_UNAVAILABLE");
    assertStateEquals(blocked, roundTrip(blocked));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(wire.toBuilder()
        .setBackupMaintenance(wire.getBackupMaintenance().toBuilder().clearOwnerEpoch()).build().toByteArray()));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(wire.toBuilder()
        .setBackupWriterTickets(0, wire.getBackupWriterTickets(0).toBuilder()
            .setProfileFingerprint(ByteString.copyFrom(new byte[31])))
        .build().toByteArray()));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(wire.toBuilder()
        .setBackupMaintenance(wire.getBackupMaintenance().toBuilder()
            .setPhase(CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_CUT_ESTABLISHED)
            .setCutSequence(0).setCutRevision(7)).build().toByteArray()));
  }

  @Test
  void corruptWriterTicketsKeepTheirReasonAcrossControlDecoding() throws Exception {
    var state = CommitState.restore(CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION, FINGERPRINT,
        Optional.of("owner"), 3, 10_000, 100, 50, 30, 50, 30, Optional.empty(), 10,
        Optional.of(ByteKey.copyOf(new byte[16])), Optional.empty(), 1, true, 4,
        Optional.of(INVOCATION), Optional.empty(), Optional.empty(), java.util.List.of(), 1);
    var ticket = new BackupWriterTicket(UUID.randomUUID(), "group", FINGERPRINT, 1,
        "owner", 3, BackupWriterTicket.Kind.GC);
    var wire = CommitProtos.CommitControlState.parseFrom(
        CommitControlMessages.encode(state.admitBackupWriter(ticket)));
    var original = wire.getBackupWriterTickets(0);
    assertInvalidTicket(wire.toBuilder().addBackupWriterTickets(original), InvalidRecordException.Reason.DUPLICATE);
    assertInvalidTicket(wire.toBuilder().addAllBackupWriterTickets(
        java.util.Collections.nCopies(CommitState.MAX_BACKUP_WRITER_TICKETS, original)),
        InvalidRecordException.Reason.LIMIT);
    assertInvalidTicket(wire.toBuilder().addBackupWriterTickets(original.toBuilder()
        .setTicketId(ByteString.copyFrom(new byte[16])).setTableGroupId("other")),
        InvalidRecordException.Reason.MIXED_GROUPS);
    assertInvalidTicket(wire.toBuilder().setBackupWriterTickets(0, original.toBuilder()
        .setGeneration(2)), InvalidRecordException.Reason.FUTURE_GENERATION);
    assertInvalidTicket(wire.toBuilder().setBackupWriterTickets(0, original.toBuilder()
        .setOwnerEpoch(4)), InvalidRecordException.Reason.FUTURE_EPOCH);
    byte[] other = new byte[32];
    other[0] = 1;
    assertInvalidTicket(wire.toBuilder().setBackupWriterTickets(0, original.toBuilder()
        .setProfileFingerprint(ByteString.copyFrom(other))), InvalidRecordException.Reason.PROFILE);
  }

  private static void assertInvalidTicket(CommitProtos.CommitControlState.Builder wire,
      InvalidRecordException.Reason expected) {
    var failure = assertThrows(IllegalArgumentException.class,
        () -> CommitControlMessages.decode(wire.build().toByteArray()));
    assertEquals(expected, assertInstanceOf(InvalidRecordException.class, failure.getCause()).reason());
  }

  @Test
  void missingRequiredFieldsAndCorruptNestedValuesAreRejected() throws Exception {
    byte[] missingFields = CommitProtos.CommitControlState.newBuilder()
        .setFormatVersion(CommitState.FORMAT_VERSION).build().toByteArray();
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(missingFields));

    CommitProtos.CommitControlState valid = CommitProtos.CommitControlState.parseFrom(
        CommitControlMessages.encode(CommitState.initial(FINGERPRINT, 5)));
    byte[] badFingerprint = valid.toBuilder()
        .setProfileFingerprint(ByteString.copyFrom(new byte[31])).build().toByteArray();
    assertThrows(IllegalArgumentException.class,
        () -> CommitControlMessages.decode(badFingerprint));

    byte[] unknownField = valid.toBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
        .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build())
        .build().toByteArray();
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.decode(unknownField));

    CommitState pending = CommitState.initial(FINGERPRINT, 5)
        .claimOwner("owner-a", 10, 100)
        .publish(slot(0, 5, true, new byte[] {1}));
    CommitProtos.CommitControlState withBadSlot = CommitProtos.CommitControlState.parseFrom(
        CommitControlMessages.encode(pending));
    CommitProtos.PublicationSlot missingSlotField = withBadSlot.getPublication().toBuilder()
        .clearManifestDigest().build();
    byte[] missingNestedField = withBadSlot.toBuilder().setPublication(missingSlotField)
        .build().toByteArray();
    assertThrows(IllegalArgumentException.class,
        () -> CommitControlMessages.decode(missingNestedField));
  }

  @Test
  void manifestRootAcceptsItsMaximumAndRejectsTheNextByte() throws Exception {
    CommitState maximumRoot = CommitState.initial(FINGERPRINT, 5)
        .claimOwner("owner-a", 10, 100)
        .publish(slot(0, 5, true, new byte[MAX_MANIFEST_ROOT_BYTES]));
    assertStateEquals(maximumRoot, roundTrip(maximumRoot));

    CommitState oversizedRoot = CommitState.initial(FINGERPRINT, 5)
        .claimOwner("owner-a", 10, 100)
        .publish(slot(0, 5, true, new byte[MAX_MANIFEST_ROOT_BYTES + 1]));
    assertThrows(IllegalArgumentException.class, () -> CommitControlMessages.encode(oversizedRoot));

    CommitProtos.CommitControlState valid = CommitProtos.CommitControlState.parseFrom(
        CommitControlMessages.encode(maximumRoot));
    CommitProtos.PublicationSlot oversizedSlot = valid.getPublication().toBuilder()
        .setManifestRoot(ByteString.copyFrom(new byte[MAX_MANIFEST_ROOT_BYTES + 1])).build();
    byte[] oversizedInput = valid.toBuilder().setPublication(oversizedSlot).build().toByteArray();
    assertThrows(IllegalArgumentException.class,
        () -> CommitControlMessages.decode(oversizedInput));
  }

  @Test
  void decoderRejectsControlMessagesAboveTheByteLimit() {
    assertThrows(IllegalArgumentException.class,
        () -> CommitControlMessages.decode(new byte[CommitControlMessages.MAX_CONTROL_BYTES + 1]));
  }

  private static CommitState roundTrip(CommitState expected) {
    return CommitControlMessages.decode(CommitControlMessages.encode(expected));
  }

  private static void assertStateEquals(CommitState expected, CommitState actual) {
    assertEquals(expected.formatVersion(), actual.formatVersion());
    assertEquals(expected.profileFingerprint(), actual.profileFingerprint());
    assertEquals(expected.ownerInstance(), actual.ownerInstance());
    assertEquals(expected.ownerEpoch(), actual.ownerEpoch());
    assertEquals(expected.ownerLeaseDeadlineEpochMillis(), actual.ownerLeaseDeadlineEpochMillis());
    assertEquals(expected.stateVersion(), actual.stateVersion());
    assertEquals(expected.publishedSequence(), actual.publishedSequence());
    assertEquals(expected.publishedRevision(), actual.publishedRevision());
    assertEquals(expected.finalizedSequence(), actual.finalizedSequence());
    assertEquals(expected.finalizedRevision(), actual.finalizedRevision());
    assertEquals(expected.publication(), actual.publication());
    assertEquals(expected.compactRevision(), actual.compactRevision());
    assertEquals(expected.compactOperationId(), actual.compactOperationId());
    assertEquals(expected.physicalCompactionSummary(), actual.physicalCompactionSummary());
    assertEquals(expected.eventRegistryNamespace(), actual.eventRegistryNamespace());
    assertEquals(expected.pendingEventRegistryNamespace(), actual.pendingEventRegistryNamespace());
    assertEquals(expected.eventRegistryAttempts(), actual.eventRegistryAttempts());
    assertEquals(expected.supportsAuthorizationBarrier(), actual.supportsAuthorizationBarrier());
    assertEquals(expected.authorizationBarrierGeneration(), actual.authorizationBarrierGeneration());
    assertEquals(expected.backupMaintenanceFence(), actual.backupMaintenanceFence());
    assertEquals(expected.backupWriterTickets(), actual.backupWriterTickets());
    assertEquals(expected.backupFenceGeneration(), actual.backupFenceGeneration());
  }

  private static PublicationSlot slot(long baseSequence, long baseRevision,
      boolean containsKeyChanges, byte[] manifestRoot) {
    return new PublicationSlot(TXN, INVOCATION, 1, baseSequence, baseRevision,
        baseSequence + 1, baseRevision + (containsKeyChanges ? 1 : 0), containsKeyChanges,
        ByteKey.copyOf(manifestRoot), ByteKey.copyOf(new byte[32]));
  }
}
