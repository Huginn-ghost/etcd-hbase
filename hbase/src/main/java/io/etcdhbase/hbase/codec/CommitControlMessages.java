package io.etcdhbase.hbase.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.BackupWriterTicket;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.hbase.storage.proto.CommitProtos;
import java.util.Optional;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.nio.ByteBuffer;

/** Strict codec for the bounded, single-row M2 commit control state. */
public final class CommitControlMessages {
  public static final int MAX_CONTROL_BYTES = 64 * 1024;
  private static final int FINGERPRINT_BYTES = 32;
  private static final int MAX_MANIFEST_ROOT_BYTES = 8192;

  private CommitControlMessages() {}

  public static byte[] encode(CommitState state) {
    var builder = CommitProtos.CommitControlState.newBuilder()
        .setFormatVersion(state.formatVersion())
        .setProfileFingerprint(ByteString.copyFrom(state.profileFingerprint().bytes()))
        .setOwnerEpoch(state.ownerEpoch())
        .setOwnerLeaseDeadlineEpochMillis(state.ownerLeaseDeadlineEpochMillis())
        .setStateVersion(state.stateVersion())
        .setPublishedSequence(state.publishedSequence())
        .setPublishedRevision(state.publishedRevision())
        .setFinalizedSequence(state.finalizedSequence())
        .setFinalizedRevision(state.finalizedRevision())
        .setCompactRevision(state.compactRevision());
    state.compactOperationId().ifPresent(value ->
        builder.setCompactOperationId(ByteString.copyFrom(value.bytes())));
    state.physicalCompactionSummary().ifPresent(value ->
        builder.setPhysicalCompactionSummary(ByteString.copyFrom(value.encode().bytes())));
    state.ownerInstance().ifPresent(builder::setOwnerInstance);
    state.publication().ifPresent(slot -> builder.setPublication(encode(slot)));
    state.eventRegistryNamespace().ifPresent(value -> builder.setEventRegistryNamespace(ByteString.copyFrom(value.bytes())));
    state.pendingEventRegistryNamespace().ifPresent(value ->
        builder.setPendingEventRegistryNamespace(ByteString.copyFrom(value.bytes())));
    if (state.eventRegistryAttempts() > 0) builder.setEventRegistryAttempts(state.eventRegistryAttempts());
    if (state.supportsAuthorizationBarrier()) {
      builder.setAuthorizationBarrierGeneration(state.authorizationBarrierGeneration());
    }
    state.backupMaintenanceFence().ifPresent(fence -> builder.setBackupMaintenance(encode(fence)));
    state.backupWriterTickets().forEach(ticket -> builder.addBackupWriterTickets(encode(ticket)));
    if (state.formatVersion() >= CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION) {
      builder.setBackupFenceGeneration(state.backupFenceGeneration());
    }
    byte[] encoded = builder.build().toByteArray();
    requireLength(encoded.length);
    return encoded;
  }

  public static CommitState decode(byte[] encoded) {
    requireLength(encoded.length);
    try {
      var message = CommitProtos.CommitControlState.parseFrom(encoded);
      if (!message.getUnknownFields().asMap().isEmpty()
          || !message.hasFormatVersion()
          || message.getFormatVersion() != CommitState.FORMAT_VERSION
              && message.getFormatVersion() != CommitState.AUXILIARY_FORMAT_VERSION
              && message.getFormatVersion() != CommitState.LEASE_BINDING_FORMAT_VERSION
              && message.getFormatVersion() != CommitState.LEASE_EXPIRY_FORMAT_VERSION
              && message.getFormatVersion() != CommitState.EVENT_INDEX_FORMAT_VERSION
              && message.getFormatVersion() != CommitState.EVENT_REGISTRY_FORMAT_VERSION
              && message.getFormatVersion() != CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
          || !message.hasProfileFingerprint() || !message.hasOwnerEpoch()
          || !message.hasOwnerLeaseDeadlineEpochMillis() || !message.hasStateVersion()
          || !message.hasPublishedSequence() || !message.hasPublishedRevision()
          || !message.hasFinalizedSequence() || !message.hasFinalizedRevision()
          || message.hasAuthorizationBarrierGeneration()
              && message.getAuthorizationBarrierGeneration() < 0
          || !message.hasCompactRevision()) {
        throw invalid();
      }
      byte[] fingerprint = message.getProfileFingerprint().toByteArray();
      if (fingerprint.length != FINGERPRINT_BYTES) throw invalid();
      long ownerEpoch = message.getOwnerEpoch();
      if ((ownerEpoch == 0) == message.hasOwnerInstance()) throw invalid();
      Optional<String> owner = message.hasOwnerInstance()
          ? Optional.of(message.getOwnerInstance()) : Optional.empty();
      Optional<PublicationSlot> publication = message.hasPublication()
          ? Optional.of(decode(message.getPublication())) : Optional.empty();
      Optional<ByteKey> registryNamespace = message.hasEventRegistryNamespace()
          ? Optional.of(ByteKey.copyOf(message.getEventRegistryNamespace().toByteArray())) : Optional.empty();
      Optional<ByteKey> pendingNamespace = message.hasPendingEventRegistryNamespace()
          ? Optional.of(ByteKey.copyOf(message.getPendingEventRegistryNamespace().toByteArray())) : Optional.empty();
      if (message.hasEventRegistryAttempts() && message.getEventRegistryAttempts() == 0) throw invalid();
      if (message.getBackupWriterTicketsCount() > CommitState.MAX_BACKUP_WRITER_TICKETS) {
        throw new BackupWriterTicket.InvalidRecordException(
            BackupWriterTicket.InvalidRecordException.Reason.LIMIT);
      }
      if (message.hasBackupFenceGeneration() != (message.getFormatVersion()
              >= CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION)
          || message.getFormatVersion() < CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION
              && (message.hasBackupMaintenance() || message.getBackupWriterTicketsCount() != 0)) {
        throw invalid();
      }
      Optional<BackupMaintenanceFence> backupFence = message.hasBackupMaintenance()
          ? Optional.of(decode(message.getBackupMaintenance())) : Optional.empty();
      List<BackupWriterTicket> backupTickets = new ArrayList<>(message.getBackupWriterTicketsCount());
      message.getBackupWriterTicketsList().forEach(ticket -> backupTickets.add(decode(ticket)));
      return CommitState.restore(message.getFormatVersion(), ByteKey.copyOf(fingerprint), owner, ownerEpoch,
          message.getOwnerLeaseDeadlineEpochMillis(), message.getStateVersion(),
          message.getPublishedSequence(), message.getPublishedRevision(),
          message.getFinalizedSequence(), message.getFinalizedRevision(), publication,
          message.getCompactRevision(), registryNamespace, pendingNamespace,
          message.getEventRegistryAttempts(), message.hasAuthorizationBarrierGeneration(),
          message.hasAuthorizationBarrierGeneration()
              ? message.getAuthorizationBarrierGeneration() : 0,
          message.hasCompactOperationId()
              ? Optional.of(InvocationId.fromBytes(message.getCompactOperationId().toByteArray()))
              : Optional.empty(),
          message.hasPhysicalCompactionSummary()
              ? Optional.of(PhysicalCompactionSummary.decode(ByteKey.copyOf(
                  message.getPhysicalCompactionSummary().toByteArray()))) : Optional.empty(),
          backupFence, backupTickets,
          message.hasBackupFenceGeneration() ? message.getBackupFenceGeneration() : 0);
    } catch (InvalidProtocolBufferException | IllegalArgumentException failure) {
      throw new IllegalArgumentException("invalid persisted commit control state", failure);
    }
  }

  private static CommitProtos.BackupMaintenance encode(BackupMaintenanceFence fence) {
    var builder = CommitProtos.BackupMaintenance.newBuilder()
        .setOperationId(ByteString.copyFrom(uuidBytes(fence.operationId())))
        .setGeneration(fence.generation())
        .setOwnerInstance(fence.ownerInstance())
        .setOwnerEpoch(fence.ownerEpoch())
        .setPhase(switch (fence.phase()) {
          case FENCING -> CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_FENCING;
          case DRAINING -> CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_DRAINING;
          case VERIFYING_CLOSURE -> CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_VERIFYING_CLOSURE;
          case CUT_ESTABLISHED -> CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_CUT_ESTABLISHED;
          case BLOCKED -> CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_BLOCKED;
          case ABORTED -> CommitProtos.BackupMaintenancePhase.BACKUP_MAINTENANCE_ABORTED;
        });
    if (!fence.blockedReason().isEmpty()) builder.setBlockedReason(fence.blockedReason());
    fence.cut().ifPresent(cut -> builder.setCutSequence(cut.sequence()).setCutRevision(cut.revision())
        .setCutTableGroupId(cut.tableGroupId())
        .setCutProfileFingerprint(ByteString.copyFrom(cut.profileFingerprint().bytes()))
        .setClosureDigest(ByteString.copyFrom(cut.closureDigest().bytes()))
        .setCutToken(ByteString.copyFrom(cut.token().bytes())));
    return builder.build();
  }

  private static BackupMaintenanceFence decode(CommitProtos.BackupMaintenance message) {
    if (!message.getUnknownFields().asMap().isEmpty() || !message.hasOperationId()
        || !message.hasGeneration() || !message.hasOwnerInstance() || !message.hasOwnerEpoch()
        || !message.hasPhase()) throw invalid();
    BackupMaintenanceFence.Phase phase = switch (message.getPhase()) {
      case BACKUP_MAINTENANCE_FENCING -> BackupMaintenanceFence.Phase.FENCING;
      case BACKUP_MAINTENANCE_DRAINING -> BackupMaintenanceFence.Phase.DRAINING;
      case BACKUP_MAINTENANCE_VERIFYING_CLOSURE -> BackupMaintenanceFence.Phase.VERIFYING_CLOSURE;
      case BACKUP_MAINTENANCE_CUT_ESTABLISHED -> BackupMaintenanceFence.Phase.CUT_ESTABLISHED;
      case BACKUP_MAINTENANCE_BLOCKED -> BackupMaintenanceFence.Phase.BLOCKED;
      case BACKUP_MAINTENANCE_ABORTED -> BackupMaintenanceFence.Phase.ABORTED;
      case BACKUP_MAINTENANCE_PHASE_UNSPECIFIED, UNRECOGNIZED -> throw invalid();
    };
    if (message.hasCutSequence() != message.hasCutRevision()
        || message.hasCutSequence() != message.hasCutTableGroupId()
        || message.hasCutSequence() != message.hasCutProfileFingerprint()
        || message.hasCutSequence() != message.hasClosureDigest()
        || message.hasCutSequence() != message.hasCutToken()
        || message.hasBlockedReason() != (phase == BackupMaintenanceFence.Phase.BLOCKED)) throw invalid();
    Optional<BackupMaintenanceFence.Cut> cut = message.hasCutSequence()
        ? Optional.of(new BackupMaintenanceFence.Cut(message.getCutTableGroupId(),
            ByteKey.copyOf(message.getCutProfileFingerprint().toByteArray()), message.getGeneration(),
            message.getCutSequence(), message.getCutRevision(),
            ByteKey.copyOf(message.getClosureDigest().toByteArray()),
            ByteKey.copyOf(message.getCutToken().toByteArray())))
        : Optional.empty();
    return new BackupMaintenanceFence(uuid(message.getOperationId().toByteArray()),
        message.getGeneration(), message.getOwnerInstance(), message.getOwnerEpoch(), phase, cut,
        message.getBlockedReason());
  }

  private static CommitProtos.BackupWriterTicket encode(BackupWriterTicket ticket) {
    return CommitProtos.BackupWriterTicket.newBuilder()
        .setTicketId(ByteString.copyFrom(uuidBytes(ticket.ticketId())))
        .setProfileFingerprint(ByteString.copyFrom(ticket.profileFingerprint().bytes()))
        .setGeneration(ticket.generation())
        .setOwnerInstance(ticket.ownerInstance())
        .setOwnerEpoch(ticket.ownerEpoch())
        .setTableGroupId(ticket.tableGroupId())
        .setKind(switch (ticket.kind()) {
          case OWNER_MUTATION -> CommitProtos.BackupWriterKind.BACKUP_WRITER_OWNER_MUTATION;
          case LEASE_GRANT -> CommitProtos.BackupWriterKind.BACKUP_WRITER_LEASE_GRANT;
          case LEASE_RENEWAL -> CommitProtos.BackupWriterKind.BACKUP_WRITER_LEASE_RENEWAL;
          case LEASE_REVOCATION -> CommitProtos.BackupWriterKind.BACKUP_WRITER_LEASE_REVOCATION;
          case LEASE_EXPIRY -> CommitProtos.BackupWriterKind.BACKUP_WRITER_LEASE_EXPIRY;
          case GC -> CommitProtos.BackupWriterKind.BACKUP_WRITER_GC;
          case HISTORY_GC -> CommitProtos.BackupWriterKind.BACKUP_WRITER_HISTORY_GC;
          case PHYSICAL_GC -> CommitProtos.BackupWriterKind.BACKUP_WRITER_PHYSICAL_GC;
          case EVENT_BACKFILL -> CommitProtos.BackupWriterKind.BACKUP_WRITER_EVENT_BACKFILL;
          case PIN_UPDATE -> CommitProtos.BackupWriterKind.BACKUP_WRITER_PIN_UPDATE;
          case WATCH_UPDATE -> CommitProtos.BackupWriterKind.BACKUP_WRITER_WATCH_UPDATE;
          case PRODUCER -> CommitProtos.BackupWriterKind.BACKUP_WRITER_PRODUCER;
          case COMPACTION -> CommitProtos.BackupWriterKind.BACKUP_WRITER_COMPACTION;
        }).build();
  }

  private static BackupWriterTicket decode(CommitProtos.BackupWriterTicket message) {
    if (!message.getUnknownFields().asMap().isEmpty() || !message.hasTicketId()
        || !message.hasProfileFingerprint() || !message.hasGeneration() || !message.hasOwnerInstance()
        || !message.hasOwnerEpoch() || !message.hasKind() || !message.hasTableGroupId()) throw invalid();
    BackupWriterTicket.Kind kind = switch (message.getKind()) {
      case BACKUP_WRITER_OWNER_MUTATION -> BackupWriterTicket.Kind.OWNER_MUTATION;
      case BACKUP_WRITER_LEASE_GRANT -> BackupWriterTicket.Kind.LEASE_GRANT;
      case BACKUP_WRITER_LEASE_RENEWAL -> BackupWriterTicket.Kind.LEASE_RENEWAL;
      case BACKUP_WRITER_LEASE_REVOCATION -> BackupWriterTicket.Kind.LEASE_REVOCATION;
      case BACKUP_WRITER_LEASE_EXPIRY -> BackupWriterTicket.Kind.LEASE_EXPIRY;
      case BACKUP_WRITER_GC -> BackupWriterTicket.Kind.GC;
      case BACKUP_WRITER_HISTORY_GC -> BackupWriterTicket.Kind.HISTORY_GC;
      case BACKUP_WRITER_PHYSICAL_GC -> BackupWriterTicket.Kind.PHYSICAL_GC;
      case BACKUP_WRITER_EVENT_BACKFILL -> BackupWriterTicket.Kind.EVENT_BACKFILL;
      case BACKUP_WRITER_PIN_UPDATE -> BackupWriterTicket.Kind.PIN_UPDATE;
      case BACKUP_WRITER_WATCH_UPDATE -> BackupWriterTicket.Kind.WATCH_UPDATE;
      case BACKUP_WRITER_PRODUCER -> BackupWriterTicket.Kind.PRODUCER;
      case BACKUP_WRITER_COMPACTION -> BackupWriterTicket.Kind.COMPACTION;
      case BACKUP_WRITER_KIND_UNSPECIFIED, UNRECOGNIZED -> throw invalid();
    };
    return new BackupWriterTicket(uuid(message.getTicketId().toByteArray()), message.getTableGroupId(),
        ByteKey.copyOf(message.getProfileFingerprint().toByteArray()), message.getGeneration(),
        message.getOwnerInstance(), message.getOwnerEpoch(), kind);
  }

  private static byte[] uuidBytes(UUID id) {
    return ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
        .putLong(id.getLeastSignificantBits()).array();
  }

  private static UUID uuid(byte[] bytes) {
    if (bytes.length != 16) throw invalid();
    var input = ByteBuffer.wrap(bytes);
    return new UUID(input.getLong(), input.getLong());
  }

  private static CommitProtos.PublicationSlot encode(PublicationSlot slot) {
    validateManifestRootLength(slot.manifestRoot().length());
    return CommitProtos.PublicationSlot.newBuilder()
        .setTransactionId(ByteString.copyFrom(slot.transactionId().bytes()))
        .setInvocationId(ByteString.copyFrom(slot.invocationId().bytes()))
        .setOwnerEpoch(slot.ownerEpoch())
        .setBaseSequence(slot.baseSequence())
        .setBaseRevision(slot.baseRevision())
        .setSequence(slot.sequence())
        .setRevision(slot.revision())
        .setContainsKeyChanges(slot.containsKeyChanges())
        .setManifestRoot(ByteString.copyFrom(slot.manifestRoot().bytes()))
        .setManifestDigest(ByteString.copyFrom(slot.manifestDigest().bytes()))
        .build();
  }

  private static PublicationSlot decode(CommitProtos.PublicationSlot message) {
    if (!message.getUnknownFields().asMap().isEmpty()
        || !message.hasTransactionId() || !message.hasInvocationId()
        || !message.hasOwnerEpoch() || !message.hasBaseSequence() || !message.hasBaseRevision()
        || !message.hasSequence() || !message.hasRevision()
        || !message.hasContainsKeyChanges() || !message.hasManifestRoot()
        || !message.hasManifestDigest()) {
      throw invalid();
    }
    byte[] transactionId = message.getTransactionId().toByteArray();
    byte[] invocationId = message.getInvocationId().toByteArray();
    byte[] root = message.getManifestRoot().toByteArray();
    byte[] digest = message.getManifestDigest().toByteArray();
    if (transactionId.length != 16 || invocationId.length != 16
        || digest.length != FINGERPRINT_BYTES) {
      throw invalid();
    }
    validateManifestRootLength(root.length);
    return new PublicationSlot(TransactionId.fromBytes(transactionId),
        InvocationId.fromBytes(invocationId), message.getOwnerEpoch(), message.getBaseSequence(),
        message.getBaseRevision(), message.getSequence(), message.getRevision(),
        message.getContainsKeyChanges(), ByteKey.copyOf(root), ByteKey.copyOf(digest));
  }

  private static void requireLength(int length) {
    if (length <= 0 || length > MAX_CONTROL_BYTES) throw invalid();
  }

  private static void validateManifestRootLength(int length) {
    if (length <= 0 || length > MAX_MANIFEST_ROOT_BYTES) throw invalid();
  }

  private static IllegalArgumentException invalid() {
    return new IllegalArgumentException("commit control message violates the storage contract");
  }
}
