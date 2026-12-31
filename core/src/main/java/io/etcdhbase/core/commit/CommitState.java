package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupWriterTicket.AdmissionException;
import io.etcdhbase.core.commit.BackupWriterTicket.InvalidRecordException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Immutable logical control state; HBase serialization stays in the adapter module. */
public final class CommitState {
  public static final int FORMAT_VERSION = 1;
  public static final int AUXILIARY_FORMAT_VERSION = 2;
  public static final int LEASE_BINDING_FORMAT_VERSION = 3;
  public static final int LEASE_EXPIRY_FORMAT_VERSION = 4;
  public static final int EVENT_INDEX_FORMAT_VERSION = 5;
  public static final int EVENT_REGISTRY_FORMAT_VERSION = 6;
  public static final int BACKUP_MAINTENANCE_FORMAT_VERSION = 7;
  public static final int MAX_EVENT_REGISTRY_ATTEMPTS = 32;
  public static final int MAX_OWNER_INSTANCE_BYTES = 128;
  public static final int MAX_BACKUP_WRITER_TICKETS = 256;

  private final ByteKey profileFingerprint;
  private final int formatVersion;
  private final Optional<String> ownerInstance;
  private final long ownerEpoch;
  private final long ownerLeaseDeadlineEpochMillis;
  private final long stateVersion;
  private final long publishedSequence;
  private final long publishedRevision;
  private final long finalizedSequence;
  private final long finalizedRevision;
  private final Optional<PublicationSlot> publication;
  private final long compactRevision;
  private final Optional<ByteKey> eventRegistryNamespace;
  private final Optional<ByteKey> pendingEventRegistryNamespace;
  private final int eventRegistryAttempts;
  private final boolean authorizationBarrierEnabled;
  private final long authorizationBarrierGeneration;
  private final Optional<InvocationId> compactOperationId;
  private final Optional<PhysicalCompactionSummary> physicalCompactionSummary;
  private final Optional<BackupMaintenanceFence> backupMaintenanceFence;
  private final java.util.List<BackupWriterTicket> backupWriterTickets;
  private final long backupFenceGeneration;

  private CommitState(
      int formatVersion,
      ByteKey profileFingerprint,
      Optional<String> ownerInstance,
      long ownerEpoch,
      long ownerLeaseDeadlineEpochMillis,
      long stateVersion,
      long publishedSequence,
      long publishedRevision,
      long finalizedSequence,
      long finalizedRevision,
      Optional<PublicationSlot> publication,
      long compactRevision) {
    this(formatVersion, profileFingerprint, ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis,
        stateVersion, publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, Optional.empty(), Optional.empty(), 0, false, 0, Optional.empty(), Optional.empty());
  }

  private CommitState(int formatVersion, ByteKey profileFingerprint, Optional<String> ownerInstance,
      long ownerEpoch, long ownerLeaseDeadlineEpochMillis, long stateVersion, long publishedSequence,
      long publishedRevision, long finalizedSequence, long finalizedRevision,
      Optional<PublicationSlot> publication, long compactRevision, Optional<ByteKey> eventRegistryNamespace,
      Optional<ByteKey> pendingEventRegistryNamespace, int eventRegistryAttempts) {
    this(formatVersion, profileFingerprint, ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis,
        stateVersion, publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, false, 0, Optional.empty(), Optional.empty());
  }

  private CommitState(int formatVersion, ByteKey profileFingerprint, Optional<String> ownerInstance,
      long ownerEpoch, long ownerLeaseDeadlineEpochMillis, long stateVersion, long publishedSequence,
      long publishedRevision, long finalizedSequence, long finalizedRevision,
      Optional<PublicationSlot> publication, long compactRevision, Optional<ByteKey> eventRegistryNamespace,
      Optional<ByteKey> pendingEventRegistryNamespace, int eventRegistryAttempts,
      boolean authorizationBarrierEnabled, long authorizationBarrierGeneration,
      Optional<InvocationId> compactOperationId, Optional<PhysicalCompactionSummary> physicalCompactionSummary) {
    this(formatVersion, profileFingerprint, ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis,
        stateVersion, publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary, Optional.empty(), java.util.List.of(), 0);
  }

  private CommitState(int formatVersion, ByteKey profileFingerprint, Optional<String> ownerInstance,
      long ownerEpoch, long ownerLeaseDeadlineEpochMillis, long stateVersion, long publishedSequence,
      long publishedRevision, long finalizedSequence, long finalizedRevision,
      Optional<PublicationSlot> publication, long compactRevision, Optional<ByteKey> eventRegistryNamespace,
      Optional<ByteKey> pendingEventRegistryNamespace, int eventRegistryAttempts,
      boolean authorizationBarrierEnabled, long authorizationBarrierGeneration,
      Optional<InvocationId> compactOperationId, Optional<PhysicalCompactionSummary> physicalCompactionSummary,
      Optional<BackupMaintenanceFence> backupMaintenanceFence,
      java.util.List<BackupWriterTicket> backupWriterTickets, long backupFenceGeneration) {
    this.physicalCompactionSummary = Objects.requireNonNull(physicalCompactionSummary, "physicalCompactionSummary");
    this.compactOperationId = Objects.requireNonNull(compactOperationId, "compactOperationId");
    this.backupMaintenanceFence = Objects.requireNonNull(backupMaintenanceFence, "backupMaintenanceFence");
    this.backupWriterTickets = java.util.List.copyOf(Objects.requireNonNull(backupWriterTickets,
        "backupWriterTickets"));
    this.backupFenceGeneration = backupFenceGeneration;
    validatePhysicalSummary(physicalCompactionSummary, profileFingerprint, formatVersion, ownerEpoch,
        stateVersion, finalizedSequence, compactRevision, authorizationBarrierGeneration, compactOperationId);
    this.profileFingerprint = Objects.requireNonNull(profileFingerprint, "profileFingerprint");
    this.ownerInstance = Objects.requireNonNull(ownerInstance, "ownerInstance");
    this.publication = Objects.requireNonNull(publication, "publication");
    this.eventRegistryNamespace = Objects.requireNonNull(eventRegistryNamespace, "eventRegistryNamespace");
    this.pendingEventRegistryNamespace = Objects.requireNonNull(pendingEventRegistryNamespace,
        "pendingEventRegistryNamespace");
    if (formatVersion != FORMAT_VERSION && formatVersion != AUXILIARY_FORMAT_VERSION
        && formatVersion != LEASE_BINDING_FORMAT_VERSION
        && formatVersion != LEASE_EXPIRY_FORMAT_VERSION
        && formatVersion != EVENT_INDEX_FORMAT_VERSION && formatVersion != EVENT_REGISTRY_FORMAT_VERSION
        && formatVersion != BACKUP_MAINTENANCE_FORMAT_VERSION) {
      throw new IllegalArgumentException("unknown commit control format");
    }
    if ((formatVersion >= EVENT_REGISTRY_FORMAT_VERSION) != eventRegistryNamespace.isPresent()
        || eventRegistryNamespace.filter(value -> value.length() != 16).isPresent()
        || pendingEventRegistryNamespace.filter(value -> value.length() != 16).isPresent()
        || eventRegistryAttempts < 0 || eventRegistryAttempts > MAX_EVENT_REGISTRY_ATTEMPTS
        || formatVersion < EVENT_INDEX_FORMAT_VERSION
            && (eventRegistryAttempts != 0 || pendingEventRegistryNamespace.isPresent())
        || formatVersion == EVENT_INDEX_FORMAT_VERSION
            && (eventRegistryAttempts > 0) != pendingEventRegistryNamespace.isPresent()
        || formatVersion >= EVENT_REGISTRY_FORMAT_VERSION
            && (eventRegistryAttempts == 0 || pendingEventRegistryNamespace.isPresent())
        || authorizationBarrierGeneration < 0
        || !authorizationBarrierEnabled && authorizationBarrierGeneration != 0
        || backupFenceGeneration < 0
        || formatVersion < BACKUP_MAINTENANCE_FORMAT_VERSION
            && (backupFenceGeneration != 0 || backupMaintenanceFence.isPresent()
                || !this.backupWriterTickets.isEmpty())
        || formatVersion == BACKUP_MAINTENANCE_FORMAT_VERSION
            && (backupFenceGeneration == 0 || eventRegistryNamespace.isEmpty()
                || !authorizationBarrierEnabled)
        || backupMaintenanceFence.filter(fence -> fence.generation() != backupFenceGeneration
            || fence.cut().filter(cut -> !cut.profileFingerprint().equals(profileFingerprint)
                || cut.generation() != backupFenceGeneration
                || cut.sequence() != publishedSequence || cut.revision() != publishedRevision
                || publishedSequence != finalizedSequence || publishedRevision != finalizedRevision
                || !backupWriterTickets.isEmpty() || publication.isPresent()).isPresent()).isPresent()) {
      throw new IllegalArgumentException("invalid event registry or authorization barrier state");
    }
    validateWriterTickets(this.backupWriterTickets, profileFingerprint, backupFenceGeneration, ownerEpoch);
    this.eventRegistryAttempts = eventRegistryAttempts;
    this.authorizationBarrierEnabled = authorizationBarrierEnabled;
    this.authorizationBarrierGeneration = authorizationBarrierGeneration;
    this.formatVersion = formatVersion;
    validateProfileFingerprint(profileFingerprint);
    validateCountersAndWatermarks(ownerEpoch, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, compactRevision);
    validateOwnerLease(ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis);
    validatePublication(publishedSequence, publishedRevision, finalizedSequence,
        finalizedRevision, ownerEpoch, publication);
    this.ownerEpoch = ownerEpoch;
    this.ownerLeaseDeadlineEpochMillis = ownerLeaseDeadlineEpochMillis;
    this.stateVersion = stateVersion;
    this.publishedSequence = publishedSequence;
    this.publishedRevision = publishedRevision;
    this.finalizedSequence = finalizedSequence;
    this.finalizedRevision = finalizedRevision;
    this.compactRevision = compactRevision;
  }

  public static CommitState initial(ByteKey profileFingerprint, long initialRevision) {
    if (initialRevision <= 0) throw new IllegalArgumentException("initial revision must be positive");
    return new CommitState(FORMAT_VERSION, profileFingerprint, Optional.empty(), 0, 0, 1,
        0, initialRevision, 0, initialRevision, Optional.empty(), 0);
  }

  /** Restores a state decoded from its single authoritative durable control row. */
  public static CommitState restore(
      ByteKey profileFingerprint,
      Optional<String> ownerInstance,
      long ownerEpoch,
      long ownerLeaseDeadlineEpochMillis,
      long stateVersion,
      long publishedSequence,
      long publishedRevision,
      long finalizedSequence,
      long finalizedRevision,
      Optional<PublicationSlot> publication,
      long compactRevision) {
    return restore(FORMAT_VERSION, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision);
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision);
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision,
      Optional<ByteKey> eventRegistryNamespace, Optional<ByteKey> pendingEventRegistryNamespace,
      int eventRegistryAttempts) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts);
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision,
      Optional<ByteKey> eventRegistryNamespace, Optional<ByteKey> pendingEventRegistryNamespace,
      int eventRegistryAttempts, long authorizationBarrierGeneration) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, true, authorizationBarrierGeneration, Optional.empty(), Optional.empty());
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision,
      Optional<ByteKey> eventRegistryNamespace, Optional<ByteKey> pendingEventRegistryNamespace,
      int eventRegistryAttempts, boolean authorizationBarrierEnabled,
      long authorizationBarrierGeneration) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        authorizationBarrierGeneration, Optional.empty(), Optional.empty());
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision,
      Optional<ByteKey> eventRegistryNamespace, Optional<ByteKey> pendingEventRegistryNamespace,
      int eventRegistryAttempts, boolean authorizationBarrierEnabled,
      long authorizationBarrierGeneration, Optional<InvocationId> compactOperationId) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        authorizationBarrierGeneration, compactOperationId, Optional.empty());
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision,
      Optional<ByteKey> eventRegistryNamespace, Optional<ByteKey> pendingEventRegistryNamespace,
      int eventRegistryAttempts, boolean authorizationBarrierEnabled,
      long authorizationBarrierGeneration, Optional<InvocationId> compactOperationId,
      Optional<PhysicalCompactionSummary> physicalCompactionSummary) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  public static CommitState restore(int formatVersion, ByteKey profileFingerprint,
      Optional<String> ownerInstance, long ownerEpoch, long ownerLeaseDeadlineEpochMillis,
      long stateVersion, long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, Optional<PublicationSlot> publication, long compactRevision,
      Optional<ByteKey> eventRegistryNamespace, Optional<ByteKey> pendingEventRegistryNamespace,
      int eventRegistryAttempts, boolean authorizationBarrierEnabled,
      long authorizationBarrierGeneration, Optional<InvocationId> compactOperationId,
      Optional<PhysicalCompactionSummary> physicalCompactionSummary,
      Optional<BackupMaintenanceFence> backupMaintenanceFence,
      java.util.List<BackupWriterTicket> backupWriterTickets, long backupFenceGeneration) {
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, stateVersion, publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        authorizationBarrierGeneration, compactOperationId, physicalCompactionSummary,
        backupMaintenanceFence, backupWriterTickets, backupFenceGeneration);
  }

  /** Closes durable writer admission in this control-row version; retries retain the same ID. */
  public CommitState beginBackupMaintenance(java.util.UUID operationId) {
    Objects.requireNonNull(operationId, "operationId");
    if (backupMaintenanceFence.filter(fence -> fence.operationId().equals(operationId)).isPresent()) {
      return this;
    }
    if (backupMaintenanceFence.filter(fence -> fence.phase() != BackupMaintenanceFence.Phase.ABORTED).isPresent()
        || ownerInstance.isEmpty() || !supportsAuthorizationBarrier() || !supportsEventRevisionIndex()) {
      throw new IllegalStateException("backup maintenance requires an idle, fully fenced table group");
    }
    long generation = formatVersion < BACKUP_MAINTENANCE_FORMAT_VERSION
        ? 1 : Math.addExact(backupFenceGeneration, 1);
    return new CommitState(BACKUP_MAINTENANCE_FORMAT_VERSION, profileFingerprint, ownerInstance,
        ownerEpoch, ownerLeaseDeadlineEpochMillis, nextStateVersion(), publishedSequence,
        publishedRevision, finalizedSequence, finalizedRevision, publication, compactRevision,
        eventRegistryNamespace, pendingEventRegistryNamespace, eventRegistryAttempts,
        authorizationBarrierEnabled, authorizationBarrierGeneration, compactOperationId,
        physicalCompactionSummary,
        Optional.of(BackupMaintenanceFence.begin(operationId, generation,
            ownerInstance.orElseThrow(), ownerEpoch)), backupWriterTickets, generation);
  }

  /** Registers a writer before its first side effect; the returned row version is the linearization point. */
  public CommitState admitBackupWriter(BackupWriterTicket ticket) {
    Objects.requireNonNull(ticket, "ticket");
    long admissionGeneration = formatVersion < BACKUP_MAINTENANCE_FORMAT_VERSION
        ? 1 : backupFenceGeneration;
    if (backupMaintenanceFence.filter(BackupMaintenanceFence::admissionClosed).isPresent()) {
      throw new AdmissionException(AdmissionException.Reason.FENCED);
    }
    if (ownerInstance.filter(ticket.ownerInstance()::equals).isEmpty()
        || ticket.ownerEpoch() != ownerEpoch || ticket.generation() != admissionGeneration
        || !ticket.profileFingerprint().equals(profileFingerprint)) {
      throw new AdmissionException(AdmissionException.Reason.STALE);
    }
    if (backupWriterTickets.size() >= MAX_BACKUP_WRITER_TICKETS) {
      throw new AdmissionException(AdmissionException.Reason.LIMIT);
    }
    if (backupWriterTickets.stream().anyMatch(existing -> existing.ticketId().equals(ticket.ticketId()))) {
      throw new AdmissionException(AdmissionException.Reason.DUPLICATE);
    }
    if (!supportsAuthorizationBarrier() || !supportsEventRevisionIndex()
        || eventRegistryNamespace.isEmpty()) {
      throw new AdmissionException(AdmissionException.Reason.INCOMPLETE_FORMAT);
    }
    var admitted = new java.util.ArrayList<>(backupWriterTickets);
    admitted.add(ticket);
    return new CommitState(BACKUP_MAINTENANCE_FORMAT_VERSION, profileFingerprint, ownerInstance,
        ownerEpoch, ownerLeaseDeadlineEpochMillis, nextStateVersion(), publishedSequence,
        publishedRevision, finalizedSequence, finalizedRevision, publication, compactRevision,
        eventRegistryNamespace, pendingEventRegistryNamespace, eventRegistryAttempts,
        authorizationBarrierEnabled, authorizationBarrierGeneration, compactOperationId,
        physicalCompactionSummary, backupMaintenanceFence, admitted, admissionGeneration);
  }

  /** Rebinds an outstanding ticket only when its exact invocation owns the selected publication. */
  public CommitState rebindSelectedPublicationWriter(BackupWriterTicket replacement) {
    Objects.requireNonNull(replacement, "replacement");
    PublicationSlot selected = publication.orElseThrow(
        () -> new IllegalStateException("publication recovery has no selected transaction"));
    int ticketIndex = indexOfBackupWriter(replacement.ticketId());
    if (ticketIndex < 0) throw new IllegalStateException("selected publication writer ticket is missing");
    BackupWriterTicket existing = backupWriterTickets.get(ticketIndex);
    boolean sameOwner = existing.ownerInstance().equals(ownerInstance.orElse(null))
        && existing.ownerEpoch() == ownerEpoch;
    Optional<BackupMaintenanceFence> fence = backupMaintenanceFence
        .filter(BackupMaintenanceFence::admissionClosed);
    long expectedGeneration = fence.map(ignored -> existing.generation())
        .orElse(backupFenceGeneration);
    if (!BackupWriterTicketWork.ticketIdForInvocation(selected.invocationId())
            .equals(replacement.ticketId())
        || ownerInstance.filter(replacement.ownerInstance()::equals).isEmpty()
        || replacement.ownerEpoch() != ownerEpoch
        || replacement.generation() != expectedGeneration
        || !replacement.profileFingerprint().equals(profileFingerprint)
        || fence.isPresent() && (!sameOwner
            || existing.generation() != fence.orElseThrow().generation() - 1)) {
      throw new IllegalStateException("publication recovery ticket is not owned by the current writer");
    }
    if (!existing.tableGroupId().equals(replacement.tableGroupId())
        || !existing.profileFingerprint().equals(profileFingerprint)
        || existing.kind() != replacement.kind()
        || !selectedPublicationTicketOwnerLineageMatches(existing, selected)) {
      throw new IllegalStateException("selected publication ticket belongs to another writer");
    }
    var rebound = new java.util.ArrayList<>(backupWriterTickets);
    rebound.set(ticketIndex, replacement);
    return copyWithBackup(nextStateVersion(), backupMaintenanceFence, rebound, backupFenceGeneration,
        ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis, publication,
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision);
  }

  private boolean selectedPublicationTicketOwnerLineageMatches(
      BackupWriterTicket existing, PublicationSlot selected) {
    if (ownerEpoch == selected.ownerEpoch()) {
      return existing.ownerEpoch() == selected.ownerEpoch()
          && existing.ownerInstance().equals(ownerInstance.orElseThrow());
    }
    return ownerEpoch > selected.ownerEpoch()
        && existing.ownerEpoch() >= selected.ownerEpoch()
        && existing.ownerEpoch() < ownerEpoch;
  }

  private int indexOfBackupWriter(java.util.UUID ticketId) {
    for (int index = 0; index < backupWriterTickets.size(); index++) {
      if (backupWriterTickets.get(index).ticketId().equals(ticketId)) return index;
    }
    return -1;
  }

  /** Releases a ticket only after its caller has completed or definitively failed all producers. */
  public CommitState releaseBackupWriter(java.util.UUID ticketId) {
    Objects.requireNonNull(ticketId, "ticketId");
    if (backupWriterTickets.stream().noneMatch(ticket -> ticket.ticketId().equals(ticketId))) return this;
    var remaining = backupWriterTickets.stream()
        .filter(ticket -> !ticket.ticketId().equals(ticketId)).toList();
    return copyWithBackup(nextStateVersion(), backupMaintenanceFence, remaining, backupFenceGeneration,
        ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis, publication,
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision);
  }

  public CommitState markBackupDraining(java.util.UUID operationId) {
    return replaceBackupFence(requireBackupOperation(operationId).draining());
  }

  public CommitState beginBackupClosure(java.util.UUID operationId) {
    BackupMaintenanceFence fence = requireBackupOperation(operationId);
    if (fence.phase() != BackupMaintenanceFence.Phase.DRAINING
        || !backupWriterTickets.isEmpty() || publication.isPresent()
        || publishedSequence != finalizedSequence || publishedRevision != finalizedRevision) {
      throw new IllegalStateException("backup closure cannot start before writers and selected work drain");
    }
    return replaceBackupFence(fence.verifyingClosure());
  }

  /** Persists only a verifier-bound cut after durable admission and publication have drained. */
  public CommitState establishBackupCut(java.util.UUID operationId, String tableGroupId,
      long sequence, long revision, ByteKey closureDigest, ByteKey cutToken) {
    BackupMaintenanceFence fence = requireBackupOperation(operationId);
    if (fence.phase() != BackupMaintenanceFence.Phase.VERIFYING_CLOSURE
        || !backupWriterTickets.isEmpty() || publication.isPresent()
        || publishedSequence != finalizedSequence || publishedRevision != finalizedRevision
        || sequence != publishedSequence || revision != publishedRevision) {
      throw new IllegalStateException("backup cut proof no longer matches drained control state");
    }
    return replaceBackupFence(fence.cutEstablished(tableGroupId, profileFingerprint,
        sequence, revision, closureDigest, cutToken));
  }

  public CommitState blockBackupMaintenance(java.util.UUID operationId, String reasonCode) {
    return replaceBackupFence(requireBackupOperation(operationId).blocked(reasonCode));
  }

  public CommitState resumeBackupMaintenance(java.util.UUID operationId) {
    if (!backupWriterTickets.isEmpty() || publication.isPresent()) {
      throw new IllegalStateException("blocked backup operation still has active writers");
    }
    return replaceBackupFence(requireBackupOperation(operationId).resume());
  }

  public CommitState abortBackupMaintenance(java.util.UUID operationId) {
    BackupMaintenanceFence fence = requireBackupOperation(operationId);
    return replaceBackupFence(fence.abortAfterDrain(backupWriterTickets.size(), publication.isPresent()));
  }

  private BackupMaintenanceFence requireBackupOperation(java.util.UUID operationId) {
    BackupMaintenanceFence fence = backupMaintenanceFence.orElseThrow(
        () -> new IllegalStateException("backup maintenance operation is not present"));
    if (!fence.operationId().equals(operationId)) {
      throw new IllegalStateException("backup maintenance operation ID does not match");
    }
    return fence;
  }

  private CommitState replaceBackupFence(BackupMaintenanceFence fence) {
    return copyWithBackup(nextStateVersion(), Optional.of(fence), backupWriterTickets,
        backupFenceGeneration, ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis,
        publication, publishedSequence, publishedRevision, finalizedSequence, finalizedRevision);
  }

  private CommitState copyWithBackup(long nextVersion,
      Optional<BackupMaintenanceFence> nextFence, java.util.List<BackupWriterTicket> nextTickets,
      long nextGeneration, Optional<String> nextOwner, long nextEpoch, long nextLeaseDeadline,
      Optional<PublicationSlot> nextPublication, long nextPublishedSequence,
      long nextPublishedRevision, long nextFinalizedSequence, long nextFinalizedRevision) {
    return new CommitState(BACKUP_MAINTENANCE_FORMAT_VERSION, profileFingerprint,
        nextOwner, nextEpoch, nextLeaseDeadline, nextVersion, nextPublishedSequence,
        nextPublishedRevision, nextFinalizedSequence, nextFinalizedRevision, nextPublication,
        compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace, eventRegistryAttempts,
        authorizationBarrierEnabled, authorizationBarrierGeneration, compactOperationId,
        physicalCompactionSummary, nextFence, nextTickets, nextGeneration);
  }

  /** Selects one durable maintenance operation without creating a KV revision or sequence. */
  public CommitState selectCompaction(long revision, InvocationId operationId) {
    Objects.requireNonNull(operationId, "operationId");
    requireBackupWritersThawed();
    requireCompactRevision(revision);
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, nextStateVersion(), publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, revision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        authorizationBarrierGeneration, Optional.of(operationId), physicalCompactionSummary,
        backupMaintenanceFence, backupWriterTickets, backupFenceGeneration);
  }

  public Optional<PhysicalCompactionSummary> physicalCompactionSummary() { return physicalCompactionSummary; }
  public Optional<BackupMaintenanceFence> backupMaintenanceFence() { return backupMaintenanceFence; }
  public java.util.List<BackupWriterTicket> backupWriterTickets() { return backupWriterTickets; }
  public long backupFenceGeneration() { return backupFenceGeneration; }

  /** Publishes verified all-domain facts in the same CAS that fences the current maintenance owner. */
  public CommitState publishPhysicalCompaction(PhysicalCompactionSummary summary) {
    Objects.requireNonNull(summary, "summary");
    requireBackupWritersThawed();
    if (!compactOperationId.equals(Optional.of(summary.operationId())) || summary.ownerEpoch() != ownerEpoch
        || summary.authorizationGeneration() != authorizationBarrierGeneration
        || !summary.registries().profile().equals(profileFingerprint)
        || !eventRegistryNamespace.equals(Optional.of(summary.registries().eventNamespace()))
        || summary.targetRevision() != compactRevision || summary.targetSequence() > finalizedSequence) {
      throw new IllegalArgumentException("physical summary differs from current authority");
    }
    physicalCompactionSummary.ifPresent(previous -> {
      if (summary.generation() < previous.generation()
          || summary.generation() == previous.generation() && !summary.equals(previous)
          || summary.registries().equals(previous.registries())
              && (summary.targetRevision() < previous.targetRevision()
                  || summary.targetSequence() < previous.targetSequence())) {
        throw new IllegalArgumentException("physical summary cannot change or regress");
      }
    });
    if (physicalCompactionSummary.equals(Optional.of(summary))) return this;
    return new CommitState(formatVersion, profileFingerprint, ownerInstance, ownerEpoch,
        ownerLeaseDeadlineEpochMillis, nextStateVersion(), publishedSequence, publishedRevision,
        finalizedSequence, finalizedRevision, publication, compactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        authorizationBarrierGeneration, compactOperationId, Optional.of(summary),
        backupMaintenanceFence, backupWriterTickets, backupFenceGeneration);
  }

  private static void validateWriterTickets(List<BackupWriterTicket> tickets, ByteKey profile,
      long generation, long ownerEpoch) {
    if (tickets.isEmpty()) return;
    if (tickets.size() > MAX_BACKUP_WRITER_TICKETS) {
      throw new InvalidRecordException(InvalidRecordException.Reason.LIMIT);
    }
    String group = tickets.getFirst().tableGroupId();
    var ids = new HashSet<UUID>();
    for (BackupWriterTicket ticket : tickets) {
      if (!ids.add(ticket.ticketId())) {
        throw new InvalidRecordException(InvalidRecordException.Reason.DUPLICATE);
      }
      if (!group.equals(ticket.tableGroupId())) {
        throw new InvalidRecordException(InvalidRecordException.Reason.MIXED_GROUPS);
      }
      if (!profile.equals(ticket.profileFingerprint())) {
        throw new InvalidRecordException(InvalidRecordException.Reason.PROFILE);
      }
      if (ticket.generation() > generation) {
        throw new InvalidRecordException(InvalidRecordException.Reason.FUTURE_GENERATION);
      }
      if (ticket.ownerEpoch() > ownerEpoch) {
        throw new InvalidRecordException(InvalidRecordException.Reason.FUTURE_EPOCH);
      }
    }
  }

  private static void validatePhysicalSummary(Optional<PhysicalCompactionSummary> summary, ByteKey profile,
      int format, long epoch, long version, long finalizedSequence, long compactRevision, long authorization,
      Optional<InvocationId> selectedOperation) {
    if (summary.filter(value -> format < EVENT_REGISTRY_FORMAT_VERSION || selectedOperation.isEmpty()
        || selectedOperation.equals(Optional.of(value.operationId())) && value.targetRevision() != compactRevision
        || !value.registries().profile().equals(profile) || value.ownerEpoch() > epoch
        || value.generation() > version || value.authorizationGeneration() > authorization
        || value.completedRevision() > compactRevision || value.completedSequence() > finalizedSequence).isPresent()) {
      throw new IllegalArgumentException("physical summary exceeds durable control authority");
    }
  }

  public Optional<InvocationId> compactOperationId() { return compactOperationId; }

  public int formatVersion() { return formatVersion; }
  public boolean supportsAuxiliaryRecords() { return formatVersion >= AUXILIARY_FORMAT_VERSION; }
  public boolean supportsLeaseBindings() { return formatVersion >= LEASE_BINDING_FORMAT_VERSION; }
  public boolean supportsLeaseExpiryCheckpoints() { return formatVersion >= LEASE_EXPIRY_FORMAT_VERSION; }
  public boolean supportsEventRevisionIndex() { return formatVersion >= EVENT_INDEX_FORMAT_VERSION; }
  public boolean supportsAuthorizationBarrier() { return authorizationBarrierEnabled; }
  public ByteKey profileFingerprint() { return profileFingerprint; }
  public Optional<String> ownerInstance() { return ownerInstance; }
  public long ownerEpoch() { return ownerEpoch; }
  public long ownerLeaseDeadlineEpochMillis() { return ownerLeaseDeadlineEpochMillis; }
  public long stateVersion() { return stateVersion; }
  public long publishedSequence() { return publishedSequence; }
  public long publishedRevision() { return publishedRevision; }
  public long finalizedSequence() { return finalizedSequence; }
  public long finalizedRevision() { return finalizedRevision; }
  public Optional<PublicationSlot> publication() { return publication; }
  public long compactRevision() { return compactRevision; }
  public Optional<ByteKey> eventRegistryNamespace() { return eventRegistryNamespace; }
  public Optional<ByteKey> pendingEventRegistryNamespace() { return pendingEventRegistryNamespace; }
  public int eventRegistryAttempts() { return eventRegistryAttempts; }
  public long authorizationBarrierGeneration() { return authorizationBarrierGeneration; }

  /** Fences the old owner in the same CAS that enables the auxiliary control format. */
  public CommitState upgradeAuxiliaryFormat(String expectedOwner, long expectedEpoch, long nowMillis) {
    requireOwner(expectedOwner, expectedEpoch);
    if (formatVersion != FORMAT_VERSION || publication.isPresent() || ownerLeaseExpired(nowMillis)) {
      throw new IllegalStateException("control state cannot be upgraded while active work is pending");
    }
    return new CommitState(AUXILIARY_FORMAT_VERSION, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  /** Fences J40 writers before J41 persists Lease binding histories and accounting. */
  public CommitState upgradeLeaseBindingFormat(
      String expectedOwner, long expectedEpoch, long nowMillis) {
    requireOwner(expectedOwner, expectedEpoch);
    if (formatVersion != AUXILIARY_FORMAT_VERSION || publication.isPresent()
        || ownerLeaseExpired(nowMillis)) {
      throw new IllegalStateException("control state cannot enable Lease bindings while work is pending");
    }
    return new CommitState(LEASE_BINDING_FORMAT_VERSION, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  /** Fences J41 owners before J43 persists expiry checkpoints and runs automatic revocation. */
  public CommitState upgradeLeaseExpiryFormat(
      String expectedOwner, long expectedEpoch, long nowMillis) {
    requireOwner(expectedOwner, expectedEpoch);
    if (formatVersion != LEASE_BINDING_FORMAT_VERSION || publication.isPresent()
        || ownerLeaseExpired(nowMillis)) {
      throw new IllegalStateException("control state cannot enable Lease expiry while work is pending");
    }
    return new CommitState(LEASE_EXPIRY_FORMAT_VERSION, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  /** Fences older owners before event indexes become mandatory for new KV commits. */
  public CommitState upgradeEventIndexFormat(String expectedOwner, long expectedEpoch, long nowMillis) {
    requireOwner(expectedOwner, expectedEpoch);
    if (formatVersion != LEASE_EXPIRY_FORMAT_VERSION || publication.isPresent()
        || ownerLeaseExpired(nowMillis)) {
      throw new IllegalStateException("control state cannot enable event indexes while work is pending");
    }
    return new CommitState(EVENT_INDEX_FORMAT_VERSION, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  /** Reserves one bounded staging attempt and fences earlier attempts before any staging writes. */
  public CommitState reserveEventRegistry(String expectedOwner, long expectedEpoch, long nowMillis,
      ByteKey namespace) {
    requireOwner(expectedOwner, expectedEpoch);
    Objects.requireNonNull(namespace, "namespace");
    if (formatVersion != EVENT_INDEX_FORMAT_VERSION || publication.isPresent() || ownerLeaseExpired(nowMillis)
        || namespace.length() != 16 || eventRegistryAttempts == MAX_EVENT_REGISTRY_ATTEMPTS) {
      throw new IllegalStateException("control state cannot reserve an event registry attempt");
    }
    return new CommitState(formatVersion, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision, publication,
        compactRevision, Optional.empty(), Optional.of(namespace), eventRegistryAttempts + 1,
        authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  /** Selects one fully prepared registry namespace and fences the previous owner in the same CAS. */
  public CommitState upgradeEventRegistryFormat(String expectedOwner, long expectedEpoch, long nowMillis,
      ByteKey namespace) {
    requireOwner(expectedOwner, expectedEpoch);
    Objects.requireNonNull(namespace, "namespace");
    if (formatVersion != EVENT_INDEX_FORMAT_VERSION || publication.isPresent() || ownerLeaseExpired(nowMillis)
        || !pendingEventRegistryNamespace.equals(Optional.of(namespace))) {
      throw new IllegalStateException("control state cannot select an event registry");
    }
    return new CommitState(EVENT_REGISTRY_FORMAT_VERSION, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, Optional.of(namespace), Optional.empty(), eventRegistryAttempts,
        authorizationBarrierEnabled, authorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary);
  }

  /** Fences older control-row writers before enabling authorization publication barriers. */
  public CommitState enableAuthorizationBarrier(
      String expectedOwner, long expectedEpoch, long nowMillis) {
    requireOwner(expectedOwner, expectedEpoch);
    if (authorizationBarrierEnabled || publication.isPresent() || ownerLeaseExpired(nowMillis)) {
      throw new IllegalStateException("control state cannot enable authorization fencing while work is pending");
    }
    return new CommitState(formatVersion, profileFingerprint, ownerInstance,
        Math.addExact(ownerEpoch, 1), ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, eventRegistryNamespace, pendingEventRegistryNamespace,
        eventRegistryAttempts, true, 0,
        compactOperationId, physicalCompactionSummary);
  }

  /** Advances the per-table-group authorization fence without changing an existing selection. */
  public CommitState advanceAuthorizationBarrier(
      String expectedOwner, long expectedEpoch, long expectedBarrierGeneration) {
    requireOwner(expectedOwner, expectedEpoch);
    if (!supportsAuthorizationBarrier()
        || authorizationBarrierGeneration != expectedBarrierGeneration) {
      throw new IllegalStateException("authorization barrier generation is stale");
    }
    return copy(ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision, Math.addExact(authorizationBarrierGeneration, 1));
  }

  public boolean ownerLeaseExpired(long nowEpochMillis) {
    if (nowEpochMillis < 0) throw new IllegalArgumentException("current time must be non-negative");
    return ownerEpoch > 0 && nowEpochMillis >= ownerLeaseDeadlineEpochMillis;
  }

  /** Claims an unowned or expired slot. The epoch CAS, not the clock, fences the old process. */
  public CommitState claimOwner(String newOwnerInstance, long nowEpochMillis, long leaseDeadlineEpochMillis) {
    requireOwnerInstance(newOwnerInstance);
    if (backupMaintenanceFence.filter(fence -> fence.phase() != BackupMaintenanceFence.Phase.ABORTED)
        .isPresent()) {
      throw new IllegalStateException("commit owner cannot change while backup maintenance is active");
    }
    if (ownerEpoch > 0 && !ownerLeaseExpired(nowEpochMillis)) {
      throw new IllegalStateException("current commit owner lease is still active");
    }
    if (leaseDeadlineEpochMillis <= nowEpochMillis) {
      throw new IllegalArgumentException("new owner lease must end in the future");
    }
    return copy(Optional.of(newOwnerInstance), Math.addExact(ownerEpoch, 1), leaseDeadlineEpochMillis,
        nextStateVersion(), publishedSequence, publishedRevision, finalizedSequence,
        finalizedRevision, publication, compactRevision);
  }

  /** Refreshes liveness while preserving the logical sequence and any selected publication. */
  public CommitState heartbeat(String expectedOwner, long expectedEpoch, long leaseDeadlineEpochMillis) {
    requireOwner(expectedOwner, expectedEpoch);
    if (leaseDeadlineEpochMillis <= ownerLeaseDeadlineEpochMillis) {
      throw new IllegalArgumentException("owner heartbeat must extend the existing lease");
    }
    return copy(ownerInstance, ownerEpoch, leaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, compactRevision);
  }

  public CommitState publish(PublicationSlot slot) {
    Objects.requireNonNull(slot, "slot");
    requireBackupWritersThawed();
    if (ownerEpoch == 0 || slot.ownerEpoch() != ownerEpoch
        || slot.baseSequence() != publishedSequence || slot.baseRevision() != publishedRevision
        || publication.isPresent()) {
      throw new IllegalStateException("publication does not match the current owner and base state");
    }
    return copy(ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        slot.sequence(), slot.revision(), finalizedSequence, finalizedRevision,
        Optional.of(slot), compactRevision);
  }

  /** Completes a selected transaction only after every required materialization is confirmed. */
  public CommitState finalizePublication(TransactionId transactionId) {
    Objects.requireNonNull(transactionId, "transactionId");
    PublicationSlot selected = publication.orElseThrow(
        () -> new IllegalStateException("no publication is pending"));
    if (!selected.transactionId().equals(transactionId)) {
      throw new IllegalStateException("transaction does not own the selected publication");
    }
    return copy(ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, publishedSequence, publishedRevision,
        Optional.empty(), compactRevision);
  }

  public CommitState advanceCompactRevision(long newCompactRevision) {
    requireBackupWritersThawed();
    requireCompactRevision(newCompactRevision);
    return copy(ownerInstance, ownerEpoch, ownerLeaseDeadlineEpochMillis, nextStateVersion(),
        publishedSequence, publishedRevision, finalizedSequence, finalizedRevision,
        publication, newCompactRevision);
  }

  private void requireCompactRevision(long revision) {
    if (publication.isPresent() || revision < compactRevision || revision > finalizedRevision) {
      throw new IllegalStateException("compact revision is outside the finalized safe range");
    }
  }

  private void requireOwner(String expectedOwner, long expectedEpoch) {
    if (ownerInstance.isEmpty() || !ownerInstance.orElseThrow().equals(expectedOwner)
        || ownerEpoch != expectedEpoch) {
      throw new IllegalStateException("commit owner fencing token is stale");
    }
  }

  private void requireBackupWritersThawed() {
    if (backupMaintenanceFence.filter(BackupMaintenanceFence::admissionClosed).isPresent()) {
      throw new IllegalStateException("backup maintenance fence rejects new table-group writes");
    }
  }

  private CommitState copy(Optional<String> nextOwner, long nextEpoch, long nextLeaseDeadline,
      long nextVersion, long nextPublishedSequence, long nextPublishedRevision,
      long nextFinalizedSequence, long nextFinalizedRevision,
      Optional<PublicationSlot> nextPublication, long nextCompactRevision) {
    return copy(nextOwner, nextEpoch, nextLeaseDeadline, nextVersion, nextPublishedSequence,
        nextPublishedRevision, nextFinalizedSequence, nextFinalizedRevision, nextPublication,
        nextCompactRevision, authorizationBarrierGeneration);
  }

  private CommitState copy(Optional<String> nextOwner, long nextEpoch, long nextLeaseDeadline,
      long nextVersion, long nextPublishedSequence, long nextPublishedRevision,
      long nextFinalizedSequence, long nextFinalizedRevision,
      Optional<PublicationSlot> nextPublication, long nextCompactRevision,
      long nextAuthorizationBarrierGeneration) {
    return new CommitState(formatVersion, profileFingerprint, nextOwner, nextEpoch, nextLeaseDeadline, nextVersion,
        nextPublishedSequence, nextPublishedRevision, nextFinalizedSequence,
        nextFinalizedRevision, nextPublication, nextCompactRevision, eventRegistryNamespace,
        pendingEventRegistryNamespace, eventRegistryAttempts, authorizationBarrierEnabled,
        nextAuthorizationBarrierGeneration,
        compactOperationId, physicalCompactionSummary, backupMaintenanceFence,
        backupWriterTickets, backupFenceGeneration);
  }

  private long nextStateVersion() {
    return Math.addExact(stateVersion, 1);
  }

  private static void validateProfileFingerprint(ByteKey profileFingerprint) {
    if (profileFingerprint.length() != 32) {
      throw new IllegalArgumentException("invalid commit control state");
    }
  }

  private static void validateCountersAndWatermarks(long ownerEpoch, long stateVersion,
      long publishedSequence, long publishedRevision, long finalizedSequence,
      long finalizedRevision, long compactRevision) {
    if (ownerEpoch < 0 || stateVersion <= 0 || publishedSequence < 0 || publishedRevision <= 0
        || finalizedSequence < 0 || finalizedRevision <= 0 || compactRevision < 0
        || compactRevision > finalizedRevision) {
      throw new IllegalArgumentException("invalid commit control state");
    }
  }

  private static void validateOwnerLease(Optional<String> ownerInstance, long ownerEpoch,
      long ownerLeaseDeadlineEpochMillis) {
    if ((ownerEpoch == 0) != ownerInstance.isEmpty()
        || (ownerEpoch == 0) != (ownerLeaseDeadlineEpochMillis == 0)
        || ownerLeaseDeadlineEpochMillis < 0
        || ownerInstance.isPresent() && !validOwnerInstance(ownerInstance.orElseThrow())) {
      throw new IllegalArgumentException("invalid commit control state");
    }
  }

  private static void validatePublication(long publishedSequence, long publishedRevision,
      long finalizedSequence, long finalizedRevision, long ownerEpoch,
      Optional<PublicationSlot> publication) {
    if (publishedSequence < finalizedSequence || publishedSequence - finalizedSequence > 1) {
      throw new IllegalArgumentException("published and finalized sequences violate the one-slot bound");
    }
    if (publication.isEmpty()) {
      if (publishedSequence != finalizedSequence || publishedRevision != finalizedRevision) {
        throw new IllegalArgumentException("control state has an unaccounted publication gap");
      }
      return;
    }
    PublicationSlot slot = publication.orElseThrow();
    if (finalizedSequence == Long.MAX_VALUE) {
      throw new IllegalArgumentException("publication sequence is exhausted");
    }
    long expectedSequence = finalizedSequence + 1;
    if (publishedSequence != expectedSequence
        || slot.sequence() != publishedSequence || slot.revision() != publishedRevision
        || slot.baseSequence() != finalizedSequence || slot.baseRevision() != finalizedRevision
        || slot.ownerEpoch() > ownerEpoch) {
      throw new IllegalArgumentException("publication slot does not match control state");
    }
  }

  private static boolean validOwnerInstance(String ownerInstance) {
    return !ownerInstance.isBlank() && ownerInstance.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
        <= MAX_OWNER_INSTANCE_BYTES
        && ownerInstance.codePoints().noneMatch(Character::isISOControl);
  }

  private static void requireOwnerInstance(String ownerInstance) {
    if (!validOwnerInstance(Objects.requireNonNull(ownerInstance, "ownerInstance"))) {
      throw new IllegalArgumentException("invalid commit owner instance");
    }
  }
}
