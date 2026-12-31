package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;
import java.util.UUID;

/** Durable admission ticket held from before the first side effect through physical drain. */
public record BackupWriterTicket(UUID ticketId, String tableGroupId,
    ByteKey profileFingerprint, long generation,
    String ownerInstance, long ownerEpoch, Kind kind) {
  public BackupWriterTicket {
    Objects.requireNonNull(ticketId, "ticketId");
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(profileFingerprint, "profileFingerprint");
    Objects.requireNonNull(ownerInstance, "ownerInstance");
    Objects.requireNonNull(kind, "kind");
    if (tableGroupId.isBlank() || tableGroupId.length() > 256
        || tableGroupId.codePoints().anyMatch(Character::isISOControl)
        || profileFingerprint.length() != 32 || generation < 0 || ownerEpoch <= 0
        || ownerInstance.isBlank() || ownerInstance.length() > CommitState.MAX_OWNER_INSTANCE_BYTES) {
      throw new IllegalArgumentException("invalid backup writer ticket");
    }
  }

  /** Admission was rejected before a new ticket could be persisted. */
  public static final class AdmissionException extends IllegalStateException {
    private static final long serialVersionUID = 1L;
    public enum Reason { FENCED, STALE, LIMIT, DUPLICATE, INCOMPLETE_FORMAT }

    private final Reason reason;

    public AdmissionException(Reason reason) {
      super("backup writer admission rejected: " + reason.name());
      this.reason = reason;
    }

    public Reason reason() { return reason; }
  }

  /** The ticket set is inconsistent with the control row that carries it. */
  public static final class InvalidRecordException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;
    public enum Reason { LIMIT, DUPLICATE, MIXED_GROUPS, PROFILE, FUTURE_GENERATION, FUTURE_EPOCH }

    private final Reason reason;

    public InvalidRecordException(Reason reason) {
      super("invalid backup writer ticket record: " + reason.name());
      this.reason = reason;
    }

    public Reason reason() { return reason; }
  }

  public enum Kind {
    OWNER_MUTATION,
    LEASE_GRANT,
    LEASE_RENEWAL,
    LEASE_REVOCATION,
    LEASE_EXPIRY,
    GC,
    HISTORY_GC,
    PHYSICAL_GC,
    EVENT_BACKFILL,
    PIN_UPDATE,
    WATCH_UPDATE,
    PRODUCER,
    COMPACTION
  }
}
