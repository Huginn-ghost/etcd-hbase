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
