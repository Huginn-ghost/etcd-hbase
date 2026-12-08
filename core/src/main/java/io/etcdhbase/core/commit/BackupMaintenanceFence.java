package io.etcdhbase.core.commit;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Durable state for one backup fence, stored in the authoritative commit control row. */
public record BackupMaintenanceFence(
    UUID operationId,
    long generation,
    String ownerInstance,
    long ownerEpoch,
    Phase phase,
    Optional<Cut> cut,
    String blockedReason) {
  public BackupMaintenanceFence {
    Objects.requireNonNull(operationId, "operationId");
    Objects.requireNonNull(ownerInstance, "ownerInstance");
    Objects.requireNonNull(phase, "phase");
    cut = Objects.requireNonNull(cut, "cut");
    Objects.requireNonNull(blockedReason, "blockedReason");
    if (generation <= 0 || ownerInstance.isBlank() || ownerEpoch <= 0
        || ownerInstance.length() > CommitState.MAX_OWNER_INSTANCE_BYTES
        || (phase == Phase.CUT_ESTABLISHED) != cut.isPresent()
        || (phase == Phase.BLOCKED) != !blockedReason.isBlank()
        || blockedReason.length() > 128
        || blockedReason.codePoints().anyMatch(Character::isISOControl)) {
      throw new IllegalArgumentException("invalid backup maintenance fence");
    }
  }

  public static BackupMaintenanceFence begin(UUID operationId, long generation,
      String ownerInstance, long ownerEpoch) {
    return new BackupMaintenanceFence(operationId, generation, ownerInstance, ownerEpoch,
        Phase.FENCING, Optional.empty(), "");
  }

  public BackupMaintenanceFence draining() {
    require(Phase.FENCING);
    return withPhase(Phase.DRAINING);
  }

  public BackupMaintenanceFence verifyingClosure() {
    if (phase != Phase.FENCING && phase != Phase.DRAINING) {
      throw new IllegalStateException("backup operation cannot verify closure from this phase");
    }
    return withPhase(Phase.VERIFYING_CLOSURE);
  }

  public BackupMaintenanceFence blocked(String reasonCode) {
    if (phase == Phase.CUT_ESTABLISHED || phase == Phase.ABORTED) {
      throw new IllegalStateException("terminal backup operation cannot become blocked");
    }
    if (reasonCode == null || !reasonCode.matches("[A-Z][A-Z0-9_]{0,127}")) {
      throw new IllegalArgumentException("invalid backup maintenance blocked reason");
    }
    return new BackupMaintenanceFence(operationId, generation, ownerInstance, ownerEpoch,
        Phase.BLOCKED, Optional.empty(), reasonCode);
  }

  public BackupMaintenanceFence resume() {
    require(Phase.BLOCKED);
    return withPhase(Phase.FENCING);
  }

  BackupMaintenanceFence cutEstablished(String tableGroupId, ByteKey profileFingerprint,
      long sequence, long revision, ByteKey closureDigest, ByteKey cutToken) {
    require(Phase.VERIFYING_CLOSURE);
    Objects.requireNonNull(tableGroupId, "tableGroupId");
    Objects.requireNonNull(profileFingerprint, "profileFingerprint");
    Objects.requireNonNull(closureDigest, "closureDigest");
    Objects.requireNonNull(cutToken, "cutToken");
    if (tableGroupId.isBlank() || tableGroupId.length() > 256
        || tableGroupId.codePoints().anyMatch(Character::isISOControl)
        || profileFingerprint.length() != 32 || closureDigest.length() != 32
        || cutToken.length() != 32 || sequence < 0 || revision < 0) {
      throw new IllegalArgumentException("invalid backup cut proof");
    }
    return new BackupMaintenanceFence(operationId, generation, ownerInstance, ownerEpoch,
        Phase.CUT_ESTABLISHED, Optional.of(new Cut(tableGroupId, profileFingerprint,
            generation, sequence, revision, closureDigest, cutToken)), "");
  }

  public BackupMaintenanceFence abortAfterDrain(long outstandingTickets, boolean publicationPending) {
    if ((phase != Phase.FENCING && phase != Phase.DRAINING && phase != Phase.VERIFYING_CLOSURE
        && phase != Phase.BLOCKED)
        || outstandingTickets != 0 || publicationPending) {
      throw new IllegalStateException("backup operation cannot abort before all writers drain");
    }
    return withPhase(Phase.ABORTED);
  }

  public boolean admissionClosed() {
    return phase != Phase.ABORTED;
  }

  private BackupMaintenanceFence withPhase(Phase next) {
    return new BackupMaintenanceFence(operationId, generation, ownerInstance, ownerEpoch,
        next, Optional.empty(), "");
  }

  private void require(Phase expected) {
    if (phase != expected) throw new IllegalStateException("invalid backup maintenance phase transition");
  }

  public enum Phase {
    FENCING,
    DRAINING,
    VERIFYING_CLOSURE,
    CUT_ESTABLISHED,
    BLOCKED,
    ABORTED
  }

  public record Cut(String tableGroupId, ByteKey profileFingerprint, long generation,
      long sequence, long revision, ByteKey closureDigest, ByteKey token) {
    public Cut {
      Objects.requireNonNull(tableGroupId, "tableGroupId");
      Objects.requireNonNull(profileFingerprint, "profileFingerprint");
      Objects.requireNonNull(closureDigest, "closureDigest");
      Objects.requireNonNull(token, "token");
      if (tableGroupId.isBlank() || profileFingerprint.length() != 32 || generation <= 0
          || sequence < 0 || revision < 0 || closureDigest.length() != 32 || token.length() != 32) {
        throw new IllegalArgumentException("invalid backup cut");
      }
    }
  }
}
