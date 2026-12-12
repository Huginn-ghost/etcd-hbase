package io.etcdhbase.hbase.backup;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;

/** Reads and verifies the durable J57.2 cut without returning or persisting its fencing token. */
public final class HBaseBackupCutReader {
  private static final byte[] STATE_QUALIFIER = {'s'};
  private static final long SANITIZED_LEASE_DEADLINE_EPOCH_MILLIS = 1L;
  private static final long MINIMUM_SANITIZED_STATE_VERSION = 1L;

  public record PersistedCut(
      UUID operationId,
      long generation,
      String tableGroupId,
      ByteKey profileFingerprint,
      long ownerEpoch,
      long stateVersion,
      long sequence,
      long revision,
      long compactRevision,
      ByteKey closureDigest,
      ByteKey sanitizedControlStateDigest) {
    public PersistedCut {
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(tableGroupId, "tableGroupId");
      Objects.requireNonNull(profileFingerprint, "profileFingerprint");
      Objects.requireNonNull(closureDigest, "closureDigest");
      Objects.requireNonNull(sanitizedControlStateDigest, "sanitizedControlStateDigest");
      if (generation <= 0 || tableGroupId.isBlank() || profileFingerprint.length() != 32
          || ownerEpoch < 0 || stateVersion <= 0
          || sequence < 0 || revision <= 0 || compactRevision < 0 || compactRevision > revision
          || closureDigest.length() != 32 || sanitizedControlStateDigest.length() != 32) {
        throw new IllegalArgumentException("invalid persisted backup cut");
      }
    }

    /**
     * Compares the frozen cut while allowing the live control row's heartbeat version to advance.
     * The record's stateVersion remains the exact version captured for the source proof.
     */
    public boolean hasSameStableIdentity(PersistedCut other) {
      return other != null
          && operationId.equals(other.operationId)
          && generation == other.generation
          && tableGroupId.equals(other.tableGroupId)
          && profileFingerprint.equals(other.profileFingerprint)
          && ownerEpoch == other.ownerEpoch
          && sequence == other.sequence
          && revision == other.revision
          && compactRevision == other.compactRevision
          && closureDigest.equals(other.closureDigest)
          && sanitizedControlStateDigest.equals(other.sanitizedControlStateDigest);
    }
  }

  /** Requires the exact published J57.2 operation and a drained CUT_ESTABLISHED state. */
  public PersistedCut read(Connection connection, SystemTableBinding binding,
      UUID operationId, long generation) throws IOException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(binding, "binding");
    Objects.requireNonNull(operationId, "operationId");
    if (generation <= 0) throw new IllegalArgumentException("invalid backup generation");

    Result row;
    try (var table = connection.getTable(binding.table())) {
      Get request = new Get(binding.controlRow()).setConsistency(Consistency.STRONG)
          .addColumn(binding.family(), STATE_QUALIFIER);
      row = table.get(request);
    }
    var cells = row.rawCells();
    if (row.isEmpty() || cells == null || cells.length != 1
        || !CellUtil.matchingFamily(cells[0], binding.family())
        || !CellUtil.matchingQualifier(cells[0], STATE_QUALIFIER)) {
      throw new IOException("durable backup control row is missing or has an unexpected layout");
    }

    CommitState state;
    try {
      state = CommitControlMessages.decode(CellUtil.cloneValue(cells[0]));
    } catch (IllegalArgumentException malformed) {
      throw new IOException("durable backup control state is invalid", malformed);
    }
    BackupMaintenanceFence fence = state.backupMaintenanceFence().orElse(null);
    BackupMaintenanceFence.Cut cut = fence == null ? null : fence.cut().orElse(null);
    if (fence == null || cut == null || !fence.operationId().equals(operationId)
        || fence.generation() != generation
        || fence.phase() != BackupMaintenanceFence.Phase.CUT_ESTABLISHED
        || state.backupFenceGeneration() != generation
        || !state.profileFingerprint().equals(binding.profileFingerprint())
        || !cut.tableGroupId().equals(binding.tableGroupId())
        || !cut.profileFingerprint().equals(binding.profileFingerprint())
        || cut.generation() != generation || !state.backupWriterTickets().isEmpty()
        || state.publication().isPresent() || state.publishedSequence() != cut.sequence()
        || state.finalizedSequence() != cut.sequence()
        || state.publishedRevision() != cut.revision()
        || state.finalizedRevision() != cut.revision()) {
      throw new IOException("durable HBase state does not contain the requested consistent cut");
    }

    byte[] sanitized = sanitizedState(state);
    return new PersistedCut(operationId, generation, binding.tableGroupId(),
        binding.profileFingerprint(), state.ownerEpoch(), state.stateVersion(),
        cut.sequence(), cut.revision(),
        state.compactRevision(), cut.closureDigest(), ByteKey.copyOf(sha256(sanitized)));
  }

  /** Removes volatile liveness and private maintenance data from the stable cut identity. */
  public static byte[] sanitizedState(CommitState state) {
    Objects.requireNonNull(state, "state");
    // Preserve owner fencing while ensuring a copied backup never carries a live lease.
    long stableLeaseDeadline = state.ownerEpoch() == 0
        ? 0 : SANITIZED_LEASE_DEADLINE_EPOCH_MILLIS;
    // Keep the minimum version that still validates retained receipt and fence generations.
    long stableStateVersion = state.physicalCompactionSummary()
        .map(summary -> summary.generation()).orElse(MINIMUM_SANITIZED_STATE_VERSION);
    stableStateVersion = Math.max(stableStateVersion, state.backupFenceGeneration());
    CommitState sanitized = CommitState.restore(state.formatVersion(), state.profileFingerprint(),
        state.ownerInstance(), state.ownerEpoch(), stableLeaseDeadline,
        stableStateVersion, state.publishedSequence(), state.publishedRevision(),
        state.finalizedSequence(), state.finalizedRevision(), state.publication(),
        state.compactRevision(), state.eventRegistryNamespace(),
        state.pendingEventRegistryNamespace(), state.eventRegistryAttempts(),
        state.supportsAuthorizationBarrier(), state.authorizationBarrierGeneration(),
        state.compactOperationId(), state.physicalCompactionSummary(), Optional.empty(), List.of(),
        state.backupFenceGeneration());
    return CommitControlMessages.encode(sanitized);
  }

  private static byte[] sha256(byte[] content) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(content);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }
}
