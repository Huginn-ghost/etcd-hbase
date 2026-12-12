package io.etcdhbase.hbase.backup;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.GcCheckpoint;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.PhysicalCompactionSummary;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.junit.jupiter.api.Test;

final class HBaseBackupCutReaderTest {
  private static final byte[] FAMILY = {'d'};
  private static final byte[] STATE_QUALIFIER = {'s'};
  private static final String OWNER = "backup-owner";
  private static final long OWNER_EPOCH = 2;
  private static final long GENERATION = 3;
  private static final UUID OPERATION =
      UUID.fromString("00000000-0000-0000-0000-000000000003");
  private static final SystemTableBinding BINDING = new SystemTableBinding(
      TableName.valueOf("backup_cut_control"), FAMILY, "backup-cut-group", "backup-cut-salt",
      new HashSaltStrategy());

  @Test
  void ownerHeartbeatsBeforeDuringAndAfterExportKeepStableIdentityAndAdvanceProofVersion()
      throws IOException {
    CommitState beforeExport = controlState(10, 4, 0, 1_000, 13, GENERATION, OPERATION);
    var initialCut = readCut(beforeExport, OPERATION, GENERATION);

    CommitState duringExport = beforeExport.heartbeat(OWNER, OWNER_EPOCH, 2_000);
    var exportCut = readCut(duringExport, OPERATION, GENERATION);
    CommitState beforeResume = duringExport.heartbeat(OWNER, OWNER_EPOCH, 3_000);
    var resumedCut = readCut(beforeResume, OPERATION, GENERATION);

    assertNotEquals(beforeExport.ownerLeaseDeadlineEpochMillis(),
        duringExport.ownerLeaseDeadlineEpochMillis());
    assertNotEquals(beforeExport.stateVersion(), duringExport.stateVersion());
    assertNotEquals(initialCut.stateVersion(), exportCut.stateVersion());
    assertNotEquals(initialCut, exportCut,
        "record equality must retain the exact state version used by the source proof");
    assertTrue(initialCut.hasSameStableIdentity(exportCut));
    assertTrue(initialCut.hasSameStableIdentity(resumedCut));
  }

  @Test
  void cutCoordinatesRemainBoundAndForeignFenceIdentityIsRejected() throws IOException {
    var original = readCut(controlState(10, 4, 0, 1_000, 13, GENERATION, OPERATION),
        OPERATION, GENERATION);
    var sequenceChanged = readCut(controlState(11, 4, 0, 1_000, 13, GENERATION, OPERATION),
        OPERATION, GENERATION);
    var revisionChanged = readCut(controlState(11, 5, 0, 1_000, 13, GENERATION, OPERATION),
        OPERATION, GENERATION);
    var compactRevisionChanged = readCut(
        controlState(11, 5, 2, 1_000, 13, GENERATION, OPERATION), OPERATION, GENERATION);

    assertNotEquals(original, sequenceChanged);
    assertFalse(original.hasSameStableIdentity(sequenceChanged));
    assertNotEquals(original, revisionChanged);
    assertFalse(original.hasSameStableIdentity(revisionChanged));
    assertNotEquals(revisionChanged, compactRevisionChanged);
    assertFalse(revisionChanged.hasSameStableIdentity(compactRevisionChanged));
    assertNotEquals(original.sanitizedControlStateDigest(),
        revisionChanged.sanitizedControlStateDigest());
    var ownerEpochChanged = readCut(controlState(10, 4, 0, 1_000, 13, GENERATION, OPERATION,
        Optional.empty(), OWNER_EPOCH + 1), OPERATION, GENERATION);
    assertNotEquals(original.sanitizedControlStateDigest(),
        ownerEpochChanged.sanitizedControlStateDigest());
    assertFalse(original.hasSameStableIdentity(ownerEpochChanged));
    assertThrows(IOException.class, () -> readCut(
        controlState(10, 4, 0, 1_000, 13, GENERATION, UUID.randomUUID()), OPERATION, GENERATION));
    assertThrows(IOException.class, () -> readCut(
        controlState(10, 4, 0, 1_000, 13, GENERATION + 1, OPERATION), OPERATION, GENERATION));
  }

  @Test
  void heartbeatKeepsSanitizedCutStableWhenACompactionReceiptExists() throws IOException {
    CommitState state = controlStateWithSummary();
    CommitState heartbeated = state.heartbeat(OWNER, OWNER_EPOCH, 2_000);

    var original = readCut(state, OPERATION, GENERATION);
    var renewed = readCut(heartbeated, OPERATION, GENERATION);

    assertNotEquals(original.stateVersion(), renewed.stateVersion());
    assertNotEquals(original, renewed);
    assertTrue(original.hasSameStableIdentity(renewed));
  }

  private static HBaseBackupCutReader.PersistedCut readCut(CommitState state,
      UUID operationId, long generation) throws IOException {
    Connection connection = mock(Connection.class);
    Table table = mock(Table.class);
    when(connection.getTable(BINDING.table())).thenReturn(table);
    KeyValue stateCell = new KeyValue(BINDING.controlRow(), FAMILY, STATE_QUALIFIER, 1L,
        CommitControlMessages.encode(state));
    when(table.get(any(Get.class))).thenReturn(Result.create(List.of(stateCell)));

    return new HBaseBackupCutReader().read(connection, BINDING, operationId, generation);
  }

  private static CommitState controlState(long sequence, long revision, long compactRevision,
      long leaseDeadline, long stateVersion, long generation, UUID operationId) {
    return controlState(sequence, revision, compactRevision, leaseDeadline, stateVersion,
        generation, operationId, Optional.empty());
  }

  private static CommitState controlState(long sequence, long revision, long compactRevision,
      long leaseDeadline, long stateVersion, long generation, UUID operationId,
      Optional<PhysicalCompactionSummary> summary) {
    return controlState(sequence, revision, compactRevision, leaseDeadline, stateVersion,
        generation, operationId, summary, OWNER_EPOCH);
  }

  private static CommitState controlState(long sequence, long revision, long compactRevision,
      long leaseDeadline, long stateVersion, long generation, UUID operationId,
      Optional<PhysicalCompactionSummary> summary, long ownerEpoch) {
    ByteKey profile = BINDING.profileFingerprint();
    var cut = new BackupMaintenanceFence.Cut(BINDING.tableGroupId(), profile, generation,
        sequence, revision, digest(4), digest(5));
    var fence = new BackupMaintenanceFence(operationId, generation, OWNER, ownerEpoch,
        BackupMaintenanceFence.Phase.CUT_ESTABLISHED, Optional.of(cut), "");
    ByteKey eventNamespace = ByteKey.copyOf(new byte[16]);
    Optional<InvocationId> compactOperation = summary.map(PhysicalCompactionSummary::operationId);
    return CommitState.restore(CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION, profile,
        Optional.of(OWNER), ownerEpoch, leaseDeadline, stateVersion, sequence, revision,
        sequence, revision, Optional.empty(), compactRevision, Optional.of(eventNamespace),
        Optional.empty(), 1, true, 1, compactOperation, summary, Optional.of(fence), List.of(),
        generation);
  }

  private static CommitState controlStateWithSummary() {
    ByteKey profile = BINDING.profileFingerprint();
    ByteKey eventNamespace = ByteKey.copyOf(new byte[16]);
    var registries = new GcCheckpoint.RegistryBinding(profile, ByteKey.copyOf(new byte[16]),
        ByteKey.copyOf(new byte[16]), eventNamespace);
    InvocationId operation = InvocationId.create();
    var summary = new PhysicalCompactionSummary(operation, 5, OWNER_EPOCH, 1, 0, 0, 0, 0,
        registries, 1, 1, PhysicalCompactionSummary.allDomains(), digest(6));
    return controlState(10, 4, 0, 1_000, 13, GENERATION, OPERATION, Optional.of(summary));
  }

  private static ByteKey digest(int value) {
    byte[] bytes = new byte[32];
    bytes[0] = (byte) value;
    return ByteKey.copyOf(bytes);
  }
}
