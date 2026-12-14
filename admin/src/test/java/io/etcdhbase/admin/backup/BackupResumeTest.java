package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.TableName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Focuses on restart and lost-ack decisions for one immutable generation. The real Admin, ACL,
 * snapshot, and ExportSnapshot behavior remains exercised by {@link BackupSnapshotExportIT}.
 */
final class BackupResumeTest {
  private static final String DIGEST_A = "a".repeat(64);
  private static final String DIGEST_B = "b".repeat(64);

  @Test
  void restartReadsProgressAndRejectsAChangedCutOrExportProof(@TempDir Path directory)
      throws Exception {
    BackupManifest plan = BackupSnapshotExportTest.versionTwoManifest();
    HBaseBackupCutReader.PersistedCut cut = cut(plan, 4, DIGEST_A, DIGEST_B);
    Path journalPath = directory.resolve("operation.json");

    var initial = BackupSnapshotExportJournal.startOrRead(journalPath, plan, cut);
    var progress = initial.tables().getFirst();
    assertEquals(HBaseSnapshotExporter.snapshotName(plan.operationId(), plan.generation(),
        progress.tableId()), progress.snapshotName());
    assertNull(progress.exportTreeSha256());

    var proof = plan.snapshotProof().tables().getFirst();
    var recorded = BackupSnapshotExportJournal.recordSnapshot(journalPath, initial, proof,
        proof.exportByteCount(), proof.exportFileCount());
    byte[] durableRecord = Files.readAllBytes(journalPath);

    var heartbeatedCut = withStateVersion(cut, cut.stateVersion() + 1);
    assertNotEquals(cut, heartbeatedCut,
        "the captured proof version remains part of the exact source record");
    assertTrue(cut.hasSameStableIdentity(heartbeatedCut));

    // A new command process may resume the same frozen cut after a legal owner heartbeat.
    var resumed = BackupSnapshotExportJournal.startOrRead(journalPath, plan, heartbeatedCut);
    assertEquals(recorded, resumed);
    assertArrayEquals(durableRecord, Files.readAllBytes(journalPath),
        "resume must read the original progress record without resetting it");

    var changedCut = cut(plan, 5, DIGEST_A, DIGEST_B);
    assertThrows(IOException.class,
        () -> BackupSnapshotExportJournal.startOrRead(journalPath, plan, changedCut));
    var changedGeneration = new HBaseBackupCutReader.PersistedCut(plan.operationId(),
        plan.generation() + 1, plan.source().tableGroupId(), ByteKey.copyOf(new byte[32]),
        0, 1, 4, 4, 2,
        ByteKey.copyOf(java.util.HexFormat.of().parseHex(DIGEST_A)),
        ByteKey.copyOf(java.util.HexFormat.of().parseHex(DIGEST_B)));
    assertThrows(IOException.class,
        () -> BackupSnapshotExportJournal.startOrRead(journalPath, plan, changedGeneration));
    var changedProof = new TableSnapshotProof(proof.tableId(), proof.physicalName(),
        proof.descriptorSha256(), proof.snapshotName(), DIGEST_B, proof.tableArtifactId(),
        proof.tableArtifactSha256(), proof.recordCount(), proof.cellCount(),
        proof.exportByteCount(), proof.exportFileCount());
    assertThrows(IOException.class, () -> BackupSnapshotExportJournal.recordSnapshot(journalPath,
        resumed, changedProof, proof.exportByteCount(), proof.exportFileCount()));
    assertArrayEquals(durableRecord, Files.readAllBytes(journalPath),
        "a conflicting cut or export proof must leave the original journal unchanged");
  }

  @Test
  void lostSnapshotAcknowledgementReadsTheSameRecordAndRetryDoesNotCreateAnotherName()
      throws Exception {
    UUID operationId = UUID.fromString("296f8cc5-024d-4b75-9cf4-fb2ad06bc917");
    long generation = 7;
    String snapshotName = HBaseSnapshotExporter.snapshotName(operationId, generation, "primary");
    TableName table = TableName.valueOf("test:primary");
    AtomicReference<TableName> durableSnapshot = new AtomicReference<>();
    AtomicInteger createCount = new AtomicInteger();
    List<String> lookupNames = new ArrayList<>();

    HBaseSnapshotExporter.SnapshotLookup lookup = name -> {
      lookupNames.add(name);
      return durableSnapshot.get();
    };
    HBaseSnapshotExporter.SnapshotRequest create = (name, requestedTable) -> {
      assertEquals(snapshotName, name);
      assertEquals(table, requestedTable);
      createCount.incrementAndGet();
      durableSnapshot.set(requestedTable); // The remote side committed before the ACK was lost.
      throw new IOException("simulated lost acknowledgement after snapshot creation");
    };

    HBaseSnapshotExporter.ensureSnapshot(lookup, create, snapshotName, table);
    // Simulate process restart: the deterministic record already exists, so no new create is sent.
    HBaseSnapshotExporter.ensureSnapshot(lookup, (name, ignored) -> {
      throw new AssertionError("retry must not create a duplicate snapshot");
    }, snapshotName, table);

    assertEquals(1, createCount.get());
    assertEquals(List.of(snapshotName, snapshotName, snapshotName, snapshotName), lookupNames,
        "initial lookup, lost-ACK readback, post-create verification, and resume use one name");
    assertEquals(table, durableSnapshot.get());
  }

  @Test
  void unknownSnapshotOutcomeFailsClosedWhenTheOriginalRecordIsMissingOrMismatched()
      throws Exception {
    String snapshotName = HBaseSnapshotExporter.snapshotName(UUID.randomUUID(), 2, "primary");
    TableName expected = TableName.valueOf("test:primary");

    assertThrows(IOException.class, () -> HBaseSnapshotExporter.ensureSnapshot(name -> null,
        (name, table) -> { throw new IOException("unknown acknowledgement without a record"); },
        snapshotName, expected));

    AtomicInteger lookups = new AtomicInteger();
    AtomicInteger creates = new AtomicInteger();
    assertThrows(IOException.class, () -> HBaseSnapshotExporter.ensureSnapshot(name ->
        lookups.incrementAndGet() == 1 ? null : TableName.valueOf("test:other"), (name, table) -> {
          creates.incrementAndGet();
          throw new IOException("snapshot acknowledgement was lost");
        }, snapshotName, expected));
    assertEquals(1, creates.get());
    assertEquals(2, lookups.get(), "mismatched readback fails before any new snapshot request");
  }

  private static HBaseBackupCutReader.PersistedCut cut(BackupManifest plan, long sequence,
      String closureDigest, String controlDigest) {
    return new HBaseBackupCutReader.PersistedCut(plan.operationId(), plan.generation(),
        plan.source().tableGroupId(), ByteKey.copyOf(new byte[32]), 0, 1, sequence, 4, 2,
        ByteKey.copyOf(java.util.HexFormat.of().parseHex(closureDigest)),
        ByteKey.copyOf(java.util.HexFormat.of().parseHex(controlDigest)));
  }

  private static HBaseBackupCutReader.PersistedCut withStateVersion(
      HBaseBackupCutReader.PersistedCut cut, long stateVersion) {
    return new HBaseBackupCutReader.PersistedCut(cut.operationId(), cut.generation(),
        cut.tableGroupId(), cut.profileFingerprint(), cut.ownerEpoch(), stateVersion,
        cut.sequence(), cut.revision(), cut.compactRevision(), cut.closureDigest(),
        cut.sanitizedControlStateDigest());
  }
}
