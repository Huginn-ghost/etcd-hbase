package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.UUID;
import java.util.List;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

final class BackupSnapshotExportTest {
  @Test
  void snapshotIdentityIsStableAndBoundToOperationGenerationAndTable() {
    UUID operation = UUID.fromString("adf82f13-c960-496d-9e8a-a5bbcd31052b");

    String original = HBaseSnapshotExporter.snapshotName(operation, 4, "primary");

    assertEquals(original, HBaseSnapshotExporter.snapshotName(operation, 4, "primary"));
    assertNotEquals(original, HBaseSnapshotExporter.snapshotName(operation, 5, "primary"));
    assertNotEquals(original, HBaseSnapshotExporter.snapshotName(operation, 4, "history"));
    assertNotEquals(original, HBaseSnapshotExporter.snapshotName(UUID.randomUUID(), 4, "primary"));
    assertThrows(IllegalArgumentException.class,
        () -> HBaseSnapshotExporter.snapshotName(operation, 0, "primary"));
  }

  @Test
  void descriptorSummaryUsesAStableSha256OverTheCanonicalHBaseSchema() {
    var name = TableName.valueOf("j57_export_descriptor_test");
    var family = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("cf")).build();
    var original = TableDescriptorBuilder.newBuilder(name).setColumnFamily(family).build();
    var changedFamily = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("cf"))
        .setMaxVersions(3).build();
    var changed = TableDescriptorBuilder.newBuilder(name).setColumnFamily(changedFamily).build();

    String digest = HBaseSnapshotExporter.descriptorSha256(original);

    assertTrue(digest.matches("[0-9a-f]{64}"));
    assertEquals(digest, HBaseSnapshotExporter.descriptorSha256(original));
    assertNotEquals(digest, HBaseSnapshotExporter.descriptorSha256(changed));
    assertNotEquals(digest, original.getDescriptorHash());
  }

  @Test
  void versionTwoProofRequiresTheExactNonControlRestoreRootRecordPolicy() {
    BackupManifest manifest = BackupManifestFixtures.versionTwoManifest();

    assertTrue(BackupManifestValidator.validateCommonModel(manifest,
        BackupManifestLimits.defaults()).violations().isEmpty());

    SnapshotProof proof = manifest.snapshotProof();
    List<Integer> narrowed = proof.retainedSystemRecordTypeIds().subList(0,
        proof.retainedSystemRecordTypeIds().size() - 1);
    BackupManifest invalid = new BackupManifest(manifest.formatVersion(), manifest.operationId(),
        manifest.source(), manifest.generation(), manifest.formatProfile(), manifest.boundary(),
        manifest.coverage(), manifest.referenceClosure(), manifest.tables(), manifest.artifacts(),
        manifest.completion(), new SnapshotProof(proof.proofVersion(), proof.logicalFormatVersion(),
            proof.operationId(), proof.generation(), proof.ownerEpoch(), proof.stateVersion(),
            proof.sequence(), proof.revision(), proof.compactRevision(),
            proof.closureRecordCount(), proof.closureDigestSha256(),
            proof.sanitizedControlStateSha256(), proof.auxiliaryArtifactId(),
            proof.auxiliaryRecordCount(), proof.eventArtifactId(), proof.eventRecordCount(),
            proof.closureArtifactId(), narrowed, proof.tables()));

    assertTrue(BackupManifestValidator.validateCommonModel(invalid,
        BackupManifestLimits.defaults()).violations()
        .contains("snapshotProof:retention-policy-mismatch"));
  }

  @Test
  void versionTwoProofRejectsNegativeCellCounts() {
    BackupManifest manifest = BackupManifestFixtures.versionTwoManifest();
    SnapshotProof proof = manifest.snapshotProof();
    TableSnapshotProof table = proof.tables().getFirst();
    TableSnapshotProof invalidTable = new TableSnapshotProof(table.tableId(), table.physicalName(),
        table.descriptorSha256(), table.snapshotName(), table.exportTreeSha256(),
        table.tableArtifactId(), table.tableArtifactSha256(), table.recordCount(), -1,
        table.exportByteCount(), table.exportFileCount());
    SnapshotProof invalidProof = new SnapshotProof(proof.proofVersion(),
        proof.logicalFormatVersion(), proof.operationId(), proof.generation(), proof.ownerEpoch(),
        proof.stateVersion(), proof.sequence(), proof.revision(), proof.compactRevision(),
        proof.closureRecordCount(),
        proof.closureDigestSha256(), proof.sanitizedControlStateSha256(),
        proof.auxiliaryArtifactId(), proof.auxiliaryRecordCount(), proof.eventArtifactId(),
        proof.eventRecordCount(), proof.closureArtifactId(), proof.retainedSystemRecordTypeIds(),
        List.of(invalidTable));
    BackupManifest invalid = new BackupManifest(manifest.formatVersion(), manifest.operationId(),
        manifest.source(), manifest.generation(), manifest.formatProfile(), manifest.boundary(),
        manifest.coverage(), manifest.referenceClosure(), manifest.tables(), manifest.artifacts(),
        manifest.completion(), invalidProof);

    assertTrue(BackupManifestValidator.validateCommonModel(invalid,
        BackupManifestLimits.defaults()).violations()
        .contains("snapshotProof:table-record-count-invalid"));
  }

  @Test
  void versionTwoProofRequiresTheOriginalRestoreRootCutIdentity() {
    BackupManifest manifest = BackupManifestFixtures.versionTwoManifest();
    SnapshotProof proof = manifest.snapshotProof();
    SnapshotProof missingCutIdentity = new SnapshotProof(proof.proofVersion(),
        proof.logicalFormatVersion(), proof.operationId(), proof.generation(), proof.ownerEpoch(),
        0L, proof.sequence(), proof.revision(), proof.compactRevision(), proof.closureRecordCount(),
        proof.closureDigestSha256(), proof.sanitizedControlStateSha256(),
        proof.auxiliaryArtifactId(), proof.auxiliaryRecordCount(), proof.eventArtifactId(),
        proof.eventRecordCount(), proof.closureArtifactId(), proof.retainedSystemRecordTypeIds(),
        proof.tables());
    BackupManifest invalid = new BackupManifest(manifest.formatVersion(), manifest.operationId(),
        manifest.source(), manifest.generation(), manifest.formatProfile(), manifest.boundary(),
        manifest.coverage(), manifest.referenceClosure(), manifest.tables(), manifest.artifacts(),
        manifest.completion(), missingCutIdentity);

    assertTrue(BackupManifestValidator.validateCommonModel(invalid,
        BackupManifestLimits.defaults()).violations().contains("snapshotProof:cut-mismatch"));
  }

  @Test
  void legacyCompleteBackupProofRemainsReadableButHasNoRestoreRootCutIdentity() {
    BackupManifest current = BackupManifestFixtures.versionTwoManifest();
    SnapshotProof proof = current.snapshotProof();
    SnapshotProof legacy = new SnapshotProof(1,
        SnapshotRecordArtifactWriter.LEGACY_FORMAT_VERSION, proof.operationId(),
        proof.generation(), null, null, proof.sequence(), proof.revision(),
        proof.compactRevision(), proof.closureRecordCount(), proof.closureDigestSha256(),
        proof.sanitizedControlStateSha256(), proof.auxiliaryArtifactId(),
        proof.auxiliaryRecordCount(), proof.eventArtifactId(), proof.eventRecordCount(),
        proof.closureArtifactId(), proof.retainedSystemRecordTypeIds(), proof.tables());
    BackupManifest legacyManifest = new BackupManifest(current.formatVersion(),
        current.operationId(), current.source(), current.generation(), current.formatProfile(),
        current.boundary(), current.coverage(), current.referenceClosure(), current.tables(),
        current.artifacts(), current.completion(), legacy);

    assertTrue(BackupManifestValidator.validateCommonModel(legacyManifest,
        BackupManifestLimits.defaults()).violations().isEmpty());
    assertNull(legacy.ownerEpoch());
    assertNull(legacy.stateVersion());
  }

  @Test
  void versionOneManifestRoundTripsWithoutTheSnapshotProof() throws IOException {
    BackupManifest snapshot = BackupManifestFixtures.versionTwoManifest();
    BackupManifest legacy = new BackupManifest(BackupManifest.CURRENT_FORMAT_VERSION,
        snapshot.operationId(), snapshot.source(), snapshot.generation(), snapshot.formatProfile(),
        snapshot.boundary(), snapshot.coverage(), snapshot.referenceClosure(), snapshot.tables(),
        snapshot.artifacts(), Completion.INCOMPLETE);
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
        BackupManifestLimits.defaults()).write(legacy, encoded);

    byte[] bytes = encoded.toByteArray();
    BackupManifest parsed = new BackupManifestJsonReader(bytes.length,
        BackupManifestLimits.defaults()).read(new ByteArrayInputStream(bytes));

    assertEquals(legacy, parsed);
    assertNull(parsed.snapshotProof());
  }

  @Test
  void versionTwoSnapshotProofRoundTripsItsPersistedSourceCutIdentity() throws IOException {
    BackupManifest manifest = BackupManifestFixtures.versionTwoManifest();
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
        BackupManifestLimits.defaults()).write(manifest, encoded);

    BackupManifest parsed = new BackupManifestJsonReader(encoded.size(),
        BackupManifestLimits.defaults()).read(new ByteArrayInputStream(encoded.toByteArray()));

    assertEquals(manifest, parsed);
    assertEquals(3L, parsed.snapshotProof().ownerEpoch());
    assertEquals(5L, parsed.snapshotProof().stateVersion());
  }
}
