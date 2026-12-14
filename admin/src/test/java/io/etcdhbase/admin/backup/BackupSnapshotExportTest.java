package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSummary;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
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
    BackupManifest manifest = versionTwoManifest();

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
    BackupManifest manifest = versionTwoManifest();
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
    BackupManifest manifest = versionTwoManifest();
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
    BackupManifest current = versionTwoManifest();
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
    BackupManifest snapshot = versionTwoManifest();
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
    BackupManifest manifest = versionTwoManifest();
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
        BackupManifestLimits.defaults()).write(manifest, encoded);

    BackupManifest parsed = new BackupManifestJsonReader(encoded.size(),
        BackupManifestLimits.defaults()).read(new ByteArrayInputStream(encoded.toByteArray()));

    assertEquals(manifest, parsed);
    assertEquals(3L, parsed.snapshotProof().ownerEpoch());
    assertEquals(5L, parsed.snapshotProof().stateVersion());
  }

  static BackupManifest versionTwoManifest() {
    UUID operation = UUID.fromString("d1f90b14-64af-4e84-a9b8-8592fd8d3bf8");
    String digest = "a".repeat(64);
    TableSummary table = new TableSummary("primary", "test:primary", 1, 1, digest);
    TableSnapshotProof tableProof = new TableSnapshotProof("primary", "test:primary", digest,
        HBaseSnapshotExporter.snapshotName(operation, 2, "primary"), digest, "table-data",
        digest, 0, 0, 10, 1);
    List<Artifact> artifacts = List.of(
        new Artifact("table-data", ArtifactKind.TABLE_DATA, "primary", 1, digest,
            ArtifactState.SEALED),
        new Artifact("auxiliary", ArtifactKind.AUXILIARY_DATA, null, 1, digest,
            ArtifactState.SEALED),
        new Artifact("events", ArtifactKind.EVENT_DATA, null, 1, digest, ArtifactState.SEALED),
        new Artifact("closure", ArtifactKind.REFERENCE_CLOSURE, null, 1, digest,
            ArtifactState.SEALED));
    var retainedTypes = GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES.stream()
        .map(io.etcdhbase.core.commit.SystemRecordType::id).toList();
    SnapshotProof proof = new SnapshotProof(2, SnapshotRecordArtifactWriter.FORMAT_VERSION,
        operation, 2, 3L, 5L, 4, 4, 2, 1, digest, digest, "auxiliary", 0, "events", 0, "closure",
        retainedTypes, List.of(tableProof));
    return new BackupManifest(BackupManifest.SNAPSHOT_FORMAT_VERSION, operation,
        new BackupManifest.SourceIdentity("trust", "cluster", "group"), 2,
        new BackupManifest.FormatProfile(1, "salt", "hash", 1, 16, 1, "SINGLE_TABLE"),
        new BackupManifest.Boundary(4, 4, 2),
        new BackupManifest.Coverage(false, 0, false, 0, 0, 0),
        new BackupManifest.ReferenceClosure("closure", 1, false), List.of(table), artifacts,
        Completion.INCOMPLETE, proof);
  }
}
