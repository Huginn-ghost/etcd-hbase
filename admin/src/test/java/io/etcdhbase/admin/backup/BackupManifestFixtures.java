package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSummary;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import java.util.List;
import java.util.UUID;

final class BackupManifestFixtures {
  private BackupManifestFixtures() {}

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
