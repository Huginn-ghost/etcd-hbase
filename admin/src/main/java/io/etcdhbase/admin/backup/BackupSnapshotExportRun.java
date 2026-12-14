package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.security.User;

/**
 * Owns the mutable state for one snapshot-export operation. The connection, identity and
 * configuration are borrowed from the enclosing management-identity scope; this object closes
 * only per-operation Admin, scanner and file resources at their use sites.
 */
final class BackupSnapshotExportRun {
  private static final HexFormat HEX = HexFormat.of();

  private final BackupManifest plan;
  private final Connection connection;
  private final User user;
  private final Configuration configuration;
  private final M3TableGroupPlan tablePlan;
  private final Path manifestPath;
  private final Path artifactsDirectory;
  private final HBaseBackupCutReader cutReader;
  private final HBaseBackupCutReader.PersistedCut cut;
  private final List<BackupSnapshotExportCommand.PlannedTable> tables;
  private final Map<ArtifactKind, String> domainArtifactIds;
  private final Map<ArtifactKind, Long> domainRecordCounts = new EnumMap<>(ArtifactKind.class);
  private final Map<String, Artifact> currentArtifacts = new HashMap<>();
  private final Map<String, Path> artifactPaths = new LinkedHashMap<>();
  private final List<TableSnapshotProof> snapshotProofs = new ArrayList<>();
  private final List<TableSnapshotProof> tableProofs = new ArrayList<>();
  private final Path journalPath;
  private BackupSnapshotExportJournal.Journal journal;

  private BackupSnapshotExportRun(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path manifestPath,
      Path artifactsDirectory, HBaseBackupCutReader cutReader,
      HBaseBackupCutReader.PersistedCut cut,
      List<BackupSnapshotExportCommand.PlannedTable> tables,
      Map<ArtifactKind, String> domainArtifactIds, Path journalPath,
      BackupSnapshotExportJournal.Journal journal) {
    this.plan = plan;
    this.connection = connection;
    this.user = user;
    this.configuration = configuration;
    this.tablePlan = tablePlan;
    this.manifestPath = manifestPath;
    this.artifactsDirectory = artifactsDirectory;
    this.cutReader = cutReader;
    this.cut = cut;
    this.tables = List.copyOf(tables);
    this.domainArtifactIds = Map.copyOf(domainArtifactIds);
    this.journalPath = journalPath;
    this.journal = journal;
  }

  /** Reads and binds the durable cut and operation journal before updating the manifest. */
  static BackupSnapshotExportRun start(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path operationDirectory,
      Path manifestPath) throws Exception {
    SystemTableBinding system = tablePlan.system();
    HBaseBackupCutReader cutReader = new HBaseBackupCutReader();
    BackupSnapshotExportCommand.requireClusterIdentity(connection, plan.source().clusterId());
    HBaseBackupCutReader.PersistedCut cut = cutReader.read(connection, system,
        plan.operationId(), plan.generation());
    BackupSnapshotExportCommand.requireCutMatchesManifestSource(plan, cut);
    List<BackupSnapshotExportCommand.PlannedTable> tables =
        BackupSnapshotExportCommand.resolveTables(plan, tablePlan);
    Map<ArtifactKind, String> domainArtifactIds =
        BackupSnapshotExportCommand.resolveDomainArtifactIds(plan);
    Path artifactsDirectory = operationDirectory.resolve("artifacts");
    BackupSnapshotExportCommand.ensureDirectory(artifactsDirectory);
    Path journalPath = operationDirectory.resolve("operation.json");
    BackupSnapshotExportJournal.Journal journal =
        BackupSnapshotExportJournal.startOrRead(journalPath, plan, cut);
    BackupSnapshotExportRun run = new BackupSnapshotExportRun(plan, connection, user,
        configuration, tablePlan, manifestPath, artifactsDirectory,
        cutReader, cut, tables, domainArtifactIds, journalPath, journal);
    run.writeIncompleteManifest();
    return run;
  }

  void run() throws Exception {
    exportSnapshots();
    writeTableArtifacts();
    writeDomainArtifacts();
    verifyAndPublishComplete();
  }

  private void exportSnapshots() throws Exception {
    HBaseSnapshotExporter exporter = new HBaseSnapshotExporter();
    for (BackupSnapshotExportCommand.PlannedTable planned : tables) {
      TableName table = TableName.valueOf(planned.summary().physicalName());
      TableDescriptor descriptor;
      try (Admin admin = connection.getAdmin()) {
        descriptor = admin.getDescriptor(table);
        BackupSnapshotExportCommand.validateDescriptor(planned, tablePlan, descriptor);
      }
      String descriptorHash = HBaseSnapshotExporter.descriptorSha256(descriptor);
      if (!planned.summary().descriptorSha256().equals(descriptorHash)) {
        throw new IOException("source descriptor differs from the J57.1 plan");
      }
      HBaseSnapshotExporter.SnapshotArtifact exported = exporter.export(connection, user,
          configuration, plan.operationId(), plan.generation(), planned.summary().tableId(),
          table, descriptorHash);
      if (!exported.table().equals(table) || !exported.descriptorSha256().equals(descriptorHash)) {
        throw new IOException("snapshot export does not match the planned table descriptor");
      }
      TableSnapshotProof proof = new TableSnapshotProof(planned.summary().tableId(),
          planned.summary().physicalName(), descriptorHash, exported.snapshotName(),
          exported.exportTreeSha256(), planned.artifact().artifactId(), "0".repeat(64), 0, 0,
          exported.byteCount(), exported.fileCount());
      journal = BackupSnapshotExportJournal.recordSnapshot(journalPath, journal, proof,
          exported.byteCount(), exported.fileCount());
      snapshotProofs.add(proof);
    }
  }

  private void writeTableArtifacts() throws IOException, InterruptedException {
    if (snapshotProofs.size() != tables.size()) {
      throw new IOException("not every planned table has a verified snapshot export");
    }
    for (int index = 0; index < tables.size(); index++) {
      BackupSnapshotExportCommand.PlannedTable planned = tables.get(index);
      TableSnapshotProof snapshotProof = snapshotProofs.get(index);
      Path finalPath = BackupSnapshotExportCommand.artifactPath(artifactsDirectory,
          planned.artifact().artifactId());
      Path partialPath = BackupSnapshotExportCommand.partialPath(finalPath);
      BackupSnapshotExportCommand.removePartial(partialPath);
      boolean systemTable = planned.table().equals(tablePlan.system().table());
      SnapshotRecordArtifactWriter.ArtifactFile written = SnapshotRecordArtifactWriter.writeTable(
          user, configuration, configuration.get("hbase.rootdir"), plan, cut, snapshotProof,
          systemTable, tablePlan.system(), partialPath);
      BackupSnapshotExportCommand.installArtifact(partialPath, finalPath);
      SnapshotRecordArtifactWriter.ArtifactFile sealed =
          BackupSnapshotExportCommand.withPath(written, finalPath);
      currentArtifacts.put(planned.artifact().artifactId(),
          BackupSnapshotExportCommand.artifact(planned.artifact(), sealed));
      artifactPaths.put(sealed.artifactId(), sealed.path());
      tableProofs.add(new TableSnapshotProof(snapshotProof.tableId(), snapshotProof.physicalName(),
          snapshotProof.descriptorSha256(), snapshotProof.snapshotName(),
          snapshotProof.exportTreeSha256(), snapshotProof.tableArtifactId(), sealed.sha256(),
          sealed.recordCount(), sealed.cellCount(), snapshotProof.exportByteCount(),
          snapshotProof.exportFileCount()));
      writeIncompleteManifest();
    }
  }

  private void writeDomainArtifacts() throws IOException, InterruptedException {
    Map<ArtifactKind, Path> partialPaths = new EnumMap<>(ArtifactKind.class);
    Map<ArtifactKind, Path> finalPaths = new EnumMap<>(ArtifactKind.class);
    for (ArtifactKind kind : List.of(ArtifactKind.AUXILIARY_DATA, ArtifactKind.EVENT_DATA,
        ArtifactKind.REFERENCE_CLOSURE)) {
      Path finalPath = BackupSnapshotExportCommand.artifactPath(artifactsDirectory,
          domainArtifactIds.get(kind));
      finalPaths.put(kind, finalPath);
      Path partialPath = BackupSnapshotExportCommand.partialPath(finalPath);
      partialPaths.put(kind, partialPath);
      BackupSnapshotExportCommand.removePartial(partialPath);
    }
    TableSnapshotProof systemProof = tableProofs.stream()
        .filter(proof -> proof.physicalName().equals(tablePlan.system().table().getNameAsString()))
        .findFirst().orElseThrow(() -> new IOException("system table is absent from the snapshot plan"));
    SnapshotRecordArtifactWriter.DomainFiles domains = SnapshotRecordArtifactWriter.writeSystemDomains(
        user, configuration, configuration.get("hbase.rootdir"), plan, cut, systemProof,
        tableProofs, tablePlan.system(), domainArtifactIds, partialPaths);
    domainRecordCounts.put(ArtifactKind.AUXILIARY_DATA, domains.auxiliary().recordCount());
    domainRecordCounts.put(ArtifactKind.EVENT_DATA, domains.events().recordCount());
    domainRecordCounts.put(ArtifactKind.REFERENCE_CLOSURE, domains.closure().recordCount());
    for (SnapshotRecordArtifactWriter.ArtifactFile domainFile : List.of(domains.auxiliary(),
        domains.events(), domains.closure())) {
      ArtifactKind kind = BackupSnapshotExportCommand.domainKind(plan, domainFile.artifactId());
      Path finalPath = finalPaths.get(kind);
      BackupSnapshotExportCommand.installArtifact(domainFile.path(), finalPath);
      SnapshotRecordArtifactWriter.ArtifactFile sealed =
          BackupSnapshotExportCommand.withPath(domainFile, finalPath);
      Artifact planned = BackupSnapshotExportCommand.findArtifact(plan, sealed.artifactId());
      currentArtifacts.put(sealed.artifactId(),
          BackupSnapshotExportCommand.artifact(planned, sealed));
      artifactPaths.put(sealed.artifactId(), finalPath);
    }
    writeIncompleteManifest();
  }

  private void verifyAndPublishComplete() throws IOException {
    CompletionCandidate candidate = assembleCompletionCandidate();
    verifyCompletionArtifacts(candidate);
    publishComplete(candidate.complete());
  }

  private CompletionCandidate assembleCompletionCandidate() throws IOException {
    ArtifactFileReferences references = new ArtifactFileReferences(
        domainArtifactIds.get(ArtifactKind.AUXILIARY_DATA),
        domainArtifactIds.get(ArtifactKind.EVENT_DATA),
        domainArtifactIds.get(ArtifactKind.REFERENCE_CLOSURE));
    long closureCount = requiredDomainRecordCount(ArtifactKind.REFERENCE_CLOSURE);
    SnapshotProof proof = new SnapshotProof(2, SnapshotRecordArtifactWriter.FORMAT_VERSION,
        plan.operationId(), plan.generation(), cut.ownerEpoch(), cut.stateVersion(), cut.sequence(),
        cut.revision(), cut.compactRevision(), closureCount,
        HEX.formatHex(cut.closureDigest().bytes()),
        HEX.formatHex(cut.sanitizedControlStateDigest().bytes()),
        references.auxiliaryId(), requiredDomainRecordCount(ArtifactKind.AUXILIARY_DATA),
        references.eventId(), requiredDomainRecordCount(ArtifactKind.EVENT_DATA), references.closureId(),
        GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES.stream()
            .map(io.etcdhbase.core.commit.SystemRecordType::id).toList(), tableProofs);
    BackupManifest complete = BackupSnapshotExportCommand.completeManifest(plan, cut,
        currentArtifacts, proof, closureCount);
    BackupManifest incompleteWithProof = new BackupManifest(BackupManifest.SNAPSHOT_FORMAT_VERSION,
        complete.operationId(), complete.source(), complete.generation(), complete.formatProfile(),
        complete.boundary(), new BackupManifest.Coverage(false, 0, false, 0, 0, 0),
        new BackupManifest.ReferenceClosure(references.closureId(), proof.closureRecordCount(), false),
        complete.tables(), complete.artifacts(), Completion.INCOMPLETE, proof);
    BackupSnapshotExportCommand.persistManifest(manifestPath, incompleteWithProof);
    return new CompletionCandidate(complete, incompleteWithProof);
  }

  private void verifyCompletionArtifacts(CompletionCandidate candidate) throws IOException {
    BackupManifest complete = candidate.complete();
    SnapshotRecordArtifactWriter.verifySystemDomainBindings(candidate.incomplete(), artifactPaths,
        tablePlan.system());
    VerifiedBackupManifest.verifyComplete(complete,
        BackupSnapshotExportCommand.contentSource(complete, artifactPaths),
        BackupManifestLimits.defaults());
    SnapshotRecordArtifactWriter.verifySystemDomainBindings(complete, artifactPaths,
        tablePlan.system());
  }

  private void publishComplete(BackupManifest complete) throws IOException {
    HBaseBackupCutReader.PersistedCut currentCut = cutReader.read(connection, tablePlan.system(),
        plan.operationId(), plan.generation());
    if (!cut.hasSameStableIdentity(currentCut)) {
      throw new IOException("persisted cut changed while exporting snapshots");
    }
    BackupSnapshotExportCommand.persistManifest(manifestPath, complete);
  }

  private long requiredDomainRecordCount(ArtifactKind kind) throws IOException {
    Long count = domainRecordCounts.get(kind);
    if (count == null) throw new IOException("snapshot logical domain was not written");
    return count;
  }

  private void writeIncompleteManifest() throws IOException {
    BackupSnapshotExportCommand.writeIncompleteManifest(manifestPath, plan, cut, currentArtifacts);
  }

  private record ArtifactFileReferences(String auxiliaryId, String eventId, String closureId) {}
  private record CompletionCandidate(BackupManifest complete, BackupManifest incomplete) {}
}
