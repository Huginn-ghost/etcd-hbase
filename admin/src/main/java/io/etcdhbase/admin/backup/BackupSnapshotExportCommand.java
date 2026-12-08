package io.etcdhbase.admin.backup;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.etcdhbase.admin.BackupSnapshotExportConnections;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import io.etcdhbase.admin.config.InitializationConfiguration.TableSchemaCandidate;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.admin.config.StrictConfigurationJson;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.security.User;

/** Produces one complete backup from a persisted J57.2 cut and deterministic HBase snapshots. */
public final class BackupSnapshotExportCommand {
  private static final int MAX_JOURNAL_BYTES = 4 * 1024 * 1024;
  private static final HexFormat HEX = HexFormat.of();
  private static final ObjectMapper JOURNAL_JSON = JsonMapper.builder(
      JsonFactory.builder()
          .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
          .build())
      .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
      .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
      .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
      .build();

  private BackupSnapshotExportCommand() {}

  public static void main(String[] args) {
    int status = run(args, System.out, System.err);
    if (status != 0) System.exit(status);
  }

  static int run(String[] args, java.io.PrintStream output, java.io.PrintStream error) {
    Options options;
    try {
      options = parse(args);
    } catch (IllegalArgumentException invalid) {
      error.println("backup snapshot-export: invalid or incomplete options");
      return 2;
    }

    try {
      InitializationConfiguration initialization = loadInitialization(options.initialization());
      BootstrapOperatorConfiguration operator = loadOperator(options.operator());
      M3TableGroupPlan tablePlan = M3TableGroupPlan.from(TableGroupPlanFactory.create(
          initialization, options.tableGroup(), options.historyLayout()));
      operator.validateFor(tablePlan, initialization);
      BackupManifest plan = new BackupManifestFileReader(BackupManifestLimits.defaults())
          .read(options.manifest());
      BackupPlanCommand.validatePlan(plan);
      requirePlanMatchesConfiguration(plan, tablePlan, operator);
      Path outputRoot = prepareDirectory(options.outputDirectory());
      Path operationDirectory = outputRoot.resolve("operation-" + plan.operationId()
          + "-g" + plan.generation());
      ensureDirectory(operationDirectory);
      Path manifestPath = operationDirectory.resolve("manifest.json");

      if (Files.exists(manifestPath, LinkOption.NOFOLLOW_LINKS)) {
        BackupManifest existing = new BackupManifestFileReader(BackupManifestLimits.defaults())
            .read(manifestPath);
        requireSameOperation(plan, existing);
        if (existing.completion() == Completion.COMPLETE) {
          verifyComplete(existing, operationDirectory, tablePlan);
          output.println("backup_state: COMPLETE");
          output.println("operation_id: " + existing.operationId());
          output.println("generation: " + existing.generation());
          return 0;
        }
      }
      BackupSnapshotExportConnections.withManagementIdentity(initialization, operator, tablePlan,
          (connection, user, configuration) -> {
            execute(plan, connection, user, configuration, tablePlan, operationDirectory,
                manifestPath);
            return null;
          });
      BackupManifest completed = new BackupManifestFileReader(BackupManifestLimits.defaults())
          .read(manifestPath);
      if (completed.completion() != Completion.COMPLETE) {
        throw new IOException("backup operation did not publish a complete manifest");
      }
      output.println("backup_state: COMPLETE");
      output.println("operation_id: " + completed.operationId());
      output.println("generation: " + completed.generation());
      output.println("table_count: " + completed.tables().size());
      output.println("artifact_count: " + completed.artifacts().size());
      return 0;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      error.println("backup snapshot-export: interrupted; operation remains incomplete; retry the same operation and generation");
      return 4;
    } catch (Exception failure) {
      error.println("backup snapshot-export: validation or backend operation failed; operation remains incomplete; retry the same operation and generation after correction");
      return 4;
    }
  }

  private static void execute(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path operationDirectory,
      Path manifestPath) throws Exception {
    SystemTableBinding system = tablePlan.system();
    HBaseBackupCutReader cutReader = new HBaseBackupCutReader();
    requireClusterIdentity(connection, plan.source().clusterId());
    HBaseBackupCutReader.PersistedCut cut = cutReader.read(connection, system,
        plan.operationId(), plan.generation());
    requireCutMatchesManifestSource(plan, cut);
    List<PlannedTable> tables = resolveTables(plan, tablePlan);
    Map<ArtifactKind, String> domainArtifactIds = resolveDomainArtifactIds(plan);
    Path artifactsDirectory = operationDirectory.resolve("artifacts");
    ensureDirectory(artifactsDirectory);
    Path journalPath = operationDirectory.resolve("operation.json");
    Map<String, Artifact> currentArtifacts = new HashMap<>();
    writeIncompleteManifest(manifestPath, plan, cut, currentArtifacts);
    Journal journal = startJournal(journalPath, plan, cut, tables);

    HBaseSnapshotExporter exporter = new HBaseSnapshotExporter();
    List<TableSnapshotProof> snapshotProofs = new ArrayList<>(tables.size());
    for (PlannedTable planned : tables) {
      TableName table = TableName.valueOf(planned.summary().physicalName());
      TableDescriptor descriptor;
      try (Admin admin = connection.getAdmin()) {
        descriptor = admin.getDescriptor(table);
        validateDescriptor(planned, tablePlan, descriptor);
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
      TableSnapshotProof base = new TableSnapshotProof(planned.summary().tableId(),
          planned.summary().physicalName(), descriptorHash, exported.snapshotName(),
          exported.exportTreeSha256(), planned.artifact().artifactId(), "0".repeat(64), 0,
          0, exported.byteCount(), exported.fileCount());
      journal = recordSnapshot(journalPath, journal, base, exported.byteCount(), exported.fileCount());
      snapshotProofs.add(base);
    }

    List<TableSnapshotProof> tableProofs = new ArrayList<>(tables.size());
    Map<String, Path> artifactPaths = new LinkedHashMap<>();
    for (int index = 0; index < tables.size(); index++) {
      PlannedTable planned = tables.get(index);
      TableSnapshotProof base = snapshotProofs.get(index);
      Path finalPath = artifactPath(artifactsDirectory, planned.artifact().artifactId());
      Path partialPath = partialPath(finalPath);
      removePartial(partialPath);
      boolean systemTable = planned.table().equals(system.table());
      SnapshotRecordArtifactWriter.ArtifactFile written = SnapshotRecordArtifactWriter.writeTable(
          user, configuration, configuration.get("hbase.rootdir"),
          plan, cut, base, systemTable, system, partialPath);
      installArtifact(partialPath, finalPath);
      SnapshotRecordArtifactWriter.ArtifactFile sealed = withPath(written, finalPath);
      currentArtifacts.put(planned.artifact().artifactId(), artifact(planned.artifact(), sealed));
      artifactPaths.put(sealed.artifactId(), sealed.path());
      tableProofs.add(new TableSnapshotProof(base.tableId(), base.physicalName(),
          base.descriptorSha256(), base.snapshotName(), base.exportTreeSha256(),
          base.tableArtifactId(), sealed.sha256(), sealed.recordCount(), sealed.cellCount(),
          base.exportByteCount(), base.exportFileCount()));
      writeIncompleteManifest(manifestPath, plan, cut, currentArtifacts);
    }

    Map<ArtifactKind, Path> domainPartials = new EnumMap<>(ArtifactKind.class);
    Map<ArtifactKind, Path> domainFinals = new EnumMap<>(ArtifactKind.class);
    for (ArtifactKind kind : List.of(ArtifactKind.AUXILIARY_DATA, ArtifactKind.EVENT_DATA,
        ArtifactKind.REFERENCE_CLOSURE)) {
      Path target = artifactPath(artifactsDirectory, domainArtifactIds.get(kind));
      domainFinals.put(kind, target);
      domainPartials.put(kind, partialPath(target));
      removePartial(partialPath(target));
    }
    TableSnapshotProof systemProof = tableProofs.stream()
        .filter(proof -> proof.physicalName().equals(system.table().getNameAsString()))
        .findFirst().orElseThrow(() -> new IOException("system table is absent from the snapshot plan"));
    SnapshotRecordArtifactWriter.DomainFiles domains = SnapshotRecordArtifactWriter.writeSystemDomains(
        user, configuration, configuration.get("hbase.rootdir"),
        plan, cut,
        systemProof, tableProofs, system, domainArtifactIds, domainPartials);
    List<SnapshotRecordArtifactWriter.ArtifactFile> domainFiles = List.of(domains.auxiliary(),
        domains.events(), domains.closure());
    for (SnapshotRecordArtifactWriter.ArtifactFile domainFile : domainFiles) {
      Path finalPath = domainFinals.get(domainKind(plan, domainFile.artifactId()));
      installArtifact(domainFile.path(), finalPath);
      SnapshotRecordArtifactWriter.ArtifactFile sealed = withPath(domainFile, finalPath);
      Artifact planned = findArtifact(plan, sealed.artifactId());
      currentArtifacts.put(sealed.artifactId(), artifact(planned, sealed));
      artifactPaths.put(sealed.artifactId(), finalPath);
    }
    writeIncompleteManifest(manifestPath, plan, cut, currentArtifacts);

    ArtifactFileReferences references = new ArtifactFileReferences(
        domainArtifactIds.get(ArtifactKind.AUXILIARY_DATA),
        domainArtifactIds.get(ArtifactKind.EVENT_DATA),
        domainArtifactIds.get(ArtifactKind.REFERENCE_CLOSURE));
    SnapshotProof proof = new SnapshotProof(1, SnapshotRecordArtifactWriter.FORMAT_VERSION,
        plan.operationId(), plan.generation(), cut.sequence(), cut.revision(), cut.compactRevision(),
        domains.closure().recordCount(), HEX.formatHex(cut.closureDigest().bytes()),
        HEX.formatHex(cut.sanitizedControlStateDigest().bytes()), references.auxiliaryId(),
        domains.auxiliary().recordCount(), references.eventId(), domains.events().recordCount(),
        references.closureId(), GenerationRebuildPlan.SystemTableMapping.RETAINED_RECORD_TYPES
            .stream().map(io.etcdhbase.core.commit.SystemRecordType::id).toList(), tableProofs);
    BackupManifest complete = completeManifest(plan, cut, currentArtifacts, proof,
        domains.closure().recordCount());
    BackupManifest incompleteWithProof = new BackupManifest(BackupManifest.SNAPSHOT_FORMAT_VERSION,
        complete.operationId(), complete.source(), complete.generation(), complete.formatProfile(),
        complete.boundary(), new BackupManifest.Coverage(false, 0, false, 0, 0, 0),
        new BackupManifest.ReferenceClosure(references.closureId(),
            domains.closure().recordCount(), false), complete.tables(), complete.artifacts(),
        Completion.INCOMPLETE, proof);
    persistManifest(manifestPath, incompleteWithProof);

    SnapshotRecordArtifactWriter.verifySystemDomainBindings(incompleteWithProof,
        artifactPaths, system);
    VerifiedBackupManifest.verifyComplete(complete, contentSource(complete, artifactPaths),
        BackupManifestLimits.defaults());
    SnapshotRecordArtifactWriter.verifySystemDomainBindings(complete, artifactPaths, system);
    HBaseBackupCutReader.PersistedCut after = cutReader.read(connection, system,
        plan.operationId(), plan.generation());
    if (!cut.equals(after)) throw new IOException("persisted cut changed while exporting snapshots");
    persistManifest(manifestPath, complete);
  }

  private static void verifyComplete(BackupManifest manifest, Path operationDirectory,
      M3TableGroupPlan tablePlan) throws IOException {
    if (manifest.formatVersion() != BackupManifest.SNAPSHOT_FORMAT_VERSION
        || manifest.completion() != Completion.COMPLETE) throw new IOException("unsupported completed backup format");
    Map<String, Path> paths = new LinkedHashMap<>();
    Path artifactDirectory = operationDirectory.resolve("artifacts");
    for (Artifact artifact : manifest.artifacts()) {
      Path path = artifactPath(artifactDirectory, artifact.artifactId());
      paths.put(artifact.artifactId(), path);
    }
    VerifiedBackupManifest.verifyComplete(manifest, contentSource(manifest, paths),
        BackupManifestLimits.defaults());
    SnapshotRecordArtifactWriter.verifySystemDomainBindings(manifest, paths, tablePlan.system());
  }

  private static VerifiedBackupManifest.ArtifactContentSource contentSource(
      BackupManifest manifest, Map<String, Path> paths) {
    Set<String> ids = manifest.artifacts().stream().map(Artifact::artifactId)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
    return new VerifiedBackupManifest.ArtifactContentSource() {
      @Override public Set<String> artifactIds() { return ids; }
      @Override public InputStream open(String artifactId) throws IOException {
        Path path = paths.get(artifactId);
        if (path == null || Files.isSymbolicLink(path) || !Files.isRegularFile(path)) {
          throw new IOException("artifact is unavailable");
        }
        return Files.newInputStream(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
      }
    };
  }

  private static void requirePlanMatchesConfiguration(BackupManifest manifest,
      M3TableGroupPlan plan, BootstrapOperatorConfiguration operator) throws IOException {
    var profile = plan.source().saltProfile();
    var format = manifest.formatProfile();
    if (!manifest.source().tableGroupId().equals(plan.source().tableGroupId())
        || !manifest.source().trustDomainId().equals(operator.authControl().trustDomain())
        || format.schemaVersion() != plan.source().schemaVersion()
        || !format.saltProfileId().equals(profile.id())
        || !format.saltStrategyId().equals(profile.strategyId())
        || format.saltEncodingVersion() != profile.encodingVersion()
        || format.saltBucketCount() != profile.bucketCount()
        || format.saltWidthBytes() != profile.saltWidthBytes()
        || !format.historyLayoutId().equals(plan.source().historyLayout().name())) {
      throw new IOException("J57.1 source or schema profile differs from the configured table group");
    }
  }

  private static void requireClusterIdentity(Connection connection, String expectedClusterId)
      throws IOException {
    if (expectedClusterId == null || expectedClusterId.isBlank()) {
      throw new IOException("J57.1 source cluster identifier is missing");
    }
    String actual;
    try (Admin admin = connection.getAdmin()) {
      actual = admin.getClusterMetrics(java.util.EnumSet.of(ClusterMetrics.Option.CLUSTER_ID))
          .getClusterId();
    }
    if (!expectedClusterId.equals(actual)) {
      throw new IOException("connected HBase cluster differs from the J57.1 source identity");
    }
  }

  private static void requireCutMatchesManifestSource(BackupManifest manifest,
      HBaseBackupCutReader.PersistedCut cut) throws IOException {
    if (!manifest.source().tableGroupId().equals(cut.tableGroupId())
        || manifest.generation() != cut.generation()) {
      throw new IOException("persisted J57.2 cut differs from the manifest operation");
    }
  }

  private static List<PlannedTable> resolveTables(BackupManifest manifest,
      M3TableGroupPlan tablePlan) throws IOException {
    Map<String, TableSchemaCandidate> configured = new HashMap<>();
    for (TableSchemaCandidate table : tablePlan.source().tables()) {
      String physicalName = TableName.valueOf(tablePlan.source().namespace(), table.tableName())
          .getNameAsString();
      configured.put(physicalName, table);
    }
    Map<String, Artifact> tableArtifacts = new HashMap<>();
    for (Artifact artifact : manifest.artifacts()) {
      if (artifact.kind() == ArtifactKind.TABLE_DATA && artifact.tableId() != null) {
        if (tableArtifacts.putIfAbsent(artifact.tableId(), artifact) != null) {
          throw new IOException("J57.1 manifest contains duplicate table artifacts");
        }
      }
    }
    List<PlannedTable> resolved = new ArrayList<>();
    for (var summary : manifest.tables()) {
      TableSchemaCandidate schema = configured.remove(summary.physicalName());
      Artifact artifact = tableArtifacts.get(summary.tableId());
      if (schema == null || artifact == null || !summary.tableId().matches("[A-Za-z][A-Za-z0-9._-]{0,63}")
          || summary.schemaVersion() != schema.schemaVersion()
          || summary.profileVersion() != schema.profileVersion()) {
        throw new IOException("J57.1 table inventory differs from the configured physical layout");
      }
      TableName physical = TableName.valueOf(summary.physicalName());
      resolved.add(new PlannedTable(summary, schema, physical, artifact));
    }
    if (!configured.isEmpty() || resolved.size() != tablePlan.source().tables().size()
        || tableArtifacts.size() != resolved.size()) {
      throw new IOException("J57.1 manifest does not cover the configured table group");
    }
    resolved.sort(java.util.Comparator.comparingInt(item ->
        item.table().equals(tablePlan.system().table()) ? 0 : 1));
    return List.copyOf(resolved);
  }

  private static void validateDescriptor(PlannedTable planned, M3TableGroupPlan plan,
      TableDescriptor descriptor) throws IOException {
    try {
      if (planned.table().equals(plan.system().table())) plan.system().validate(descriptor);
      else if (planned.table().equals(plan.primary().table())) plan.primary().validate(descriptor);
      else if (plan.current().filter(binding -> binding.table().equals(planned.table())).isPresent()) {
        plan.current().orElseThrow().validate(descriptor);
      } else throw new IllegalArgumentException("table is outside the selected M3 plan");
    } catch (IllegalArgumentException | IllegalStateException invalid) {
      throw new IOException("source table descriptor does not match its selected storage binding", invalid);
    }
  }

  private static Map<ArtifactKind, String> resolveDomainArtifactIds(BackupManifest manifest)
      throws IOException {
    Map<ArtifactKind, String> ids = new EnumMap<>(ArtifactKind.class);
    for (Artifact artifact : manifest.artifacts()) {
      if (artifact.kind() == ArtifactKind.TABLE_DATA) continue;
      if (ids.putIfAbsent(artifact.kind(), artifact.artifactId()) != null) {
        throw new IOException("J57.1 manifest contains duplicate logical domain artifacts");
      }
    }
    if (ids.size() != 3 || !Objects.equals(ids.get(ArtifactKind.REFERENCE_CLOSURE),
        manifest.referenceClosure().artifactId())) {
      throw new IOException("J57.1 manifest does not declare the required logical artifacts");
    }
    return ids;
  }

  private static void writeIncompleteManifest(Path path, BackupManifest plan,
      HBaseBackupCutReader.PersistedCut cut, Map<String, Artifact> produced) throws IOException {
    List<Artifact> artifacts = plan.artifacts().stream().map(artifact ->
        produced.getOrDefault(artifact.artifactId(), new Artifact(artifact.artifactId(),
            artifact.kind(), artifact.tableId(), 0, null, ArtifactState.PARTIAL))).toList();
    BackupManifest incomplete = new BackupManifest(BackupManifest.CURRENT_FORMAT_VERSION,
        plan.operationId(), plan.source(), plan.generation(), plan.formatProfile(),
        new BackupManifest.Boundary(cut.sequence(), cut.revision(), cut.compactRevision()),
        new BackupManifest.Coverage(false, 0, false, 0, 0, 0),
        new BackupManifest.ReferenceClosure(plan.referenceClosure().artifactId(), 0, false),
        plan.tables(), artifacts, Completion.INCOMPLETE);
    persistManifest(path, incomplete);
  }

  private static BackupManifest completeManifest(BackupManifest plan,
      HBaseBackupCutReader.PersistedCut cut, Map<String, Artifact> produced,
      SnapshotProof proof, long closureCount) {
    List<Artifact> artifacts = plan.artifacts().stream().map(item -> {
      Artifact artifact = produced.get(item.artifactId());
      if (artifact == null || artifact.state() != ArtifactState.SEALED) {
        throw new IllegalStateException("backup artifact set is incomplete");
      }
      return artifact;
    }).toList();
    long eventStart = cut.compactRevision() == 0 ? 0 : cut.compactRevision() - 1;
    return new BackupManifest(BackupManifest.SNAPSHOT_FORMAT_VERSION, plan.operationId(),
        plan.source(), plan.generation(), plan.formatProfile(),
        new BackupManifest.Boundary(cut.sequence(), cut.revision(), cut.compactRevision()),
        new BackupManifest.Coverage(true, cut.sequence(), true, eventStart, cut.revision(),
            cut.sequence()),
        new BackupManifest.ReferenceClosure(plan.referenceClosure().artifactId(), closureCount, true),
        plan.tables(), artifacts, Completion.COMPLETE, proof);
  }

  private static Artifact artifact(Artifact planned,
      SnapshotRecordArtifactWriter.ArtifactFile file) {
    return new Artifact(planned.artifactId(), planned.kind(), planned.tableId(), file.byteCount(),
        file.sha256(), ArtifactState.SEALED);
  }

  private static Artifact findArtifact(BackupManifest manifest, String id) throws IOException {
    return manifest.artifacts().stream().filter(item -> item.artifactId().equals(id)).findFirst()
        .orElseThrow(() -> new IOException("manifest artifact is missing"));
  }

  private static ArtifactKind domainKind(BackupManifest plan, String artifactId) throws IOException {
    return findArtifact(plan, artifactId).kind();
  }

  private static SnapshotRecordArtifactWriter.ArtifactFile withPath(
      SnapshotRecordArtifactWriter.ArtifactFile artifact, Path path) {
    return new SnapshotRecordArtifactWriter.ArtifactFile(artifact.artifactId(), path,
        artifact.byteCount(), artifact.sha256(), artifact.recordCount(), artifact.cellCount());
  }

  private static Path artifactPath(Path directory, String artifactId) {
    return directory.resolve(safeId(artifactId) + ".j57");
  }

  private static Path partialPath(Path finalPath) {
    return finalPath.resolveSibling(finalPath.getFileName() + ".partial");
  }

  private static String safeId(String value) {
    try {
      return HEX.formatHex(MessageDigest.getInstance("SHA-256")
          .digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void installArtifact(Path partial, Path target) throws IOException {
    if (Files.isSymbolicLink(partial) || Files.isSymbolicLink(target)) {
      throw new IOException("snapshot artifact path contains a symbolic link");
    }
    try {
      Files.move(partial, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (AtomicMoveNotSupportedException unsupported) {
      throw new IOException("artifact storage does not support atomic publication", unsupported);
    }
  }

  private static void removePartial(Path partial) throws IOException {
    if (Files.isSymbolicLink(partial)) throw new IOException("snapshot partial path is a symbolic link");
    Files.deleteIfExists(partial);
  }

  private static Path prepareDirectory(Path directory) throws IOException {
    if (Files.exists(directory, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(directory)) {
      throw new IOException("backup output directory is a symbolic link");
    }
    Files.createDirectories(directory);
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("backup output path is not a directory");
    }
    return directory.toRealPath(LinkOption.NOFOLLOW_LINKS);
  }

  private static void ensureDirectory(Path directory) throws IOException {
    if (Files.exists(directory, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(directory)) {
      throw new IOException("backup operation directory is a symbolic link");
    }
    Files.createDirectories(directory);
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("backup operation path is not a directory");
    }
  }

  private static void persistManifest(Path path, BackupManifest manifest) throws IOException {
    Path partial = partialPath(path);
    removePartial(partial);
    try (var output = Files.newOutputStream(partial, StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE)) {
      new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
          BackupManifestLimits.defaults()).write(manifest, output);
    }
    forceFile(partial);
    installArtifact(partial, path);
  }

  private static void forceFile(Path path) throws IOException {
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
      channel.force(true);
    }
  }

  private static void requireSameOperation(BackupManifest plan, BackupManifest stored)
      throws IOException {
    if (!plan.operationId().equals(stored.operationId()) || plan.generation() != stored.generation()
        || !plan.source().equals(stored.source())
        || !plan.formatProfile().equals(stored.formatProfile())
        || !Objects.equals(plan.referenceClosure().artifactId(),
            stored.referenceClosure().artifactId())
        || !plan.tables().equals(stored.tables())
        || !sameArtifactDeclarations(plan.artifacts(), stored.artifacts())) {
      throw new IOException("stored backup manifest belongs to a different operation or source");
    }
  }

  private static boolean sameArtifactDeclarations(List<Artifact> plan, List<Artifact> stored) {
    if (plan.size() != stored.size()) return false;
    Map<String, Artifact> storedById = new HashMap<>();
    for (Artifact artifact : stored) {
      if (artifact.artifactId() == null
          || storedById.put(artifact.artifactId(), artifact) != null) return false;
    }
    for (Artifact expected : plan) {
      if (expected.artifactId() == null) return false;
      Artifact actual = storedById.get(expected.artifactId());
      if (actual == null || expected.kind() != actual.kind()
          || !Objects.equals(expected.tableId(), actual.tableId())) return false;
    }
    return true;
  }

  private static Journal startJournal(Path path, BackupManifest plan,
      HBaseBackupCutReader.PersistedCut cut, List<PlannedTable> tables) throws IOException {
    String closureDigest = HEX.formatHex(cut.closureDigest().bytes());
    String stateDigest = HEX.formatHex(cut.sanitizedControlStateDigest().bytes());
    String planDigest = planDigest(plan);
    Journal journal;
    if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
      if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
          || Files.size(path) > MAX_JOURNAL_BYTES) throw new IOException("backup journal is invalid");
      try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
        journal = JOURNAL_JSON.readValue(input, Journal.class);
      }
      if (journal.formatVersion() != 2 || !journal.operationId().equals(plan.operationId())
          || journal.generation() != plan.generation() || journal.sequence() != cut.sequence()
          || journal.revision() != cut.revision()
          || journal.compactRevision() != cut.compactRevision()
          || !journal.closureDigestSha256().equals(closureDigest)
          || !journal.sanitizedControlStateSha256().equals(stateDigest)
          || !journal.planSha256().equals(planDigest)) {
        throw new IOException("backup journal belongs to a different frozen cut");
      }
      Set<String> expected = tables.stream().map(item -> item.summary().tableId())
          .collect(java.util.stream.Collectors.toUnmodifiableSet());
      if (journal.tables().size() != expected.size()
          || !journal.tables().stream().map(TableProgress::tableId).collect(
              java.util.stream.Collectors.toSet()).equals(expected)) {
        throw new IOException("backup journal table inventory differs from this operation");
      }
      return journal;
    }
    journal = new Journal(2, plan.operationId(), plan.generation(), cut.sequence(), cut.revision(),
        cut.compactRevision(), closureDigest, stateDigest, planDigest,
        tables.stream().map(item -> new TableProgress(item.summary().tableId(),
            HBaseSnapshotExporter.snapshotName(plan.operationId(), plan.generation(),
                item.summary().tableId()), item.summary().descriptorSha256(), null, 0, 0)).toList());
    persistJournal(path, journal);
    return journal;
  }

  private static Journal recordSnapshot(Path path, Journal journal, TableSnapshotProof proof,
      long byteCount, int fileCount) throws IOException {
    List<TableProgress> updated = new ArrayList<>(journal.tables().size());
    boolean found = false;
    for (TableProgress table : journal.tables()) {
      if (!table.tableId().equals(proof.tableId())) {
        updated.add(table);
        continue;
      }
      found = true;
      if (!table.snapshotName().equals(proof.snapshotName())
          || !table.descriptorSha256().equals(proof.descriptorSha256())
          || table.exportTreeSha256() != null
              && (!table.exportTreeSha256().equals(proof.exportTreeSha256())
                  || table.exportBytes() != byteCount || table.exportFiles() != fileCount)) {
        throw new IOException("snapshot export proof changed while resuming the same generation");
      }
      updated.add(new TableProgress(table.tableId(), table.snapshotName(), table.descriptorSha256(),
          proof.exportTreeSha256(), byteCount, fileCount));
    }
    if (!found) throw new IOException("snapshot export table is absent from the durable journal");
    Journal replacement = new Journal(journal.formatVersion(), journal.operationId(),
        journal.generation(), journal.sequence(), journal.revision(), journal.compactRevision(),
        journal.closureDigestSha256(), journal.sanitizedControlStateSha256(), journal.planSha256(),
        updated);
    persistJournal(path, replacement);
    return replacement;
  }

  private static String planDigest(BackupManifest plan) throws IOException {
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
        BackupManifestLimits.defaults()).write(plan, encoded);
    return HEX.formatHex(newDigest().digest(encoded.toByteArray()));
  }

  private static MessageDigest newDigest() {
    try { return MessageDigest.getInstance("SHA-256"); }
    catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void persistJournal(Path path, Journal journal) throws IOException {
    byte[] bytes;
    try { bytes = JOURNAL_JSON.writeValueAsBytes(journal); }
    catch (IOException invalid) { throw new IOException("backup journal could not be encoded", invalid); }
    if (bytes.length == 0 || bytes.length > MAX_JOURNAL_BYTES) {
      throw new IOException("backup journal exceeds its resource limit");
    }
    Path partial = partialPath(path);
    removePartial(partial);
    try (OutputStream output = Files.newOutputStream(partial, StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE)) { output.write(bytes); }
    forceFile(partial);
    installArtifact(partial, path);
  }

  private static InitializationConfiguration loadInitialization(Path path) throws IOException {
    try (InputStream input = Files.newInputStream(path)) {
      return new InitializationConfigurationLoader().load(input);
    }
  }

  private static BootstrapOperatorConfiguration loadOperator(Path path) throws IOException {
    try (InputStream input = Files.newInputStream(path)) {
      StrictConfigurationJson json = new StrictConfigurationJson();
      return json.bind(json.read(input), BootstrapOperatorConfiguration.class);
    }
  }

  private static Options parse(String[] args) {
    if (args == null || args.length < 8 || !"snapshot-export".equals(args[0])) {
      throw new IllegalArgumentException("invalid command");
    }
    Map<String, String> values = new HashMap<>();
    for (int index = 1; index < args.length; index += 2) {
      if (index + 1 >= args.length || !args[index].startsWith("--")
          || values.putIfAbsent(args[index], args[index + 1]) != null) {
        throw new IllegalArgumentException("invalid command options");
      }
    }
    Path initialization = pathOption(values, "--initialization");
    Path operator = pathOption(values, "--operator");
    Path manifest = pathOption(values, "--manifest");
    Path output = pathOption(values, "--output-dir");
    String group = values.get("--table-group");
    String layout = values.get("--history-layout");
    if (values.keySet().stream().anyMatch(key -> !Set.of("--initialization", "--operator",
        "--manifest", "--output-dir", "--table-group", "--history-layout").contains(key))) {
      throw new IllegalArgumentException("unknown option");
    }
    HistoryLayout historyLayout = null;
    if (layout != null) {
      try { historyLayout = HistoryLayout.valueOf(layout); }
      catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("invalid history layout"); }
      if (historyLayout == HistoryLayout.UNDECIDED) throw new IllegalArgumentException("history layout is undecided");
    }
    return new Options(initialization, operator, manifest, output, group, historyLayout);
  }

  private static Path pathOption(Map<String, String> values, String name) {
    String value = values.get(name);
    if (value == null || value.isBlank() || value.length() > 4096) {
      throw new IllegalArgumentException("path option is missing");
    }
    try { return Path.of(value).toAbsolutePath().normalize(); }
    catch (RuntimeException invalid) { throw new IllegalArgumentException("path option is invalid"); }
  }

  private record Options(Path initialization, Path operator, Path manifest,
      Path outputDirectory, String tableGroup, HistoryLayout historyLayout) {}

  private record PlannedTable(BackupManifest.TableSummary summary,
      TableSchemaCandidate schema, TableName table, Artifact artifact) {}

  private record ArtifactFileReferences(String auxiliaryId, String eventId, String closureId) {}

  private record Journal(int formatVersion, UUID operationId, long generation, long sequence,
      long revision, long compactRevision, String closureDigestSha256,
      String sanitizedControlStateSha256, String planSha256, List<TableProgress> tables) {
    Journal { tables = List.copyOf(tables); }
  }

  private record TableProgress(String tableId, String snapshotName, String descriptorSha256,
      String exportTreeSha256, long exportBytes, int exportFiles) {
    TableProgress {
      if (tableId == null || snapshotName == null || descriptorSha256 == null
          || !descriptorSha256.matches("[0-9a-f]{64}")
          || exportTreeSha256 != null && !exportTreeSha256.matches("[0-9a-f]{64}")
          || exportBytes < 0 || exportFiles < 0
          || (exportTreeSha256 == null
              ? exportBytes != 0 || exportFiles != 0
              : exportBytes <= 0 || exportFiles <= 0)) {
        throw new IllegalArgumentException("invalid table snapshot progress");
      }
    }
  }
}
