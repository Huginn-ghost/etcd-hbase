package io.etcdhbase.admin.backup;

import io.etcdhbase.admin.BackupSnapshotExportConnections;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.SnapshotProof;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import io.etcdhbase.admin.config.InitializationConfiguration.TableSchemaCandidate;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.admin.config.StrictConfigurationJson;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import java.io.IOException;
import java.io.InputStream;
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
import java.util.function.Consumer;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.TableDescriptor;

/** Produces one complete backup from a persisted J57.2 cut and deterministic HBase snapshots. */
public final class BackupSnapshotExportCommand {
  private static final HexFormat HEX = HexFormat.of();
  private static final ManagementIdentityScope CONFIGURED_IDENTITY_SCOPE =
      new ManagementIdentityScope() {
        @Override
        public <T> T withManagementIdentity(InitializationConfiguration initialization,
            BootstrapOperatorConfiguration operator, M3TableGroupPlan plan,
            BackupSnapshotExportConnections.Action<T> action) throws Exception {
          return BackupSnapshotExportConnections.withManagementIdentity(
              initialization, operator, plan, action);
        }
      };

  private BackupSnapshotExportCommand() {}

  public static void main(String[] args) {
    int status = run(args, System.out, System.err);
    if (status != 0) System.exit(status);
  }

  static int run(String[] args, java.io.PrintStream output, java.io.PrintStream error) {
    return run(args, output, error, CONFIGURED_IDENTITY_SCOPE);
  }

  @FunctionalInterface
  interface ManagementIdentityScope {
    <T> T withManagementIdentity(InitializationConfiguration initialization,
        BootstrapOperatorConfiguration operator, M3TableGroupPlan plan,
        BackupSnapshotExportConnections.Action<T> action) throws Exception;
  }

  static int run(String[] args, java.io.PrintStream output, java.io.PrintStream error,
      ManagementIdentityScope identityScope) {
    return run(args, output, error, identityScope, ignored -> {});
  }

  // Keep internal causes available to tests without changing the operator-facing error.
  static int run(String[] args, java.io.PrintStream output, java.io.PrintStream error,
      ManagementIdentityScope identityScope, Consumer<Throwable> failureObserver) {
    Objects.requireNonNull(identityScope, "identityScope");
    Objects.requireNonNull(failureObserver, "failureObserver");
    Options options;
    try {
      options = parse(args);
    } catch (IllegalArgumentException invalid) {
      error.println("backup snapshot-export: invalid or incomplete options");
      return 2;
    }

    try {
      return executePrepared(prepareCommand(options), output, identityScope);
    } catch (InterruptedException interrupted) {
      failureObserver.accept(interrupted);
      Thread.currentThread().interrupt();
      error.println("backup snapshot-export: interrupted; operation remains incomplete; retry the same operation and generation");
      return 4;
    } catch (Exception failure) {
      failureObserver.accept(failure);
      error.println("backup snapshot-export: validation or backend operation failed; operation remains incomplete; retry the same operation and generation after correction");
      return 4;
    }
  }

  private static PreparedCommand prepareCommand(Options options) throws Exception {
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
    BackupManifest existing = null;
    if (Files.exists(manifestPath, LinkOption.NOFOLLOW_LINKS)) {
      existing = new BackupManifestFileReader(BackupManifestLimits.defaults()).read(manifestPath);
      requireSameOperation(plan, existing);
      if (existing.completion() == Completion.COMPLETE) {
        verifyComplete(existing, operationDirectory, tablePlan);
      } else {
        existing = null;
      }
    }
    return new PreparedCommand(initialization, operator, tablePlan, plan, operationDirectory,
        manifestPath, existing);
  }

  private static int executePrepared(PreparedCommand command, java.io.PrintStream output,
      ManagementIdentityScope identityScope) throws Exception {
    if (command.completedManifest() != null) {
      printComplete(command.completedManifest(), output, false);
      return 0;
    }
    identityScope.withManagementIdentity(command.initialization(),
        command.operator(), command.tablePlan(), (connection, user, configuration) -> {
          BackupSnapshotExportRun.start(command.plan(), connection, user, configuration,
              command.tablePlan(), command.operationDirectory(), command.manifestPath()).run();
          return null;
        });
    BackupManifest completed = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(command.manifestPath());
    if (completed.completion() != Completion.COMPLETE) {
      throw new IOException("backup operation did not publish a complete manifest");
    }
    printComplete(completed, output, true);
    return 0;
  }

  private static void printComplete(BackupManifest completed, java.io.PrintStream output,
      boolean includeCounts) {
    output.println("backup_state: COMPLETE");
    output.println("operation_id: " + completed.operationId());
    output.println("generation: " + completed.generation());
    if (includeCounts) {
      output.println("table_count: " + completed.tables().size());
      output.println("artifact_count: " + completed.artifacts().size());
    }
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

  static VerifiedBackupManifest.ArtifactContentSource contentSource(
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

  static void requireClusterIdentity(Connection connection, String expectedClusterId)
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

  static void requireCutMatchesManifestSource(BackupManifest manifest,
      HBaseBackupCutReader.PersistedCut cut) throws IOException {
    if (!manifest.source().tableGroupId().equals(cut.tableGroupId())
        || manifest.generation() != cut.generation()) {
      throw new IOException("persisted J57.2 cut differs from the manifest operation");
    }
  }

  static List<PlannedTable> resolveTables(BackupManifest manifest,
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

  static void validateDescriptor(PlannedTable planned, M3TableGroupPlan plan,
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

  static Map<ArtifactKind, String> resolveDomainArtifactIds(BackupManifest manifest)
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

  static void writeIncompleteManifest(Path path, BackupManifest plan,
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

  static BackupManifest completeManifest(BackupManifest plan,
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

  static Artifact artifact(Artifact planned,
      SnapshotRecordArtifactWriter.ArtifactFile file) {
    return new Artifact(planned.artifactId(), planned.kind(), planned.tableId(), file.byteCount(),
        file.sha256(), ArtifactState.SEALED);
  }

  static Artifact findArtifact(BackupManifest manifest, String id) throws IOException {
    return manifest.artifacts().stream().filter(item -> item.artifactId().equals(id)).findFirst()
        .orElseThrow(() -> new IOException("manifest artifact is missing"));
  }

  static ArtifactKind domainKind(BackupManifest plan, String artifactId) throws IOException {
    return findArtifact(plan, artifactId).kind();
  }

  static SnapshotRecordArtifactWriter.ArtifactFile withPath(
      SnapshotRecordArtifactWriter.ArtifactFile artifact, Path path) {
    return new SnapshotRecordArtifactWriter.ArtifactFile(artifact.artifactId(), path,
        artifact.byteCount(), artifact.sha256(), artifact.recordCount(), artifact.cellCount());
  }

  static Path artifactPath(Path directory, String artifactId) {
    return directory.resolve(safeId(artifactId) + ".j57");
  }

  static Path partialPath(Path finalPath) {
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

  static void installArtifact(Path partial, Path target) throws IOException {
    if (Files.isSymbolicLink(partial) || Files.isSymbolicLink(target)) {
      throw new IOException("snapshot artifact path contains a symbolic link");
    }
    try {
      Files.move(partial, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (AtomicMoveNotSupportedException unsupported) {
      throw new IOException("artifact storage does not support atomic publication", unsupported);
    }
  }

  static void removePartial(Path partial) throws IOException {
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

  static void ensureDirectory(Path directory) throws IOException {
    if (Files.exists(directory, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(directory)) {
      throw new IOException("backup operation directory is a symbolic link");
    }
    Files.createDirectories(directory);
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("backup operation path is not a directory");
    }
  }

  static void persistManifest(Path path, BackupManifest manifest) throws IOException {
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

  private record PreparedCommand(InitializationConfiguration initialization,
      BootstrapOperatorConfiguration operator, M3TableGroupPlan tablePlan, BackupManifest plan,
      Path operationDirectory, Path manifestPath, BackupManifest completedManifest) {}

  record PlannedTable(BackupManifest.TableSummary summary,
      TableSchemaCandidate schema, TableName table, Artifact artifact) {}
}
