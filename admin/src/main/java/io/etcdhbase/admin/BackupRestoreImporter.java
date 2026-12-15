package io.etcdhbase.admin;

import io.etcdhbase.admin.backup.BackupManifest;
import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.backup.BackupManifest.TableSnapshotProof;
import io.etcdhbase.admin.backup.BackupManifestFileReader;
import io.etcdhbase.admin.backup.BackupManifestLimits;
import io.etcdhbase.admin.backup.SnapshotRecordArtifactRestorer;
import io.etcdhbase.admin.backup.VerifiedBackupManifest;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import io.etcdhbase.admin.config.InitializationConfiguration.TableGroup;
import io.etcdhbase.admin.config.InitializationConfiguration.TableSchemaCandidate;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan;
import io.etcdhbase.core.maintenance.GenerationRebuildPlan.Generation;
import io.etcdhbase.core.maintenance.RestoreRoot;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseGenerationRebuildProgressStore;
import io.etcdhbase.hbase.storage.HBaseStorageTableImporter;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.HBaseSystemTableImporter;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;

/** Materializes a verified J57.3 backup into a fresh J55 table group through the J53 importer. */
public final class BackupRestoreImporter {
  private static final String OPERATION_ATTRIBUTE = "etcdhbase.j57.restore.operation";
  private static final String ROLE_ATTRIBUTE = "etcdhbase.j57.restore.role";
  private static final String PLAN_ATTRIBUTE = "etcdhbase.j57.restore.plan-digest";
  private static final HexFormat HEX = HexFormat.of();
  private static final Set<SystemRecordType> STAGING_EXCLUDED_SYSTEM_RECORDS =
      Set.of(SystemRecordType.INVOCATION, SystemRecordType.RESULT);

  public record RestoreResult(UUID operationId, long targetGeneration, long targetClusterId,
      HistoryLayout selectedLayout, RestoreRoot restoreRoot, List<TableName> targetTables,
      TableName progressTable) {
    public RestoreResult {
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(selectedLayout, "selectedLayout");
      Objects.requireNonNull(restoreRoot, "restoreRoot");
      targetTables = List.copyOf(targetTables);
      Objects.requireNonNull(progressTable, "progressTable");
    }
  }

  private record TableInput(BackupManifest.TableSummary summary,
      TableSchemaCandidate schema, TableName sourcePhysical, TableName stagePhysical,
      TableName targetPhysical, TableSnapshotProof artifactProof) {}

  private record TablePair(String tableId, StorageTableBinding source,
      StorageTableBinding target, PlannedHBaseTable sourceTable,
      PlannedHBaseTable targetTable) {}

  private record ValidatedBackup(BackupManifest manifest, Map<String, Path> artifacts,
      M3TableGroupPlan sourcePlan, RestoreRoot.SourceCut sourceCut) {
    private ValidatedBackup {
      artifacts = Map.copyOf(artifacts);
      Objects.requireNonNull(manifest, "manifest");
      Objects.requireNonNull(sourcePlan, "sourcePlan");
      Objects.requireNonNull(sourceCut, "sourceCut");
    }
  }

  private record RestoreTablePlans(M3TableGroupPlan stagePlan,
      M3TableGroupPlan targetPlan, List<TableInput> inputs, List<TablePair> pairs,
      Map<TableName, PlannedHBaseTable> stageDescriptors,
      Map<TableName, PlannedHBaseTable> targetDescriptors, TableInput systemInput) {
    private RestoreTablePlans {
      Objects.requireNonNull(stagePlan, "stagePlan");
      Objects.requireNonNull(targetPlan, "targetPlan");
      inputs = List.copyOf(inputs);
      pairs = List.copyOf(pairs);
      stageDescriptors = Map.copyOf(stageDescriptors);
      targetDescriptors = Map.copyOf(targetDescriptors);
      Objects.requireNonNull(systemInput, "systemInput");
    }
  }

  private record RewrittenRestoreTables(M3TableGroupPlan stagePlan,
      M3TableGroupPlan targetPlan, List<TableInput> inputs) {
    private RewrittenRestoreTables {
      Objects.requireNonNull(stagePlan, "stagePlan");
      Objects.requireNonNull(targetPlan, "targetPlan");
      inputs = List.copyOf(inputs);
    }
  }

  private record ProgressTablePlan(TableName table, PlannedHBaseTable planned) {
    private ProgressTablePlan {
      Objects.requireNonNull(table, "table");
      Objects.requireNonNull(planned, "planned");
    }
  }

  private record RebuildExecutionPlan(GenerationRebuildPlan plan,
      List<HBaseGenerationRebuildImporter.StorageTablePair> storagePairs,
      ProgressTablePlan progress, HBaseStorageTableImporter.Limits limits,
      long targetGeneration, long targetClusterId) {
    private RebuildExecutionPlan {
      storagePairs = List.copyOf(storagePairs);
      Objects.requireNonNull(plan, "plan");
      Objects.requireNonNull(progress, "progress");
      Objects.requireNonNull(limits, "limits");
    }
  }

  private record RebuildGenerations(Generation source, Generation target) {}

  private record RestorePlan(UUID operationId, HistoryLayout selectedLayout,
      ValidatedBackup backup, RestoreTablePlans tables, RebuildExecutionPlan rebuild) {
    private RestorePlan {
      Objects.requireNonNull(operationId, "operationId");
      Objects.requireNonNull(selectedLayout, "selectedLayout");
      Objects.requireNonNull(backup, "backup");
      Objects.requireNonNull(tables, "tables");
      Objects.requireNonNull(rebuild, "rebuild");
    }
  }

  private BackupRestoreImporter() {}

  /**
   * Restores a complete backup into operation-scoped staging and target tables. Original source
   * physical tables are only named for overlap checks; all source rows are read from the artifacts.
   */
  public static RestoreResult restore(Connection connection, AsyncConnection asyncConnection,
      InitializationConfiguration initialization, String tableGroupId,
      HistoryLayout selectedLayout, String targetSaltProfileId, String expectedTrustDomain,
      Path backupDirectory, UUID restoreOperationId, Duration timeout) throws Exception {
    validateArguments(connection, asyncConnection, initialization, selectedLayout,
        backupDirectory, restoreOperationId, timeout);
    ValidatedBackup backup = validateBackup(initialization, tableGroupId, selectedLayout,
        expectedTrustDomain, backupDirectory, restoreOperationId);
    RestorePlan plan = planRestore(connection, initialization, selectedLayout,
        targetSaltProfileId, restoreOperationId, timeout, backup);

    if (verificationOnly) {
      ProgressTablePlan progress = plan.rebuild().progress();
      try (Admin admin = connection.getAdmin()) {
        if (!verifyCreatedTable(admin, progress.table(), progress.planned().descriptor(),
            progress.planned())) {
          throw new IOException("verified restore operation is missing its planned progress table");
        }
        for (TableInput input : plan.tables().inputs()) {
          PlannedHBaseTable stage = plan.tables().stageDescriptors().get(input.stagePhysical());
          PlannedHBaseTable target = plan.tables().targetDescriptors().get(input.targetPhysical());
          if (!verifyCreatedTable(admin, input.stagePhysical(), stage.descriptor(), stage)
              || !verifyCreatedTable(admin, input.targetPhysical(), target.descriptor(), target)) {
            throw new IOException("verified restore operation is missing a planned table");
          }
        }
      }

      HBaseGenerationRebuildProgressStore progressStore =
          new HBaseGenerationRebuildProgressStore(asyncConnection, progress.table(), timeout);
      var progressState = progressStore.load(plan.rebuild().plan(), backup.sourceCut())
          .orElseThrow(() -> new IOException("verified restore progress is missing"));
      if (progressState.completedStage().filter(stage -> stage
          == io.etcdhbase.core.maintenance.GenerationRebuildProgress.Stage.TARGET_VERIFIED)
          .isEmpty()) {
        throw new IOException("restore progress has not reached TARGET_VERIFIED");
      }

      SystemTableBinding targetSystem = plan.tables().targetPlan().system();
      CommitState baseline = restoredControlBaseline(targetSystem, backup.sourceCut());
      RestoreRoot root;
      try (RequestScope scope = RequestScope.withTimeout(timeout)) {
        var sourceRecords = HBaseOperationAwaiter.await(HBaseSystemRecordStore.open(asyncConnection,
            plan.tables().stagePlan().system(), scope), timeout);
        var pinConfiguration = HBaseOperationAwaiter.await(
            SnapshotPinManager.readSealedConfiguration(sourceRecords, scope), timeout);
        var sourcePins = HBaseOperationAwaiter.await(SnapshotPinManager.openSealed(sourceRecords,
            pinConfiguration, java.time.Clock.systemUTC(), scope), timeout);
        var targetRecords = HBaseOperationAwaiter.await(HBaseSystemRecordStore.open(asyncConnection,
            targetSystem, scope), timeout);
        var targetPins = HBaseOperationAwaiter.await(SnapshotPinManager.openSealed(targetRecords,
            pinConfiguration, java.time.Clock.systemUTC(), scope), timeout);
        if (sourcePins.registryIdentity().equals(targetPins.registryIdentity())) {
          throw new IOException("restored pin registry reuses the source incarnation");
        }
        java.util.function.BiPredicate<ByteKey, ByteKey> pinValidator =
            (identity, value) -> targetPins.validatesPristineRestoreRecord(identity, value, scope).join();
        root = new HBaseGenerationRebuildImporter(asyncConnection, progressStore,
            plan.rebuild().limits()).verifyImportedPlanned(plan.rebuild().plan(),
                backup.sourceCut(), plan.rebuild().storagePairs(),
                plan.tables().stagePlan().system(), targetSystem,
                plan.tables().stageDescriptors(), plan.tables().targetDescriptors(),
                ByteKey.copyOf(CommitControlMessages.encode(baseline)),
                java.util.Optional.of(pinValidator));
        root.verify(plan.rebuild().plan(), backup.sourceCut());
        progressStore.verifyTarget(plan.rebuild().plan(), root);

        var control = HBaseOperationAwaiter.await(
            HBaseCommitControlStore.open(asyncConnection, targetSystem, scope), timeout);
        var current = HBaseOperationAwaiter.await(control.read(scope), timeout);
        if (current.isEmpty() || !Arrays.equals(CommitControlMessages.encode(baseline),
            CommitControlMessages.encode(current.orElseThrow().state()))) {
          throw new IOException("verified restore control baseline is missing or has advanced");
        }
      }
      return new RestoreResult(plan.operationId(), plan.rebuild().targetGeneration(),
          plan.rebuild().targetClusterId(), plan.selectedLayout(), root,
          plan.tables().inputs().stream().map(TableInput::targetPhysical).toList(), progress.table());
    }

    createOrResumeRestoreTables(connection, plan);
    materializeStagingTables(connection, plan);
    RestoreRoot restoreRoot = importAndVerifyTarget(asyncConnection, plan);
    return new RestoreResult(plan.operationId(), plan.rebuild().targetGeneration(),
        plan.rebuild().targetClusterId(), plan.selectedLayout(), restoreRoot,
        plan.tables().inputs().stream().map(TableInput::targetPhysical).toList(),
        plan.rebuild().progress().table());
  }

  /** Read-only strong verification of an already restored target operation. */
  public static RestoreResult verify(Connection connection, AsyncConnection asyncConnection,
      InitializationConfiguration initialization, String tableGroupId,
      HistoryLayout selectedLayout, String targetSaltProfileId, String expectedTrustDomain,
      Path backupDirectory, UUID restoreOperationId, Duration timeout) throws Exception {
    validateArguments(connection, asyncConnection, initialization, selectedLayout,
        backupDirectory, restoreOperationId, timeout);
    ValidatedBackup backup = validateBackup(initialization, tableGroupId, selectedLayout,
        expectedTrustDomain, backupDirectory, restoreOperationId);
    RestorePlan plan = planRestore(connection, initialization, selectedLayout,
        targetSaltProfileId, restoreOperationId, timeout, backup);

    try (Admin admin = connection.getAdmin()) {
      ProgressTablePlan progress = plan.rebuild().progress();
      verifyExistingRestoreTable(admin, progress.table(), progress.planned());
      for (TableInput input : plan.tables().inputs()) {
        verifyExistingRestoreTable(admin, input.stagePhysical(),
            plan.tables().stageDescriptors().get(input.stagePhysical()));
        verifyExistingRestoreTable(admin, input.targetPhysical(),
            plan.tables().targetDescriptors().get(input.targetPhysical()));
      }
    }
    for (TableInput input : plan.tables().inputs()) {
      PlannedHBaseTable stage = plan.tables().stageDescriptors().get(input.stagePhysical());
      boolean systemTable = input.sourcePhysical().equals(backup.sourcePlan().system().table());
      verifyMaterializedTable(connection, input.stagePhysical(), onlyFamily(stage.descriptor()),
          backup.manifest(), backup.artifacts(), input.artifactProof(),
          plan.tables().stagePlan().system(), systemTable);
    }

    ProgressTablePlan progress = plan.rebuild().progress();
    HBaseGenerationRebuildProgressStore progressStore =
        new HBaseGenerationRebuildProgressStore(asyncConnection, progress.table(), timeout);
    CommitState baseline = restoredControlBaselineForSourceCut(
        plan.tables().targetPlan().system(), backup.sourceCut());
    try (RequestScope scope = RequestScope.withTimeout(timeout)) {
      SnapshotPinManager restoredPins = openRestoredPins(asyncConnection, plan, scope);
      var pinValidator = java.util.Optional.<java.util.function.BiPredicate<ByteKey, ByteKey>>of(
          (identity, value) -> restoredPins.validatesPristineRestoreRecord(
              identity, value, scope).join());
      RestoreRoot restoreRoot = new HBaseGenerationRebuildImporter(asyncConnection, progressStore,
          plan.rebuild().limits()).verifyImportedPlanned(plan.rebuild().plan(), backup.sourceCut(),
              plan.rebuild().storagePairs(), plan.tables().stagePlan().system(),
              plan.tables().targetPlan().system(), plan.tables().stageDescriptors(),
              plan.tables().targetDescriptors(),
              ByteKey.copyOf(CommitControlMessages.encode(baseline)), pinValidator);
      restoreRoot.verify(plan.rebuild().plan(), backup.sourceCut());
      HBaseCommitControlStore control = HBaseOperationAwaiter.await(
          HBaseCommitControlStore.open(asyncConnection, plan.tables().targetPlan().system(), scope),
          timeout);
      CommitState observed = HBaseOperationAwaiter.await(control.read(scope), timeout)
          .orElseThrow(() -> new IOException("verified restore CONTROL baseline is missing"))
          .state();
      if (!Arrays.equals(CommitControlMessages.encode(baseline),
          CommitControlMessages.encode(observed))) {
        throw new IOException("verified restore CONTROL baseline differs from the source cut");
      }
      return new RestoreResult(plan.operationId(), plan.rebuild().targetGeneration(),
          plan.rebuild().targetClusterId(), plan.selectedLayout(), restoreRoot,
          plan.tables().inputs().stream().map(TableInput::targetPhysical).toList(),
          plan.rebuild().progress().table());
    }
  }

  private static void validateArguments(Connection connection, AsyncConnection asyncConnection,
      InitializationConfiguration initialization, HistoryLayout selectedLayout,
      Path backupDirectory, UUID restoreOperationId, Duration timeout) {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(asyncConnection, "asyncConnection");
    Objects.requireNonNull(initialization, "initialization");
    Objects.requireNonNull(selectedLayout, "selectedLayout");
    Objects.requireNonNull(backupDirectory, "backupDirectory");
    Objects.requireNonNull(restoreOperationId, "restoreOperationId");
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isZero() || timeout.isNegative()) throw new IllegalArgumentException("timeout must be positive");
  }

  private static ValidatedBackup validateBackup(InitializationConfiguration initialization,
      String tableGroupId, HistoryLayout selectedLayout, String expectedTrustDomain,
      Path backupDirectory, UUID restoreOperationId) throws IOException {
    Path root = requireDirectory(backupDirectory);
    Path manifestPath = requireRegularFile(root.resolve("manifest.json"));
    Path artifactDirectory = requireDirectory(root.resolve("artifacts"));
    BackupManifest manifest = BackupManifestFileReader.readFrom(
        manifestPath, BackupManifestLimits.defaults());
    Map<String, Path> artifacts = artifactFiles(manifest, artifactDirectory);
    VerifiedBackupManifest verified = VerifiedBackupManifest.verifyComplete(manifest,
        artifactContentSource(artifacts), BackupManifestLimits.defaults());
    if (manifest.completion() != Completion.COMPLETE
        || !manifest.operationId().equals(manifest.snapshotProof().operationId())
        || restoreOperationId.equals(manifest.operationId())) {
      throw new IOException("backup or restore operation identity is invalid");
    }

    M3TableGroupPlan configuredSource = M3TableGroupPlan.from(TableGroupPlanFactory.create(
        initialization, tableGroupId, selectedLayout));
    requireBackupMatchesConfiguration(manifest, configuredSource, expectedTrustDomain);
    RestoreRoot.SourceCut sourceCut = verified.restoreSourceCut(artifacts, configuredSource.system());
    return new ValidatedBackup(manifest, artifacts, configuredSource, sourceCut);
  }

  private static RestorePlan planRestore(Connection connection,
      InitializationConfiguration initialization, HistoryLayout selectedLayout,
      String targetSaltProfileId, UUID restoreOperationId, Duration timeout,
      ValidatedBackup backup) throws IOException {
    RestoreTablePlans tables = planRestoreTables(connection, initialization,
        targetSaltProfileId, restoreOperationId, backup);
    RebuildExecutionPlan rebuild = planRebuild(restoreOperationId, timeout, backup, tables);
    return new RestorePlan(restoreOperationId, selectedLayout, backup, tables, rebuild);
  }

  private static RestoreTablePlans planRestoreTables(Connection connection,
      InitializationConfiguration initialization, String targetSaltProfileId,
      UUID restoreOperationId, ValidatedBackup backup) throws IOException {
    RewrittenRestoreTables rewritten = rewriteRestoreTables(initialization, targetSaltProfileId,
        restoreOperationId, backup);
    String backendClusterId = connectedClusterId(connection);
    Map<TableName, PlannedHBaseTable> stageDescriptors = plannedTables(rewritten.stagePlan(),
        backendClusterId, restoreOperationId, "stage");
    Map<TableName, PlannedHBaseTable> targetDescriptors = plannedTables(rewritten.targetPlan(),
        backendClusterId, restoreOperationId, "target");
    Map<String, TablePair> pairsById = resolvePairs(rewritten.inputs(), rewritten.stagePlan(),
        rewritten.targetPlan(), stageDescriptors, targetDescriptors);
    TableInput systemInput = rewritten.inputs().stream().filter(input -> input.sourcePhysical()
        .equals(backup.sourcePlan().system().table())).findFirst().orElseThrow();
    requireSystemDescriptors(rewritten, stageDescriptors, targetDescriptors);
    return new RestoreTablePlans(rewritten.stagePlan(), rewritten.targetPlan(), rewritten.inputs(),
        List.copyOf(pairsById.values()), stageDescriptors, targetDescriptors, systemInput);
  }

  private static RewrittenRestoreTables rewriteRestoreTables(
      InitializationConfiguration initialization, String targetSaltProfileId,
      UUID restoreOperationId, ValidatedBackup backup) throws IOException {
    M3TableGroupPlan configuredSource = backup.sourcePlan();
    InitializationConfiguration.SaltProfile targetSalt = initialization.saltProfiles().stream()
        .filter(profile -> profile.id().equals(targetSaltProfileId))
        .findFirst().orElseThrow(() -> new IllegalArgumentException("target salt profile is not configured"));
    if (targetSalt.id().equals(configuredSource.source().saltProfile().id())) {
      throw new IllegalArgumentException("restore requires an independently selected target salt profile");
    }

    List<TableInput> inputs = resolveTableInputs(backup.manifest(), configuredSource,
        restoreOperationId);
    Map<String, String> stageNames = physicalNameMappings(inputs, true);
    Map<String, String> targetNames = physicalNameMappings(inputs, false);
    TableGroupInitializationPlan stageConfig = rewriteSelectedTables(initialization,
        configuredSource.source(), configuredSource.source().saltProfile().id(), stageNames);
    TableGroupInitializationPlan targetConfig = rewriteSelectedTables(initialization,
        configuredSource.source(), targetSalt.id(), targetNames);
    M3TableGroupPlan stagePlan = M3TableGroupPlan.from(stageConfig);
    M3TableGroupPlan targetPlan = M3TableGroupPlan.from(targetConfig);
    return new RewrittenRestoreTables(stagePlan, targetPlan, inputs);
  }

  private static void requireSystemDescriptors(RewrittenRestoreTables rewritten,
      Map<TableName, PlannedHBaseTable> stageDescriptors,
      Map<TableName, PlannedHBaseTable> targetDescriptors) throws IOException {
    if (stageDescriptors.get(rewritten.stagePlan().system().table()) == null
        || targetDescriptors.get(rewritten.targetPlan().system().table()) == null) {
      throw new IOException("selected backup has no system-table binding");
    }
  }

  private static Map<String, String> physicalNameMappings(List<TableInput> inputs,
      boolean staging) {
    Map<String, String> mappings = new HashMap<>();
    for (TableInput input : inputs) {
      TableName physical = staging ? input.stagePhysical() : input.targetPhysical();
      mappings.put(input.sourcePhysical().getNameAsString(), physical.getNameAsString());
    }
    return Map.copyOf(mappings);
  }

  private static RebuildExecutionPlan planRebuild(UUID restoreOperationId, Duration timeout,
      ValidatedBackup backup, RestoreTablePlans tables) throws IOException {
    List<GenerationRebuildPlan.TableMapping> mappings = tableMappings(tables.pairs());
    if (mappings.isEmpty()) throw new IOException("selected backup has no storage tables");
    RebuildGenerations generations = rebuildGenerations(restoreOperationId, backup, tables);
    GenerationRebuildPlan.SystemTableMapping systemMapping = systemTableMapping(tables);
    GenerationRebuildPlan rebuildPlan = new GenerationRebuildPlan(restoreOperationId,
        ByteKey.copyOf(tables.stagePlan().source().tableGroupId().getBytes(StandardCharsets.UTF_8)),
        generations.source(), generations.target(), mappings, systemMapping);
    String restorePlanIdentity = restorePlanIdentity(rebuildPlan.digest());
    HBaseStorageTableImporter.Limits limits = new HBaseStorageTableImporter.Limits(
        256, 8L << 20, 100_000, 4L << 20, 100_000_000, 1L << 40, timeout);

    validateMappings(mappings, tables, systemMapping);
    ProgressTablePlan progress = progressTablePlan(tables, restoreOperationId, rebuildPlan,
        restorePlanIdentity);
    return new RebuildExecutionPlan(rebuildPlan, storagePairs(tables.pairs()), progress, limits,
        generations.target().generationId(), generations.target().clusterId());
  }

  private static RebuildGenerations rebuildGenerations(UUID restoreOperationId,
      ValidatedBackup backup, RestoreTablePlans tables) {
    List<TableDescriptor> stageDescriptors = plannedDescriptors(tables.pairs(), true,
        tables.stageDescriptors().get(tables.stagePlan().system().table()));
    List<TableDescriptor> targetDescriptors = plannedDescriptors(tables.pairs(), false,
        tables.targetDescriptors().get(tables.targetPlan().system().table()));
    ByteKey sourceDigest = HBaseGenerationRebuildImporter.descriptorDigest(stageDescriptors);
    ByteKey targetDigest = HBaseGenerationRebuildImporter.descriptorDigest(targetDescriptors);
    List<ByteKey> sourceTables = physicalTables(tables.inputs(), true);
    List<ByteKey> targetTables = physicalTables(tables.inputs(), false);
    long generationId = targetGeneration(restoreOperationId, backup.manifest().generation());
    long clusterId = targetCluster(restoreOperationId, backup.sourceCut().clusterId());
    Generation source = new Generation(backup.manifest().generation(),
        backup.sourceCut().clusterId(), tables.stagePlan().system().profileFingerprint(),
        sourceDigest, sourceTables);
    Generation target = new Generation(generationId, clusterId,
        tables.targetPlan().system().profileFingerprint(), targetDigest, targetTables);
    return new RebuildGenerations(source, target);
  }

  private static List<ByteKey> physicalTables(List<TableInput> inputs, boolean staging) {
    return inputs.stream()
        .map(input -> staging ? input.stagePhysical() : input.targetPhysical())
        .map(BackupRestoreImporter::physical).toList();
  }

  private static GenerationRebuildPlan.SystemTableMapping systemTableMapping(
      RestoreTablePlans tables) {
    SystemTableBinding source = tables.stagePlan().system();
    SystemTableBinding target = tables.targetPlan().system();
    return new GenerationRebuildPlan.SystemTableMapping(tables.systemInput().summary().tableId(),
        physical(source.table()), physical(target.table()), source.profileFingerprint(),
        target.profileFingerprint(), source.keyCodec().formatVersion(),
        target.keyCodec().formatVersion(),
        GenerationRebuildPlan.SystemTableMapping.RESTORE_RETAINED_RECORD_TYPES);
  }

  private static List<HBaseGenerationRebuildImporter.StorageTablePair> storagePairs(
      List<TablePair> pairs) {
    return pairs.stream().sorted(Comparator.comparing(TablePair::tableId)).map(pair ->
        new HBaseGenerationRebuildImporter.StorageTablePair(pair.tableId(), pair.source(),
            pair.target())).toList();
  }

  private static List<GenerationRebuildPlan.TableMapping> tableMappings(List<TablePair> pairs) {
    return pairs.stream().sorted(Comparator.comparing(TablePair::tableId)).map(pair -> {
      RestoreRoot.DerivedDomain guard = switch (pair.source().layout()) {
        case CURRENT -> RestoreRoot.DerivedDomain.CURRENT_ROW_GUARD;
        case HISTORY -> RestoreRoot.DerivedDomain.HISTORY_ROW_GUARD;
        case NATIVE -> RestoreRoot.DerivedDomain.NATIVE_ROW_GUARD;
      };
      return new GenerationRebuildPlan.TableMapping(pair.tableId(),
          physical(pair.source().table()), physical(pair.target().table()), List.of(guard));
    }).toList();
  }

  private static List<TableDescriptor> plannedDescriptors(List<TablePair> pairs,
      boolean staging, PlannedHBaseTable systemTable) {
    List<TableDescriptor> descriptors = pairs.stream()
        .sorted(Comparator.comparing(TablePair::tableId))
        .map(pair -> staging ? pair.sourceTable().descriptor() : pair.targetTable().descriptor())
        .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
    descriptors.add(systemTable.descriptor());
    return List.copyOf(descriptors);
  }

  private static void validateMappings(List<GenerationRebuildPlan.TableMapping> mappings,
      RestoreTablePlans tables, GenerationRebuildPlan.SystemTableMapping systemMapping) {
    List<TablePair> pairs = tables.pairs().stream()
        .sorted(Comparator.comparing(TablePair::tableId)).toList();
    for (int index = 0; index < pairs.size(); index++) {
      TablePair pair = pairs.get(index);
      HBaseStorageTableImporter.validateMapping(mappings.get(index), pair.source(), pair.target(),
          pair.sourceTable().descriptor(), pair.targetTable().descriptor());
    }
    HBaseSystemTableImporter.validateMapping(systemMapping, tables.stagePlan().system(),
        tables.targetPlan().system(),
        tables.stageDescriptors().get(tables.stagePlan().system().table()).descriptor(),
        tables.targetDescriptors().get(tables.targetPlan().system().table()).descriptor());
  }

  private static ProgressTablePlan progressTablePlan(RestoreTablePlans tables,
      UUID restoreOperationId, GenerationRebuildPlan rebuildPlan, String restorePlanIdentity) {
    TableName progressTable = restorePhysicalName(tables.stagePlan().source().namespace(),
        restoreOperationId, "p", "progress");
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(
        HBaseGenerationRebuildProgressStore.descriptor(progressTable))
        .setValue(OPERATION_ATTRIBUTE, restoreOperationId.toString())
        .setValue(PLAN_ATTRIBUTE, restorePlanIdentity).build();
    return new ProgressTablePlan(progressTable,
        new PlannedHBaseTable(descriptor, new byte[0][]));
  }

  private static void createOrResumeRestoreTables(Connection connection, RestorePlan plan)
      throws Exception {
    try (Admin admin = connection.getAdmin()) {
      preflightRestoreTables(admin, plan);
      createRestoreTables(admin, plan);
    }
  }

  private static void preflightRestoreTables(Admin admin, RestorePlan plan) throws IOException {
    ProgressTablePlan progress = plan.rebuild().progress();
    preflightOrReject(admin, progress.table(), progress.planned().descriptor(), progress.planned());
    for (TableInput input : plan.tables().inputs()) {
      PlannedHBaseTable stage = plan.tables().stageDescriptors().get(input.stagePhysical());
      PlannedHBaseTable target = plan.tables().targetDescriptors().get(input.targetPhysical());
      preflightOrReject(admin, input.stagePhysical(), stage.descriptor(), stage);
      preflightOrReject(admin, input.targetPhysical(), target.descriptor(), target);
    }
  }

  private static void createRestoreTables(Admin admin, RestorePlan plan) throws Exception {
    ProgressTablePlan progress = plan.rebuild().progress();
    createOrResume(admin, progress.table(), progress.planned().descriptor(), progress.planned(),
        plan.operationId(), restorePlanIdentity(plan.rebuild().plan().digest()));
    for (TableInput input : plan.tables().inputs()) {
      PlannedHBaseTable stage = plan.tables().stageDescriptors().get(input.stagePhysical());
      PlannedHBaseTable target = plan.tables().targetDescriptors().get(input.targetPhysical());
      createOrResume(admin, input.stagePhysical(), stage.descriptor(), stage,
          plan.operationId(), null);
      createOrResume(admin, input.targetPhysical(), target.descriptor(), target,
          plan.operationId(), null);
    }
  }

  private static void materializeStagingTables(Connection connection, RestorePlan plan)
      throws IOException {
    ValidatedBackup backup = plan.backup();
    for (TableInput input : plan.tables().inputs()) {
      PlannedHBaseTable stage = plan.tables().stageDescriptors().get(input.stagePhysical());
      byte[] family = onlyFamily(stage.descriptor());
      boolean systemTable = input.sourcePhysical().equals(backup.sourcePlan().system().table());
      // Keep the artifact-to-HBase path streaming; the single strong table scan below verifies
      // every materialized row and rejects missing or unplanned cells after acknowledged writes.
      // Invocation and result records remain covered by the artifact digest but never enter stage.
      SnapshotRecordArtifactRestorer.streamTable(backup.manifest(), input.artifactProof(),
          requireArtifact(backup.artifacts(), input.artifactProof().tableArtifactId()),
          plan.tables().stagePlan().system(), (row, cells) -> {
            if (!isExcludedFromRestoreStage(row, plan.tables().stagePlan().system(), systemTable)) {
              materializeRow(connection, input.stagePhysical(), family, row, cells,
                  plan.rebuild().limits().operationTimeout());
            }
          });
      verifyMaterializedTable(connection, input.stagePhysical(), family, backup.manifest(),
          backup.artifacts(), input.artifactProof(), plan.tables().stagePlan().system(), systemTable);
    }
  }

  private static RestoreRoot importAndVerifyTarget(AsyncConnection asyncConnection,
      RestorePlan plan) throws Exception {
    ProgressTablePlan progress = plan.rebuild().progress();
    HBaseGenerationRebuildProgressStore progressStore =
        new HBaseGenerationRebuildProgressStore(asyncConnection, progress.table(),
            plan.rebuild().limits().operationTimeout());
    SystemTableBinding target = plan.tables().targetPlan().system();
    CommitState baseline = restoredControlBaselineForSourceCut(target, plan.backup().sourceCut());
    try (RequestScope scope = RequestScope.withTimeout(plan.rebuild().limits().operationTimeout())) {
      var control = HBaseOperationAwaiter.await(HBaseCommitControlStore.open(asyncConnection, target, scope),
          plan.rebuild().limits().operationTimeout());
      var existingProgress = progressStore.load(plan.rebuild().plan(), plan.backup().sourceCut());
      boolean alreadyVerified = existingProgress.flatMap(
          io.etcdhbase.core.maintenance.GenerationRebuildProgress::completedStage)
          .filter(stage -> stage == io.etcdhbase.core.maintenance.GenerationRebuildProgress.Stage.TARGET_VERIFIED)
          .isPresent();
      var current = HBaseOperationAwaiter.await(control.read(scope), plan.rebuild().limits().operationTimeout());
      if (!alreadyVerified && current.isPresent()) {
        throw new IOException("unverified restore target already has a control row");
      }
      java.util.Optional<SnapshotPinManager> restoredPins = java.util.Optional.empty();
      if (alreadyVerified) {
        // A live or changed target is not a resumable import, even if its root remains valid.
        if (current.isPresent() && !Arrays.equals(CommitControlMessages.encode(baseline),
            CommitControlMessages.encode(current.orElseThrow().state()))) {
          throw new IOException("restore target control has advanced beyond its verified baseline");
        }
        progressStore.loadRoot(plan.rebuild().plan(), plan.backup().sourceCut()).orElseThrow(
            () -> new IOException("verified restore root is missing"));
        restoredPins = java.util.Optional.of(initializeRestoredPins(asyncConnection, plan, scope));
      }
      java.util.Optional<java.util.function.BiPredicate<ByteKey, ByteKey>> pinValidator =
          restoredPins.map(manager -> (identity, value) ->
              manager.validatesPristineRestoreRecord(identity, value, scope).join());
      RestoreRoot root = new HBaseGenerationRebuildImporter(asyncConnection, progressStore,
          plan.rebuild().limits()).importAndVerifyPlanned(plan.rebuild().plan(),
              plan.backup().sourceCut(), plan.rebuild().storagePairs(),
              plan.tables().stagePlan().system(), target,
              plan.tables().stageDescriptors(), plan.tables().targetDescriptors(),
              ByteKey.copyOf(CommitControlMessages.encode(baseline)), pinValidator);
      root.verify(plan.rebuild().plan(), plan.backup().sourceCut());
      requireSelectedTargetVerified(progressStore, plan);
      if (restoredPins.isEmpty()) initializeRestoredPins(asyncConnection, plan, scope);
      var verifiedTarget = progressStore.verifyTarget(plan.rebuild().plan(), root);
      HBaseOperationAwaiter.await(control.initializeRestoredIfAbsent(baseline, verifiedTarget, scope),
          plan.rebuild().limits().operationTimeout());
      return root;
    }
  }

  private static SnapshotPinManager initializeRestoredPins(AsyncConnection connection, RestorePlan plan,
      RequestScope scope) throws Exception {
    Duration timeout = plan.rebuild().limits().operationTimeout();
    var source = HBaseOperationAwaiter.await(HBaseSystemRecordStore.open(connection,
        plan.tables().stagePlan().system(), scope), timeout);
    var configuration = HBaseOperationAwaiter.await(
        SnapshotPinManager.readSealedConfiguration(source, scope), timeout);
    var sourceRegistry = HBaseOperationAwaiter.await(
        SnapshotPinManager.openSealed(source, configuration, java.time.Clock.systemUTC(), scope), timeout);
    var target = HBaseOperationAwaiter.await(HBaseSystemRecordStore.open(connection,
        plan.tables().targetPlan().system(), scope), timeout);
    var targetRegistry = HBaseOperationAwaiter.await(
        SnapshotPinManager.initializeFresh(target, configuration, scope), timeout);
    if (sourceRegistry.registryIdentity().equals(targetRegistry.registryIdentity())) {
      throw new IOException("restored pin registry reuses the source incarnation");
    }
    return targetRegistry;
  }

  private static SnapshotPinManager openRestoredPins(AsyncConnection connection, RestorePlan plan,
      RequestScope scope) throws Exception {
    Duration timeout = plan.rebuild().limits().operationTimeout();
    var source = HBaseOperationAwaiter.await(HBaseSystemRecordStore.open(connection,
        plan.tables().stagePlan().system(), scope), timeout);
    var sourceConfiguration = HBaseOperationAwaiter.await(
        SnapshotPinManager.readSealedConfiguration(source, scope), timeout);
    var sourceRegistry = HBaseOperationAwaiter.await(SnapshotPinManager.openSealed(source,
        sourceConfiguration, java.time.Clock.systemUTC(), scope), timeout);
    var target = HBaseOperationAwaiter.await(HBaseSystemRecordStore.open(connection,
        plan.tables().targetPlan().system(), scope), timeout);
    var targetConfiguration = HBaseOperationAwaiter.await(
        SnapshotPinManager.readSealedConfiguration(target, scope), timeout);
    if (!sourceConfiguration.equals(targetConfiguration)) {
      throw new IOException("restored pin registry configuration differs from the source");
    }
    var targetRegistry = HBaseOperationAwaiter.await(SnapshotPinManager.openSealed(target,
        targetConfiguration, java.time.Clock.systemUTC(), scope), timeout);
    if (sourceRegistry.registryIdentity().equals(targetRegistry.registryIdentity())) {
      throw new IOException("restored pin registry reuses the source incarnation");
    }
    return targetRegistry;
  }

  private static CommitState restoredControlBaselineForSourceCut(
      SystemTableBinding target, RestoreRoot.SourceCut cut) {
    return CommitState.restore(CommitState.EVENT_INDEX_FORMAT_VERSION, target.profileFingerprint(),
        java.util.Optional.empty(), 0, 0, 1, cut.publishedSequence(), cut.publishedRevision(),
        cut.finalizedSequence(), cut.finalizedRevision(), java.util.Optional.empty(), cut.compactRevision());
  }

  private static void requireSelectedTargetVerified(HBaseGenerationRebuildProgressStore progressStore,
      RestorePlan plan) throws IOException {
    var progress = progressStore.load(plan.rebuild().plan(), plan.backup().sourceCut())
        .orElseThrow();
    if (progress.completedStage().filter(stage -> stage
        == io.etcdhbase.core.maintenance.GenerationRebuildProgress.Stage.TARGET_VERIFIED)
        .isEmpty()) {
      throw new IOException("restore target has not reached the selected verified stage");
    }
  }

  private static void verifyExistingRestoreTable(Admin admin, TableName name,
      PlannedHBaseTable planned) throws IOException {
    if (!admin.tableExists(name)) {
      throw new IOException("verified restore operation is missing a planned table");
    }
    TableDescriptor actual = admin.getDescriptor(name);
    if (!planned.matches(actual) || !planned.matchesInitialRegions(admin.getRegions(name))) {
      throw new IOException("verified restore table differs from its planned descriptor or regions");
    }
  }

  static TableName restorePhysicalName(String namespace, UUID operationId, String role,
      String tableId) {
    String operation = operationId.toString().replace("-", "");
    String digest = HEX.formatHex(sha256(tableId.getBytes(StandardCharsets.UTF_8))).substring(0, 16);
    return TableName.valueOf(namespace, "j57r_" + operation + "_" + role + "_" + digest);
  }

  private static String restorePlanIdentity(ByteKey planDigest) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update("etcd-hbase/j57/restore-target-identity/v1".getBytes(StandardCharsets.US_ASCII));
      digest.update(planDigest.bytes());
      STAGING_EXCLUDED_SYSTEM_RECORDS.stream().sorted().forEach(type ->
          digest.update((byte) type.id()));
      return HEX.formatHex(digest.digest());
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
  }

  private static void requireBackupMatchesConfiguration(BackupManifest manifest,
      M3TableGroupPlan source, String expectedTrustDomain) throws IOException {
    var plan = source.source();
    var profile = plan.saltProfile();
    var format = manifest.formatProfile();
    if (expectedTrustDomain == null || !expectedTrustDomain.equals(manifest.source().trustDomainId())
        || !manifest.source().tableGroupId().equals(plan.tableGroupId())
        || format.schemaVersion() != plan.schemaVersion()
        || !format.saltProfileId().equals(profile.id())
        || !format.saltStrategyId().equals(profile.strategyId())
        || format.saltEncodingVersion() != profile.encodingVersion()
        || format.saltBucketCount() != profile.bucketCount()
        || format.saltWidthBytes() != profile.saltWidthBytes()
        || !format.historyLayoutId().equals(plan.historyLayout().name())) {
      throw new IOException("backup source schema or trust identity differs from selected J55 input");
    }
    if (manifest.generation() <= 0) throw new IOException("backup source generation is invalid");
  }

  private static List<TableInput> resolveTableInputs(BackupManifest manifest,
      M3TableGroupPlan source, UUID operationId) throws IOException {
    Map<String, TableSchemaCandidate> schemas = new HashMap<>();
    for (TableSchemaCandidate schema : source.source().tables()) {
      String physical = TableName.valueOf(source.source().namespace(), schema.tableName()).getNameAsString();
      schemas.put(physical, schema);
    }
    Map<String, TableSnapshotProof> proofs = manifest.snapshotProof().tables().stream()
        .collect(java.util.stream.Collectors.toUnmodifiableMap(TableSnapshotProof::tableId,
            proof -> proof));
    List<TableInput> inputs = new ArrayList<>();
    Set<TableName> seenSource = new HashSet<>();
    Set<TableName> seenNew = new HashSet<>();
    for (BackupManifest.TableSummary summary : manifest.tables()) {
      TableSchemaCandidate schema = schemas.remove(summary.physicalName());
      TableSnapshotProof proof = proofs.get(summary.tableId());
      if (schema == null || proof == null || !proof.physicalName().equals(summary.physicalName())
          || summary.schemaVersion() != schema.schemaVersion()
          || summary.profileVersion() != schema.profileVersion()) {
        throw new IOException("backup table inventory differs from the selected J55 schema");
      }
      TableName sourcePhysical = TableName.valueOf(summary.physicalName());
      if (!sourcePhysical.getNamespaceAsString().equals(source.source().namespace())
          || !seenSource.add(sourcePhysical)) throw new IOException("backup table inventory is ambiguous");
      TableName stage = restorePhysicalName(source.source().namespace(), operationId, "s",
          summary.tableId());
      TableName target = restorePhysicalName(source.source().namespace(), operationId, "t",
          summary.tableId());
      if (!seenNew.add(stage) || !seenNew.add(target) || stage.equals(sourcePhysical)
          || target.equals(sourcePhysical)) throw new IOException("restore table identity collides");
      inputs.add(new TableInput(summary, schema, sourcePhysical, stage, target, proof));
    }
    if (!schemas.isEmpty() || inputs.size() != source.source().tables().size()
        || proofs.size() != inputs.size()) {
      throw new IOException("backup does not contain the exact selected J55 table inventory");
    }
    return inputs.stream().sorted(Comparator.comparing(input -> input.summary().tableId())).toList();
  }

  private static TableGroupInitializationPlan rewriteSelectedTables(
      InitializationConfiguration initialization, TableGroupInitializationPlan source,
      String saltProfileId, Map<String, String> namesByOriginalPhysical) {
    List<String> splitKeys = initialization.saltProfiles().stream()
        .filter(profile -> profile.id().equals(saltProfileId)).findFirst().orElseThrow()
        .splitKeysHex();
    TableGroup selected = initialization.tableGroups().stream()
        .filter(group -> group.id().equals(source.tableGroupId())).findFirst().orElseThrow();
    TableSchemaCandidate system = rename(selected.systemTable(), source.namespace(),
        namesByOriginalPhysical, splitKeys);
    List<InitializationConfiguration.HistoryLayoutCandidate> history = selected.historyCandidates()
        .stream().map(candidate -> {
          return new InitializationConfiguration.HistoryLayoutCandidate(candidate.historyLayout(),
              candidate.tables().stream().map(table -> rename(table, source.namespace(),
                  namesByOriginalPhysical, splitKeys)).toList());
        }).toList();
    TableGroup replaced = new TableGroup(selected.id(), selected.schemaVersion(),
        selected.hbaseProfileId(), saltProfileId, selected.identityProviderId(),
        selected.historyLayout(), system, history);
    List<TableGroup> groups = initialization.tableGroups().stream()
        .map(group -> group.id().equals(selected.id()) ? replaced : group).toList();
    InitializationConfiguration rewritten = new InitializationConfiguration(
        initialization.schemaVersion(), initialization.hbaseProfiles(), initialization.saltProfiles(), groups);
    return TableGroupPlanFactory.create(rewritten, source.tableGroupId(), source.historyLayout());
  }

  private static TableSchemaCandidate rename(TableSchemaCandidate table, String namespace,
      Map<String, String> namesByOriginalPhysical, List<String> splitKeys) {
    String original = TableName.valueOf(namespace, table.tableName()).getNameAsString();
    String replacement = namesByOriginalPhysical.getOrDefault(original, table.tableName());
    return new TableSchemaCandidate(TableName.valueOf(replacement).getQualifierAsString(),
        table.schemaVersion(), table.profileVersion(), table.columnFamilies(), splitKeys,
        table.recordCategories(), table.identityPermissions());
  }

  private static Map<TableName, PlannedHBaseTable> plannedTables(M3TableGroupPlan plan,
      String backendClusterId, UUID operationId, String role) {
    Map<TableName, PlannedHBaseTable> result = new LinkedHashMap<>();
    for (TableSchemaCandidate schema : plan.source().tables()) {
      PlannedHBaseTable planned = M3FreshTableCreator.planned(plan, schema, backendClusterId);
      TableDescriptor descriptor = planned.descriptor();
      if (descriptor.getTableName().equals(plan.system().table())) {
        descriptor = plan.system().withAuxiliaryCapability(descriptor);
        descriptor = plan.system().withLeaseBindingCapability(descriptor);
        descriptor = plan.system().withLeaseExpiryCheckpointCapability(descriptor);
        descriptor = plan.system().withEventRevisionIndexCapability(descriptor);
      }
      descriptor = TableDescriptorBuilder.newBuilder(descriptor)
          .setValue(OPERATION_ATTRIBUTE, operationId.toString())
          .setValue(ROLE_ATTRIBUTE, role).build();
      result.put(descriptor.getTableName(), new PlannedHBaseTable(descriptor, planned.splitKeys()));
    }
    return Map.copyOf(result);
  }

  private static Map<String, TablePair> resolvePairs(List<TableInput> inputs,
      M3TableGroupPlan stage, M3TableGroupPlan target,
      Map<TableName, PlannedHBaseTable> stageDescriptors,
      Map<TableName, PlannedHBaseTable> targetDescriptors) throws IOException {
    Map<String, TablePair> result = new LinkedHashMap<>();
    for (TableInput input : inputs) {
      if (input.stagePhysical().equals(stage.system().table())) continue;
      StorageTableBinding sourceBinding = storageBinding(stage, input.stagePhysical());
      StorageTableBinding targetBinding = storageBinding(target, input.targetPhysical());
      PlannedHBaseTable sourceDescriptor = stageDescriptors.get(input.stagePhysical());
      PlannedHBaseTable targetDescriptor = targetDescriptors.get(input.targetPhysical());
      if (sourceBinding == null || targetBinding == null || sourceDescriptor == null
          || targetDescriptor == null || result.putIfAbsent(input.summary().tableId(), new TablePair(
              input.summary().tableId(), sourceBinding, targetBinding,
              sourceDescriptor, targetDescriptor)) != null) {
        throw new IOException("backup storage tables differ from selected J55 bindings");
      }
    }
    if (result.size() != inputs.size() - 1) throw new IOException("selected J55 storage bindings are incomplete");
    return Map.copyOf(result);
  }

  private static StorageTableBinding storageBinding(M3TableGroupPlan plan, TableName table) {
    if (plan.primary().table().equals(table)) return plan.primary();
    return plan.current().filter(binding -> binding.table().equals(table)).orElse(null);
  }

  private static void createOrResume(Admin admin, TableName name, TableDescriptor expected,
      PlannedHBaseTable planned, UUID operationId, String planDigest) throws Exception {
    if (!expected.getTableName().equals(name)
        || !operationId.toString().equals(expected.getValue(OPERATION_ATTRIBUTE))) {
      throw new IllegalArgumentException("restore table descriptor is not operation-bound");
    }
    if (planDigest != null && !planDigest.equals(expected.getValue(PLAN_ATTRIBUTE))) {
      throw new IllegalArgumentException("restore progress descriptor is not plan-bound");
    }
    if (!admin.tableExists(name)) {
      try {
        byte[][] splitKeys = planned == null ? null : planned.splitKeys();
        if (splitKeys == null || splitKeys.length == 0) admin.createTable(expected);
        else admin.createTable(expected, splitKeys);
      } catch (Exception createFailure) {
        if (!verifyCreatedTable(admin, name, expected, planned)) {
          if (createFailure instanceof InterruptedException) Thread.currentThread().interrupt();
          throw createFailure;
        }
      }
    }
    if (!verifyCreatedTable(admin, name, expected, planned)) {
      throw new IOException("restore table name is already owned by another descriptor or operation");
    }
  }

  private static void preflightOrReject(Admin admin, TableName name, TableDescriptor expected,
      PlannedHBaseTable planned) throws IOException {
    if (admin.tableExists(name) && !verifyCreatedTable(admin, name, expected, planned)) {
      throw new IOException("restore table name is already owned by another descriptor or operation");
    }
  }

  private static boolean verifyCreatedTable(Admin admin, TableName name,
      TableDescriptor expected, PlannedHBaseTable planned) {
    try {
      if (!admin.tableExists(name)) return false;
      TableDescriptor actual = admin.getDescriptor(name);
      if (planned != null) {
        return planned.matches(actual) && planned.matchesInitialRegions(admin.getRegions(name));
      }
      return expected.equals(actual);
    } catch (Exception unavailable) {
      return false;
    }
  }

  private static void materializeRow(Connection connection, TableName tableName, byte[] family,
      byte[] row, List<SnapshotRecordArtifactRestorer.Cell> cells, Duration timeout) throws IOException {
    List<KeyValue> expected = new ArrayList<>(cells.size());
    Put put = new Put(row).setDurability(Durability.SYNC_WAL);
    Delete delete = new Delete(row).setDurability(Durability.SYNC_WAL);
    boolean hasPut = false;
    boolean hasDelete = false;
    for (SnapshotRecordArtifactRestorer.Cell cell : cells) {
      if (!Arrays.equals(family, cell.family())) throw new IOException("artifact cell family differs from J55 schema");
      KeyValue.Type type;
      try { type = KeyValue.Type.codeToType(cell.type()); }
      catch (IllegalArgumentException malformed) { throw new IOException("artifact cell type is invalid", malformed); }
      KeyValue keyValue = new KeyValue(row, family, cell.qualifier(), cell.timestamp(), type,
          cell.value(), cell.tags());
      expected.add(keyValue);
      if (type == KeyValue.Type.Put) { put.add(keyValue); hasPut = true; }
      else { delete.add(keyValue); hasDelete = true; }
    }
    if (expected.isEmpty()) throw new IOException("artifact row contains no cells");
    RowMutations mutations = new RowMutations(row);
    if (hasPut) mutations.add((Mutation) put);
    if (hasDelete) mutations.add((Mutation) delete);
    try (Table table = connection.getTable(tableName)) {
      try {
        table.mutateRow(mutations);
      } catch (IOException uncertain) {
        if (Thread.currentThread().isInterrupted()) throw uncertain;
        try {
          if (exactRawRow(table, row, family, expected, timeout)) return;
        } catch (IOException readFailure) {
          uncertain.addSuppressed(readFailure);
        }
        throw new IOException("restore staging write acknowledgement is unknown; retry the same operation",
            uncertain);
      }
    }
  }

  private static boolean exactRawRow(Table table, byte[] row, byte[] family,
      List<KeyValue> expected, Duration timeout) throws IOException {
    Scan scan = new Scan().withStartRow(row, true).withStopRow(row, true).setRaw(true)
        .readAllVersions().setLimit(1).setCaching(1)
        .setConsistency(org.apache.hadoop.hbase.client.Consistency.STRONG).addFamily(family);
    try (ResultScanner scanner = table.getScanner(scan)) {
      Result observed = scanner.next();
      if (observed == null) return false;
      return sameCells(observed.rawCells(), expected, row, family);
    }
  }

  private static void verifyMaterializedTable(Connection connection, TableName tableName,
      byte[] family, BackupManifest manifest, Map<String, Path> artifacts,
      TableSnapshotProof proof,
      SystemTableBinding binding, boolean systemTable) throws IOException {
    try (Table table = connection.getTable(tableName);
         ResultScanner scanner = table.getScanner(new Scan().setRaw(true).readAllVersions()
             .setConsistency(org.apache.hadoop.hbase.client.Consistency.STRONG).setCaching(1))) {
      Result[] observed = {scanner.next()};
      SnapshotRecordArtifactRestorer.streamTable(manifest, proof,
          requireArtifact(artifacts, proof.tableArtifactId()), binding, (row, cells) -> {
            if (isExcludedFromRestoreStage(row, binding, systemTable)) return;
            if (observed[0] == null) throw new IOException("restore staging table is missing an artifact row");
            List<KeyValue> expected = cells.stream().map(cell -> new KeyValue(row, cell.family(),
                cell.qualifier(), cell.timestamp(), KeyValue.Type.codeToType(cell.type()),
                cell.value(), cell.tags())).toList();
            if (!sameCells(observed[0].rawCells(), expected, row, family)) {
              throw new IOException("restore staging scan differs from the verified artifact");
            }
            observed[0] = scanner.next();
          });
      if (observed[0] != null) throw new IOException("restore staging table contains unplanned rows");
    }
  }

  private static boolean isExcludedFromRestoreStage(byte[] row, SystemTableBinding binding,
      boolean systemTable) throws IOException {
    if (!systemTable) return false;
    try {
      return STAGING_EXCLUDED_SYSTEM_RECORDS.contains(binding.keyCodec().decode(row).type());
    } catch (RuntimeException malformed) {
      throw new IOException("system artifact contains an invalid record key", malformed);
    }
  }

  private static boolean sameCells(org.apache.hadoop.hbase.Cell[] actual, List<KeyValue> expected,
      byte[] row, byte[] family) {
    if (actual == null || actual.length != expected.size()) return false;
    for (int index = 0; index < actual.length; index++) {
      org.apache.hadoop.hbase.Cell left = actual[index];
      KeyValue right = expected.get(index);
      if (!Arrays.equals(org.apache.hadoop.hbase.CellUtil.cloneRow(left), row)
          || !Arrays.equals(org.apache.hadoop.hbase.CellUtil.cloneFamily(left), family)
          || !Arrays.equals(org.apache.hadoop.hbase.CellUtil.cloneQualifier(left),
              org.apache.hadoop.hbase.CellUtil.cloneQualifier(right))
          || left.getTimestamp() != right.getTimestamp()
          || left.getType().getCode() != right.getType().getCode()
          || !Arrays.equals(org.apache.hadoop.hbase.CellUtil.cloneValue(left),
              org.apache.hadoop.hbase.CellUtil.cloneValue(right))
          || !Arrays.equals(org.apache.hadoop.hbase.CellUtil.cloneTags(left),
              org.apache.hadoop.hbase.CellUtil.cloneTags(right))) return false;
    }
    return true;
  }

  private static byte[] onlyFamily(TableDescriptor descriptor) throws IOException {
    List<ColumnFamilyDescriptor> families = Arrays.asList(descriptor.getColumnFamilies());
    if (families.size() != 1) throw new IOException("restore table must have one payload family");
    return families.getFirst().getName();
  }

  private static Map<String, Path> artifactFiles(BackupManifest manifest, Path directory)
      throws IOException {
    Map<String, Path> paths = new LinkedHashMap<>();
    Set<String> expectedFiles = new HashSet<>();
    for (Artifact artifact : manifest.artifacts()) {
      String fileName = artifactFileName(artifact.artifactId());
      if (!expectedFiles.add(fileName)) {
        throw new IOException("backup artifact identifiers collide on disk");
      }
      Path path = requireRegularFile(directory.resolve(fileName));
      if (paths.putIfAbsent(artifact.artifactId(), path) != null) {
        throw new IOException("backup artifact identifiers are duplicated");
      }
    }
    Set<String> present = new HashSet<>();
    try (var entries = Files.newDirectoryStream(directory)) {
      for (Path entry : entries) {
        if (Files.isSymbolicLink(entry) || !Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("backup artifact directory contains an unsupported entry");
        }
        present.add(entry.getFileName().toString());
      }
    }
    if (!present.equals(expectedFiles)) throw new IOException("backup artifact set is incomplete or unexpected");
    return Map.copyOf(paths);
  }

  private static String artifactFileName(String artifactId) {
    return HEX.formatHex(sha256(artifactId.getBytes(StandardCharsets.UTF_8))) + ".j57";
  }

  private static VerifiedBackupManifest.ArtifactContentSource artifactContentSource(
      Map<String, Path> paths) {
    return new VerifiedBackupManifest.ArtifactContentSource() {
      @Override public Set<String> artifactIds() { return paths.keySet(); }
      @Override public java.io.InputStream open(String artifactId) throws IOException {
        Path path = paths.get(artifactId);
        if (path == null) throw new IOException("artifact is missing");
        return Files.newInputStream(requireRegularFile(path), LinkOption.NOFOLLOW_LINKS);
      }
    };
  }

  private static Path requireDirectory(Path path) throws IOException {
    Path normalized = path.toAbsolutePath().normalize();
    if (Files.isSymbolicLink(normalized) || !Files.isDirectory(normalized, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("backup directory is unavailable");
    }
    return normalized;
  }

  private static Path requireRegularFile(Path path) throws IOException {
    Path normalized = path.toAbsolutePath().normalize();
    if (Files.isSymbolicLink(normalized) || !Files.isRegularFile(normalized, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("backup artifact is unavailable");
    }
    return normalized;
  }

  private static Path requireArtifact(Map<String, Path> artifacts, String id) throws IOException {
    Path path = artifacts.get(id);
    if (path == null) throw new IOException("backup artifact is missing");
    return requireRegularFile(path);
  }

  private static String connectedClusterId(Connection connection) throws IOException {
    try (Admin admin = connection.getAdmin()) {
      String clusterId = admin.getClusterMetrics(EnumSet.of(ClusterMetrics.Option.CLUSTER_ID))
          .getClusterId();
      if (clusterId == null || clusterId.isBlank()) throw new IOException("target HBase identity is unavailable");
      return clusterId;
    }
  }

  private static long targetGeneration(UUID operationId, long sourceGeneration) {
    long value = operationId.getMostSignificantBits() & Long.MAX_VALUE;
    if (value == 0 || value == sourceGeneration) value = operationId.getLeastSignificantBits() & Long.MAX_VALUE;
    if (value == 0 || value == sourceGeneration) value = sourceGeneration == 1 ? 2 : 1;
    return value;
  }

  private static long targetCluster(UUID operationId, long sourceClusterId) {
    long value = operationId.getLeastSignificantBits();
    if (value == 0 || value == sourceClusterId) value = operationId.getMostSignificantBits();
    if (value == 0 || value == sourceClusterId) value = sourceClusterId == 1 ? 2 : 1;
    return value;
  }

  private static ByteKey physical(TableName table) { return ByteKey.copyOf(table.getName()); }

  private static byte[] sha256(byte[] bytes) {
    try { return MessageDigest.getInstance("SHA-256").digest(bytes); }
    catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException("SHA-256 unavailable", impossible); }
  }
}
