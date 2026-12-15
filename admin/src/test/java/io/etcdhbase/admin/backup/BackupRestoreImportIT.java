package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.BackupRestoreImporter;
import io.etcdhbase.admin.BackupRestoreImporter.RestoreResult;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.backup.BackupManifest.Artifact;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactKind;
import io.etcdhbase.admin.backup.BackupManifest.ArtifactState;
import io.etcdhbase.admin.backup.BackupManifest.Completion;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfiguration.HistoryLayout;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.admin.backup.BackupMaintenanceOperationStore;
import io.etcdhbase.admin.backup.BackupConsistentCutCoordinator;
import io.etcdhbase.admin.backup.BackupClosureVerifier;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.EventHistoryRegistryUpgrade;
import io.etcdhbase.core.commit.EventRevisionIndex;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.ManifestPreparation;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.PreparedEvent;
import io.etcdhbase.core.commit.PublicationSlot;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.lease.ExpiryCandidateIdentity;
import io.etcdhbase.core.lease.ExpiryCandidateRecord;
import io.etcdhbase.core.lease.LeaseBindingIdentity;
import io.etcdhbase.core.lease.LeaseBindingVersion;
import io.etcdhbase.core.lease.LeaseCostAdmission;
import io.etcdhbase.core.lease.LeaseEnumerationPointer;
import io.etcdhbase.core.lease.LeaseIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.api.HBaseCredentialAuthenticator;
import io.etcdhbase.hbase.api.HBaseUserContext;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import io.etcdhbase.hbase.backup.TemporaryExportHBaseClusterProcess;
import io.etcdhbase.hbase.codec.EventRevisionIndexMessages;
import io.etcdhbase.hbase.codec.InvocationMessages;
import io.etcdhbase.hbase.codec.LeaseBindingMessages;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.error.HBaseFailures;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseEventRevisionIndexRepository;
import io.etcdhbase.hbase.storage.HBaseInvocationRepository;
import io.etcdhbase.hbase.storage.HBaseManifestRepository;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Full J57.3 artifact export and J57.4 restore against a disposable ACL-enabled MiniDFS/HBase. */
final class BackupRestoreImportIT {
  private static final Duration OPERATION_TIMEOUT = Duration.ofMinutes(3);
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String TRUST_DOMAIN = "j57-isolated-it";

  @TempDir Path directory;

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void importsPublishedBackupIntoSeparateHistoryTableAndResumes() throws Exception {
    runHistoryLayout(HistoryLayout.SEPARATE_HISTORY_TABLE);
  }

  @Test
  @Timeout(value = 900, unit = TimeUnit.SECONDS)
  void importsPublishedBackupWithNativeCellVersionHistoryLayout() throws Exception {
    runHistoryLayout(HistoryLayout.NATIVE_CELL_VERSIONS);
  }

  private void runHistoryLayout(HistoryLayout layout) throws Exception {
    String superuser = UserGroupInformation.getCurrentUser().getShortUserName();
    try (TemporaryExportHBaseClusterProcess cluster =
        TemporaryExportHBaseClusterProcess.start(superuser)) {
      runBackupRestoreScenario(cluster, superuser, layout);
    }
  }

  private void runBackupRestoreScenario(TemporaryExportHBaseClusterProcess cluster,
      String superuser, HistoryLayout layout) throws Exception {
    Configuration configuration = cluster.clientConfiguration();
    User administrator = User.create(UserGroupInformation.getCurrentUser());
    try (Connection connection = ConnectionFactory.createConnection(configuration, administrator);
         Admin admin = connection.getAdmin()) {
      InitializationConfiguration initialization = initialization(configuration, layout);
      M3TableGroupPlan sourcePlan = M3TableGroupPlan.from(TableGroupPlanFactory.create(
          initialization, "local", layout));
      AuthenticationScope authScope = new AuthenticationScope(
          sourcePlan.source().tableGroupId(), sourcePlan.source().hbaseProfile().id());
      try (HBaseBackendIdentityProvider provider = new HBaseBackendIdentityProvider(
          sourcePlan.source().identityProviderId(), authScope, configuration,
          localAclSuperuserAuthenticator(superuser), (candidate, ignored) ->
              candidate.getAdmin().listNamespaces().thenApply(namespaces -> null),
          1, 1, Duration.ofSeconds(45));
          BackendCredentials credentials = new BackendCredentials(superuser, new char[0])) {
        AuthorizedBackendIdentity identity = provider.authenticate(credentials, authScope)
            .toCompletableFuture().get(60, TimeUnit.SECONDS);
        M3TableGroupInitializer.initializeFresh(sourcePlan,
            "sha256:" + sourcePlan.source().fingerprint(), identity, provider,
            new io.etcdhbase.core.commit.SnapshotPinConfiguration(2, 16,
                Duration.ofSeconds(60)));
        BackupScenarioContext context = prepareBackupScenario(configuration, administrator,
            initialization, layout, connection, admin, provider, identity, sourcePlan);
        ExportAndRestoreResult restored = exportAndRestore(context);
        long lostAckToOwnerTakeoverNanos = verifyUnknownAckRecovery(context, restored.backup());
        verifyRejectedRestores(context, restored.backup());
        long lostRevisions = assertSourceUnchanged(context, restored);
        recordMeasurements(layout, restored.backup().manifest(),
            restored.backup().manifest().boundary().revisionR(),
            restored.resume().restoredFinalizedRevision(), lostRevisions,
            context.cut().establishmentNanos(), restored.backup().snapshotExportNanos(),
            restored.resume().connectionFailureInjectionNanos(),
            restored.resume().sameOperationResumeNanos(),
            restored.resume().readOnlyVerifyNanos(),
            restored.resume().connectionFailureToOwnerTakeoverNanos(),
            lostAckToOwnerTakeoverNanos);
      }
    }
  }

  private BackupScenarioContext prepareBackupScenario(Configuration configuration,
      User administrator, InitializationConfiguration initialization, HistoryLayout layout,
      Connection connection, Admin admin, HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, M3TableGroupPlan sourcePlan) throws Exception {
    UUID operation = UUID.randomUUID();
    try (RequestScope scope = RequestScope.withTimeout(OPERATION_TIMEOUT)) {
      BackupFormatStores stores = enableBackupFormat(admin, provider, identity, sourcePlan, scope);
      HBaseMaterializationStore materialization = await(HBaseMaterializationStore.open(provider,
          identity, sourcePlan.primary(), sourcePlan.current(), scope));
      LeaseState initialLeaseState = LeaseState.grant(new LeaseIdentity(735, 9), 86_400,
          Math.addExact(System.currentTimeMillis(), TimeUnit.DAYS.toMillis(2)), 1);
      SeededSource seededSource = seedSelectedSource(stores.control(), stores.records(),
          materialization, sourcePlan, initialLeaseState, scope);
      BackupCut cut = establishBackupCut(stores.control(), materialization, operation,
          seededSource, scope);
      return new BackupScenarioContext(configuration, administrator, initialization, layout,
          connection, admin, provider, identity, sourcePlan, stores.control(), cut);
    }
  }

  private static BackupCut establishBackupCut(HBaseCommitControlStore control,
      HBaseMaterializationStore materialization, UUID operation, SeededSource seededSource,
      RequestScope scope) throws Exception {
    long startedAt = System.nanoTime();
    var status = await(new BackupConsistentCutCoordinator(
        new BackupMaintenanceOperationStore(control),
        (request, closureScope) -> materialization.verifyBackupPhysicalClosure(closureScope))
        .establish(operation, scope));
    long elapsed = elapsedNanos(startedAt);
    assertEquals(BackupMaintenanceFence.Phase.CUT_ESTABLISHED, status.phase());
    return new BackupCut(operation, status.generation(), seededSource, elapsed);
  }

  private ExportAndRestoreResult exportAndRestore(BackupScenarioContext context)
      throws Exception {
    ExportedBackup backup = exportBackup(context);
    ResumeMeasurements resume = verifyConnectionFailureResume(context, backup);
    return new ExportAndRestoreResult(backup, resume);
  }

  private ExportedBackup exportBackup(BackupScenarioContext context) throws Exception {
    String physicalClusterId = context.admin().getClusterMetrics().getClusterId();
    assertNotNull(physicalClusterId);
    BackupManifest planned = backupPlan(context.admin(), context.sourcePlan(), physicalClusterId,
        context.cut().operationId(), context.cut().generation());
    Path operationDirectory = directory.resolve("j57.3-operation-" + context.layout().name());
    Files.createDirectories(operationDirectory);
    Path manifestPath = operationDirectory.resolve("manifest.json");
    HBaseBackupCutReader cutReader = new HBaseBackupCutReader();
    HBaseBackupCutReader.PersistedCut exportCut = cutReader.read(context.connection(),
        context.sourcePlan().system(), context.cut().operationId(), context.cut().generation());
    long exportStarted = System.nanoTime();
    BackupSnapshotExportRun exportRun = BackupSnapshotExportRun.start(planned,
        context.connection(), context.administrator(), context.configuration(),
        context.sourcePlan(), operationDirectory, manifestPath);
    // Advance only liveness after the source proof version has been captured.
    advanceOwnerHeartbeat(context.provider(), context.identity(), context.sourcePlan().system());
    exportRun.run();
    BackupManifest complete = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(manifestPath);
    long snapshotExportNanos = elapsedNanos(exportStarted);
    HBaseBackupCutReader.PersistedCut persistedCut = assertCompleteBackup(context, complete,
        operationDirectory, exportCut, cutReader);
    assertSourceRemainsFenced(context);
    List<TableName> sourceTables = sourceTables(context.sourcePlan());
    ByteKey sourceDigest = digestTables(context.connection(), sourceTables);
    return new ExportedBackup(complete, operationDirectory, sourceTables, sourceDigest,
        snapshotExportNanos, persistedCut);
  }

  private static HBaseBackupCutReader.PersistedCut assertCompleteBackup(
      BackupScenarioContext context, BackupManifest complete, Path operationDirectory,
      HBaseBackupCutReader.PersistedCut exportCut, HBaseBackupCutReader cutReader)
      throws Exception {
    assertEquals(Completion.COMPLETE, complete.completion());
    assertSystemArtifactContainsInvocation(complete, operationDirectory, context.sourcePlan(),
        context.cut().seededSource().invocations());
    assertEquals(2, complete.snapshotProof().proofVersion());
    assertTrue(complete.snapshotProof().ownerEpoch() > 0);
    assertTrue(complete.snapshotProof().stateVersion() > 0);

    HBaseBackupCutReader.PersistedCut persistedCut = cutReader.read(context.connection(),
        context.sourcePlan().system(), context.cut().operationId(), context.cut().generation());
    assertEquals(complete.snapshotProof().ownerEpoch(), persistedCut.ownerEpoch());
    assertEquals(exportCut.stateVersion(), complete.snapshotProof().stateVersion());
    assertNotEquals(complete.snapshotProof().stateVersion(), persistedCut.stateVersion());
    assertTrue(exportCut.hasSameStableIdentity(persistedCut));
    return persistedCut;
  }

  private static void assertSourceRemainsFenced(BackupScenarioContext context) throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(OPERATION_TIMEOUT)) {
      CommitState fencedSource = await(context.control().read(scope)).orElseThrow().state();
      var fence = fencedSource.backupMaintenanceFence().orElseThrow();
      assertEquals(context.cut().operationId(), fence.operationId());
      assertEquals(BackupMaintenanceFence.Phase.CUT_ESTABLISHED, fence.phase());
      assertTrue(fence.admissionClosed(), "the old source must remain fenced at the cut");
      assertTrue(fencedSource.backupWriterTickets().isEmpty());
    }
  }

  private static List<TableName> sourceTables(M3TableGroupPlan sourcePlan) {
    return sourcePlan.source().tables().stream()
        .map(table -> TableName.valueOf(sourcePlan.source().namespace(), table.tableName()))
        .toList();
  }

  private ResumeMeasurements verifyConnectionFailureResume(BackupScenarioContext context,
      ExportedBackup backup) throws Exception {
    UUID operation = UUID.randomUUID();
    assertNoOperationTables(context.admin(), operation);
    long connectionFailureStarted = System.nanoTime();
    long connectionFailureInjectionNanos = injectConnectionFailure(context, backup, operation);
    try (AsyncConnection async = async(context.configuration(), context.administrator())) {
      long resumeStarted = System.nanoTime();
      RestoreResult resumed = restore(context, async, backup, operation);
      long sameOperationResumeNanos = elapsedNanos(resumeStarted);
      assertVerifiedRestore(resumed, backup.manifest(), backup.sourceTables(),
          context.admin(), context.layout());
      assertRestoredLeaseState(resumed, context.initialization(), context.sourcePlan(),
          context.provider(), context.identity(), context.cut().seededSource().leaseState());
      assertRestoredControlBaseline(resumed, context.initialization(), context.sourcePlan(),
          context.provider(), context.identity());
      long readOnlyVerifyNanos = verifyReadOnlyRestore(context, async, backup, operation, resumed);
      long restoredFinalizedRevision = resumeSameOperationAndTakeOver(
          context, async, backup, operation, resumed);
      return new ResumeMeasurements(connectionFailureInjectionNanos,
          sameOperationResumeNanos, readOnlyVerifyNanos,
          elapsedNanos(connectionFailureStarted), restoredFinalizedRevision);
    }
  }

  private long injectConnectionFailure(BackupScenarioContext context, ExportedBackup backup,
      UUID operation) throws Exception {
    long startedAt = System.nanoTime();
    try (Connection baseConnection = ConnectionFactory.createConnection(context.configuration(),
             context.administrator());
         AsyncConnection asyncConnection = async(context.configuration(), context.administrator())) {
      Connection failedConnection = failBeforeFirstStagingWrite(baseConnection);
      assertThrows(IOException.class, () -> restore(
          failedConnection, asyncConnection, context, backup, operation));
    }
    return elapsedNanos(startedAt);
  }

  private long verifyReadOnlyRestore(BackupScenarioContext context, AsyncConnection async,
      ExportedBackup backup, UUID operation, RestoreResult resumed) throws Exception {
    List<TableName> tablesBeforeVerify = Arrays.stream(context.admin().listTableNames())
        .sorted().toList();
    ByteKey beforeVerify = digestTables(context.connection(), restoreTables(resumed));
    long verifyStarted = System.nanoTime();
    RestoreResult verified = BackupRestoreImporter.verify(context.connection(), async,
        context.initialization(), "local", context.layout(), "target-salt", TRUST_DOMAIN,
        backup.operationDirectory(), operation, OPERATION_TIMEOUT);
    long verifyNanos = elapsedNanos(verifyStarted);
    assertEquals(resumed.restoreRoot().digest(), verified.restoreRoot().digest(),
        "read-only verification must return the same durable root");
    assertEquals(beforeVerify, digestTables(context.connection(), restoreTables(verified)),
        "verify must not mutate progress, target rows, or the restored CONTROL baseline");
    assertEquals(tablesBeforeVerify,
        Arrays.stream(context.admin().listTableNames()).sorted().toList(),
        "verify must not create or remove restore tables");
    return verifyNanos;
  }

  private long resumeSameOperationAndTakeOver(BackupScenarioContext context,
      AsyncConnection async, ExportedBackup backup, UUID operation, RestoreResult resumed)
      throws Exception {
    RestoreResult resumedAgain = restore(context, async, backup, operation);
    assertEquals(resumed.restoreRoot().digest(), resumedAgain.restoreRoot().digest(),
        "same-operation recovery must retain the verified restore root");
    long restoredFinalizedRevision = assertRestoredControlBaseline(resumedAgain,
        context.initialization(), context.sourcePlan(), context.provider(), context.identity());
    assertRestoredControlBaselineAndTakeover(resumedAgain, context.initialization(),
        context.sourcePlan(), context.provider(), context.identity(),
        backup.manifest().snapshotProof().ownerEpoch());
    return restoredFinalizedRevision;
  }

  private long verifyUnknownAckRecovery(BackupScenarioContext context, ExportedBackup backup)
      throws Exception {
    UUID operation = UUID.randomUUID();
    assertNoOperationTables(context.admin(), operation);
    AtomicBoolean ackLost = new AtomicBoolean();
    try (Connection ackBase = ConnectionFactory.createConnection(context.configuration(),
             context.administrator());
         AsyncConnection async = async(context.configuration(), context.administrator())) {
      Connection afterWriteLostAck = loseAckAfterFirstRealWrite(ackBase, ackLost);
      long lostAckStarted = System.nanoTime();
      RestoreResult restored = restore(afterWriteLostAck, async, context, backup, operation);
      assertTrue(ackLost.get(), "the fault was injected after a successful real HBase mutation");
      assertVerifiedRestore(restored, backup.manifest(), backup.sourceTables(),
          context.admin(), context.layout());
      assertRestoredLeaseState(restored, context.initialization(), context.sourcePlan(),
          context.provider(), context.identity(), context.cut().seededSource().leaseState());
      assertRestoredControlBaselineAndTakeover(restored, context.initialization(),
          context.sourcePlan(), context.provider(), context.identity(),
          backup.manifest().snapshotProof().ownerEpoch());
      return elapsedNanos(lostAckStarted);
    }
  }

  private void verifyRejectedRestores(BackupScenarioContext context, ExportedBackup backup)
      throws Exception {
    verifyCorruptAndMissingArtifactsFailBeforeDdl(context.connection(),
        context.administrator(), context.initialization(), backup.operationDirectory(),
        context.admin(), context.layout());
    verifyLegacyAndUnsupportedBackupsFailBeforeDdl(context.connection(),
        context.administrator(), context.initialization(), backup.operationDirectory(),
        context.admin(), context.layout());
    verifySchemaDowngradeFailsBeforeDdl(context.connection(), context.administrator(),
        context.initialization(), context.layout(), backup.operationDirectory(), context.admin());
    verifySameNameConflictIsPreserved(context.connection(), context.initialization(),
        backup.operationDirectory(), context.admin(), backup.manifest(), context.layout());
    verifyAclDenial(context.configuration(), context.initialization(),
        backup.operationDirectory(), backup.sourceTables(), context.admin(), context.layout());
  }

  private long assertSourceUnchanged(BackupScenarioContext context,
      ExportAndRestoreResult restored) throws Exception {
    ExportedBackup backup = restored.backup();
    assertEquals(backup.sourceDigest(), digestTables(context.connection(), backup.sourceTables()),
        "snapshot export and isolated restore must not mutate source tables");
    HBaseBackupCutReader.PersistedCut currentCut = new HBaseBackupCutReader().read(
        context.connection(), context.sourcePlan().system(), context.cut().operationId(),
        context.cut().generation());
    assertEquals(backup.persistedCut(), currentCut);
    long lostRevisions = Math.subtractExact(backup.manifest().boundary().revisionR(),
        restored.resume().restoredFinalizedRevision());
    assertEquals(0, lostRevisions,
        "the verified target baseline must include every finalized revision in the cut");
    return lostRevisions;
  }

  private RestoreResult restore(BackupScenarioContext context, AsyncConnection async,
      ExportedBackup backup, UUID operation) throws Exception {
    return restore(context.connection(), async, context, backup, operation);
  }

  private RestoreResult restore(Connection connection, AsyncConnection async,
      BackupScenarioContext context, ExportedBackup backup, UUID operation) throws Exception {
    return BackupRestoreImporter.restore(connection, async, context.initialization(), "local",
        context.layout(), "target-salt", TRUST_DOMAIN, backup.operationDirectory(), operation,
        OPERATION_TIMEOUT);
  }

  private static List<TableName> restoreTables(RestoreResult restored) {
    return java.util.stream.Stream.concat(restored.targetTables().stream(),
        java.util.stream.Stream.of(restored.progressTable())).toList();
  }

  private InitializationConfiguration initialization(Configuration configuration,
      HistoryLayout layout) throws Exception {
    String fileName = switch (layout) {
      case SEPARATE_HISTORY_TABLE -> "history-table.json";
      case NATIVE_CELL_VERSIONS -> "native-cell-versions.json";
      case UNDECIDED -> throw new IllegalArgumentException("history layout is undecided");
    };
    ObjectNode tree = (ObjectNode) JSON.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "j05", fileName)));
    String namespace = "j57it_" + UUID.randomUUID().toString().replace("-", "");
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("namespace", namespace);
    profile.put("quorum", "127.0.0.1");
    profile.put("client_port", configuration.getInt("hbase.zookeeper.property.clientPort", -1));

    ArrayNode salts = tree.withArray("salt_profiles");
    ObjectNode sourceSalt = (ObjectNode) salts.get(0);
    sourceSalt.put("id", "source-salt");
    sourceSalt.put("bucket_count", 2);
    sourceSalt.set("split_keys_hex", hexKeys("0001"));
    ObjectNode targetSalt = sourceSalt.deepCopy();
    targetSalt.put("id", "target-salt");
    targetSalt.put("bucket_count", 4);
    targetSalt.set("split_keys_hex", hexKeys("0001", "0002", "0003"));
    salts.add(targetSalt);

    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("salt_profile_id", "source-salt");
    group.put("history_layout", layout.name());
    ((ObjectNode) group.get("system_table")).set("split_keys_hex", hexKeys("0001"));
    ((ArrayNode) group.get("system_table").get("record_categories")).add("RESULT");
    for (var candidate : group.withArray("history_candidates")) {
      for (var table : candidate.withArray("tables")) {
        ((ObjectNode) table).set("split_keys_hex", hexKeys("0001"));
      }
    }
    return new InitializationConfigurationLoader().load(
        new java.io.ByteArrayInputStream(JSON.writeValueAsBytes(tree)));
  }

  private static ArrayNode hexKeys(String... values) {
    ArrayNode result = JSON.createArrayNode();
    for (String value : values) result.add(value);
    return result;
  }

  private static BackupFormatStores enableBackupFormat(Admin admin,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      M3TableGroupPlan plan, RequestScope scope)
      throws Exception {
    var binding = plan.system();
    String owner = "j57-it-owner";
    long now = System.currentTimeMillis();
    long deadline = now + TimeUnit.HOURS.toMillis(1);
    HBaseCommitControlStore control = await(HBaseCommitControlStore.open(
        provider, identity, binding, scope));
    assertFalse(control.supportsAuxiliary(),
        "fresh M3 source must begin with its declared legacy capability");
    cas(control, scope, state -> state.claimOwner(owner, now, deadline));

    TableDescriptor descriptor = admin.getDescriptor(binding.table());
    descriptor = binding.withAuxiliaryCapability(descriptor);
    admin.modifyTable(descriptor);
    control = await(HBaseCommitControlStore.open(provider, identity, binding, scope));
    assertTrue(control.supportsAuxiliary());
    cas(control, scope, state -> state.upgradeAuxiliaryFormat(owner, state.ownerEpoch(), now + 1));

    descriptor = binding.withLeaseBindingCapability(descriptor);
    admin.modifyTable(descriptor);
    control = await(HBaseCommitControlStore.open(provider, identity, binding, scope));
    assertTrue(control.supportsLeaseBindings());
    cas(control, scope, state -> state.upgradeLeaseBindingFormat(owner, state.ownerEpoch(), now + 2));

    descriptor = binding.withLeaseExpiryCheckpointCapability(descriptor);
    admin.modifyTable(descriptor);
    control = await(HBaseCommitControlStore.open(provider, identity, binding, scope));
    assertTrue(control.supportsLeaseExpiryCheckpoints());
    cas(control, scope, state -> state.upgradeLeaseExpiryFormat(owner, state.ownerEpoch(), now + 3));

    descriptor = binding.withEventRevisionIndexCapability(descriptor);
    admin.modifyTable(descriptor);
    control = await(HBaseCommitControlStore.open(provider, identity, binding, scope));
    assertTrue(control.supportsEventRevisionIndex());
    cas(control, scope, state -> state.upgradeEventIndexFormat(owner, state.ownerEpoch(), now + 4));

    HBaseSystemRecordStore records = await(HBaseSystemRecordStore.open(
        provider, identity, binding, scope));
    var eventControl = await(control.read(scope)).orElseThrow();
    var registry = await(new EventHistoryRegistryUpgrade(records, control,
        new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60)), Clock.systemUTC())
        .upgrade(new CommitOwnerService.OwnerToken(owner, eventControl.state().ownerEpoch()), scope));
    cas(control, scope, state -> state.enableAuthorizationBarrier(owner,
        registry.owner().epoch(), System.currentTimeMillis()));
    return new BackupFormatStores(control, records);
  }

  private static SeededSource seedSelectedSource(HBaseCommitControlStore control,
      HBaseSystemRecordStore records, HBaseMaterializationStore materialization,
      M3TableGroupPlan plan, LeaseState leaseState, RequestScope scope) throws Exception {
    CommitState state = await(control.read(scope)).orElseThrow().state();
    String owner = state.ownerInstance().orElseThrow();
    long epoch = state.ownerEpoch();
    TransactionId transaction = TransactionId.create();
    InvocationId invocation = InvocationId.create();
    ByteKey key = ByteKey.copyOf("j57-source-key".getBytes(StandardCharsets.UTF_8));
    byte[] value = "source-value".getBytes(StandardCharsets.UTF_8);
    StoredRecord record = StoredRecord.live(key,
        new StorageMetadata(1, 2, 1, 0, StorageMetadata.State.LIVE, value.length), value);
    PreparedCandidate candidate = new PreparedCandidate(transaction, epoch, 0, 1, record);
    PreparedEvent event = new PreparedEvent(transaction, epoch, 0, 1, 0,
        PreparedEvent.Kind.PUT, record, Optional.empty());
    var root = await(new ManifestPreparation(new HBaseManifestRepository(records),
        new ManifestPreparation.Limits(1, value.length, 1, 1_000_000))
        .prepare(transaction, epoch, 0, 1, List.of(candidate).iterator(),
            List.of(event).iterator(), scope));
    CommitDecision decision = new CommitDecision(transaction, invocation, 1, 1, 2,
        root.systemIdentity(), root.digest(), true);
    PublicationSlot selected = new PublicationSlot(transaction, invocation, epoch, 0, 1, 1, 2,
        true, root.systemIdentity(), root.digest());
    cas(control, scope, current -> current.publish(selected));
    assertEquals(io.etcdhbase.core.commit.MaterializationStore.ApplyResult.APPLIED,
        await(materialization.applySelected(decision, candidate, scope)));
    var retiredInvocation = InvocationBinding.restore(invocation,
        ByteKey.copyOf(new byte[32]), ByteKey.copyOf(new byte[32]), transaction, epoch,
        0, 1, InvocationBinding.State.WINDOW_CLOSED, Optional.empty(), Optional.empty(),
        Optional.empty(), false);
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(new HBaseInvocationRepository(records).createIfAbsent(retiredInvocation, scope)));
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(new HBaseEventRevisionIndexRepository(records).createIfAbsent(
            EventRevisionIndex.fromSelected(decision, root), scope)));
    cas(control, scope, current -> current.finalizePublication(transaction));

    TransactionId updateTransaction = TransactionId.create();
    InvocationId updateInvocation = InvocationId.create();
    byte[] updatedValue = "source-value-v2".getBytes(StandardCharsets.UTF_8);
    var leaseCosts = new LeaseCostAdmission(LeaseCostAdmission.DEFAULT_LIMITS);
    LeaseState updatedLeaseState = leaseState.withBindingAccounting(2, 1, key.length(),
        leaseCosts.revokeCostBytes(key, updatedValue.length),
        leaseCosts.bindingHistoryRecordBytes(key));
    StoredRecord updatedRecord = StoredRecord.live(key,
        new StorageMetadata(1, 3, 2, updatedLeaseState.identity().leaseId(),
            StorageMetadata.State.LIVE, updatedValue.length),
        updatedValue);
    PreparedCandidate update = new PreparedCandidate(updateTransaction, epoch, 1, 2, updatedRecord);
    PreparedEvent updateEvent = new PreparedEvent(updateTransaction, epoch, 1, 2, 0,
        PreparedEvent.Kind.PUT, updatedRecord, Optional.of(record));
    var updateRoot = await(new ManifestPreparation(new HBaseManifestRepository(records),
        new ManifestPreparation.Limits(1, updatedValue.length, 1, 1_000_000))
        .prepare(updateTransaction, epoch, 1, 2, List.of(update).iterator(),
            List.of(updateEvent).iterator(), scope));
    CommitDecision updateDecision = new CommitDecision(updateTransaction, updateInvocation,
        2, 2, 3, updateRoot.systemIdentity(), updateRoot.digest(), true);
    PublicationSlot updateSlot = new PublicationSlot(updateTransaction, updateInvocation, epoch,
        1, 2, 2, 3, true, updateRoot.systemIdentity(), updateRoot.digest());
    cas(control, scope, current -> current.publish(updateSlot));
    assertEquals(io.etcdhbase.core.commit.MaterializationStore.ApplyResult.APPLIED,
        await(materialization.applySelected(updateDecision, update, scope)));
    var updateInvocationBinding = InvocationBinding.restore(updateInvocation,
        ByteKey.copyOf(new byte[32]), ByteKey.copyOf(new byte[32]), updateTransaction, epoch,
        1, 2, InvocationBinding.State.WINDOW_CLOSED, Optional.empty(), Optional.empty(),
        Optional.empty(), false);
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(new HBaseInvocationRepository(records).createIfAbsent(updateInvocationBinding, scope)));
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(new HBaseEventRevisionIndexRepository(records).createIfAbsent(
            EventRevisionIndex.fromSelected(updateDecision, updateRoot), scope)));
    cas(control, scope, current -> current.finalizePublication(updateTransaction));
    var leaseBinding = new LeaseBindingVersion(updatedLeaseState.identity(), key, true,
        2, updatedRecord.metadata().createRevision(), updatedRecord.metadata().modificationRevision());
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.LEASE_BINDING,
            leaseBinding.recordIdentity().encode(), LeaseBindingMessages.encode(leaseBinding), scope)));
    cas(control, scope, current -> current.advanceCompactRevision(2));
    ByteKey leaseStateIdentity = LeaseRecordIdentity.stateVersion(
        updatedLeaseState.identity().leaseId(), updatedLeaseState.sequence());
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.LEASE_STATE, leaseStateIdentity,
            LeaseStateMessages.encode(updatedLeaseState), scope)));
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.LEASE_ENUMERATION,
            LeaseRecordIdentity.enumeration(updatedLeaseState.identity().leaseId()),
            new LeaseEnumerationPointer(updatedLeaseState.sequence()).encode(), scope)));
    var expiryCandidate = new ExpiryCandidateIdentity(updatedLeaseState.deadlineEpochMillis(),
        updatedLeaseState.identity().leaseId(), updatedLeaseState.identity().incarnation(),
        updatedLeaseState.renewalGeneration());
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.EXPIRY_CANDIDATE, expiryCandidate.encode(),
            new ExpiryCandidateRecord(updatedLeaseState.expiryCandidateSequence()).encode(), scope)));
    return new SeededSource(updatedLeaseState, List.of(retiredInvocation, updateInvocationBinding));
  }

  private static void assertRestoredLeaseState(RestoreResult restored,
      InitializationConfiguration initialization, M3TableGroupPlan sourcePlan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      LeaseState expected) throws Exception {
    var targetSalt = initialization.saltProfiles().stream()
        .filter(profile -> profile.id().equals("target-salt")).findFirst().orElseThrow();
    var targetSaltStrategy = new HashSaltStrategy(new io.etcdhbase.spi.salt.SaltProfile(
        targetSalt.strategyId(), targetSalt.encodingVersion(), targetSalt.bucketCount(),
        targetSalt.saltWidthBytes()));
    TableName targetSystemTable = restoreTableName(sourcePlan.source().namespace(),
        restored.operationId(), "t", "system");
    assertTrue(restored.targetTables().contains(targetSystemTable),
        "Lease assertions must read the system table returned by the actual restore result");
    SystemTableBinding targetSystem = new SystemTableBinding(targetSystemTable,
        sourcePlan.system().family(), sourcePlan.source().tableGroupId(), targetSalt.id(),
        targetSaltStrategy);
    try (RequestScope scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      HBaseSystemRecordStore records = await(HBaseSystemRecordStore.open(
          provider, identity, targetSystem, scope));
      ByteKey leaseStateIdentity = LeaseRecordIdentity.stateVersion(
          expected.identity().leaseId(), expected.sequence());
      LeaseState restoredState = LeaseStateMessages.decode(await(records.read(
          SystemRecordType.LEASE_STATE, leaseStateIdentity, scope)).orElseThrow());
      assertEquals(expected.identity(), restoredState.identity());
      assertEquals(expected.grantedTtlSeconds(), restoredState.grantedTtlSeconds());
      assertEquals(expected.deadlineEpochMillis(), restoredState.deadlineEpochMillis());
      assertEquals(expected.renewalGeneration(), restoredState.renewalGeneration());
      assertEquals(expected.sequence(), restoredState.sequence());
      assertEquals(new LeaseEnumerationPointer(expected.sequence()),
          LeaseEnumerationPointer.decode(await(records.read(SystemRecordType.LEASE_ENUMERATION,
              LeaseRecordIdentity.enumeration(expected.identity().leaseId()), scope)).orElseThrow()));
      var candidate = new ExpiryCandidateIdentity(expected.deadlineEpochMillis(),
          expected.identity().leaseId(), expected.identity().incarnation(),
          expected.renewalGeneration());
      assertEquals(new ExpiryCandidateRecord(expected.expiryCandidateSequence()),
          ExpiryCandidateRecord.decode(await(records.read(SystemRecordType.EXPIRY_CANDIDATE,
              candidate.encode(), scope)).orElseThrow()));
      var bindingIdentity = new LeaseBindingIdentity(expected.identity().leaseId(),
          expected.identity().incarnation(),
          ByteKey.copyOf("j57-source-key".getBytes(StandardCharsets.UTF_8)), expected.sequence());
      assertEquals(new LeaseBindingVersion(expected.identity(), bindingIdentity.key(), true,
          expected.sequence(), 1, 3), LeaseBindingMessages.decode(
              await(records.read(SystemRecordType.LEASE_BINDING, bindingIdentity.encode(), scope))
                  .orElseThrow()));
    }
  }

  private static long assertRestoredControlBaseline(RestoreResult restored,
      InitializationConfiguration initialization, M3TableGroupPlan sourcePlan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity) throws Exception {
    SystemTableBinding targetSystem = restoredSystemBinding(restored, initialization, sourcePlan);
    try (RequestScope scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var targetControl = await(HBaseCommitControlStore.open(
          provider, identity, targetSystem, scope));
      CommitState baseline = await(targetControl.read(scope)).orElseThrow().state();
      var cut = restored.restoreRoot().sourceCut();
      assertEquals(1, baseline.stateVersion());
      assertEquals(cut.publishedSequence(), baseline.publishedSequence());
      assertEquals(cut.publishedSequence(), baseline.finalizedSequence());
      assertEquals(cut.publishedRevision(), baseline.publishedRevision());
      assertEquals(cut.publishedRevision(), baseline.finalizedRevision());
      assertEquals(cut.compactRevision(), baseline.compactRevision());
      assertTrue(baseline.ownerInstance().isEmpty(), "restored owner state must start unclaimed");
      assertEquals(0, baseline.ownerEpoch());
      assertTrue(baseline.publication().isEmpty());
      assertTrue(baseline.backupMaintenanceFence().isEmpty());
      return baseline.finalizedRevision();
    }
  }

  private static void assertRestoredControlBaselineAndTakeover(RestoreResult restored,
      InitializationConfiguration initialization, M3TableGroupPlan sourcePlan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      long sourceOwnerEpoch) throws Exception {
    SystemTableBinding targetSystem = restoredSystemBinding(restored, initialization, sourcePlan);
    try (RequestScope scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var targetControl = await(HBaseCommitControlStore.open(
          provider, identity, targetSystem, scope));
      var observed = await(targetControl.read(scope)).orElseThrow();
      CommitState baseline = observed.state();
      assertEquals(0, baseline.ownerEpoch(), "source owner epoch must not be copied");
      long now = System.currentTimeMillis();
      CommitState claimed = baseline.claimOwner("j57-it-target-owner", now,
          Math.addExact(now, TimeUnit.MINUTES.toMillis(5)));
      assertTrue(await(targetControl.compareAndSet(observed, claimed, scope)),
          "the target must accept a new owner through its real HBase control row");
      CommitState current = await(targetControl.read(scope)).orElseThrow().state();
      assertEquals("j57-it-target-owner", current.ownerInstance().orElseThrow());
      assertEquals(Math.addExact(baseline.ownerEpoch(), 1), current.ownerEpoch());
      assertNotEquals("j57-it-owner", current.ownerInstance().orElseThrow());
      assertTrue(sourceOwnerEpoch > 0);
      assertThrows(IllegalStateException.class, () -> current.heartbeat("j57-it-owner",
          sourceOwnerEpoch, Math.addExact(now, TimeUnit.MINUTES.toMillis(10))),
          "the old source owner token must be rejected by the new target state");
    }
  }

  private static SystemTableBinding restoredSystemBinding(RestoreResult restored,
      InitializationConfiguration initialization, M3TableGroupPlan sourcePlan) throws Exception {
    var targetSalt = initialization.saltProfiles().stream()
        .filter(profile -> profile.id().equals("target-salt")).findFirst().orElseThrow();
    var strategy = new HashSaltStrategy(new io.etcdhbase.spi.salt.SaltProfile(
        targetSalt.strategyId(), targetSalt.encodingVersion(), targetSalt.bucketCount(),
        targetSalt.saltWidthBytes()));
    TableName table = restoreTableName(sourcePlan.source().namespace(), restored.operationId(),
        "t", "system");
    return new SystemTableBinding(table, sourcePlan.system().family(),
        sourcePlan.source().tableGroupId(), targetSalt.id(), strategy);
  }

  private static void cas(HBaseCommitControlStore control, RequestScope scope,
      java.util.function.UnaryOperator<CommitState> change) throws Exception {
    var observed = await(control.read(scope)).orElseThrow();
    assertTrue(await(control.compareAndSet(observed, change.apply(observed.state()), scope)));
  }

  private static void advanceOwnerHeartbeat(HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, SystemTableBinding binding) throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(OPERATION_TIMEOUT)) {
      HBaseCommitControlStore control = await(HBaseCommitControlStore.open(
          provider, identity, binding, scope));
      var observed = await(control.read(scope)).orElseThrow();
      CommitState state = observed.state();
      String owner = state.ownerInstance().orElseThrow();
      CommitState renewed = state.heartbeat(owner, state.ownerEpoch(),
          Math.addExact(state.ownerLeaseDeadlineEpochMillis(), 1_000));
      assertTrue(await(control.compareAndSet(observed, renewed, scope)));
    }
  }

  private static BackupManifest backupPlan(Admin admin, M3TableGroupPlan plan,
      String clusterId, UUID operationId, long generation) throws Exception {
    List<BackupManifest.TableSummary> summaries = new ArrayList<>();
    List<Artifact> artifacts = new ArrayList<>();
    for (var schema : plan.source().tables()) {
      TableName table = TableName.valueOf(plan.source().namespace(), schema.tableName());
      String tableId = schema.tableName().equals("system") ? "system"
          : schema.tableName().equals("history") ? "history" : "current";
      String descriptorDigest = HBaseSnapshotExporter.descriptorSha256(admin.getDescriptor(table));
      summaries.add(new BackupManifest.TableSummary(tableId, table.getNameAsString(),
          schema.schemaVersion(), schema.profileVersion(), descriptorDigest));
      artifacts.add(new Artifact("table-" + tableId, ArtifactKind.TABLE_DATA,
          tableId, 0, null, ArtifactState.PARTIAL));
    }
    artifacts.add(new Artifact("auxiliary", ArtifactKind.AUXILIARY_DATA,
        null, 0, null, ArtifactState.PARTIAL));
    artifacts.add(new Artifact("events", ArtifactKind.EVENT_DATA,
        null, 0, null, ArtifactState.PARTIAL));
    artifacts.add(new Artifact("closure", ArtifactKind.REFERENCE_CLOSURE,
        null, 0, null, ArtifactState.PARTIAL));
    var salt = plan.source().saltProfile();
    return new BackupManifest(BackupManifest.CURRENT_FORMAT_VERSION, operationId,
        new BackupManifest.SourceIdentity(TRUST_DOMAIN, clusterId, plan.source().tableGroupId()),
        generation, new BackupManifest.FormatProfile(plan.source().schemaVersion(), salt.id(),
            salt.strategyId(), salt.encodingVersion(), salt.bucketCount(), salt.saltWidthBytes(),
            plan.source().historyLayout().name()), new BackupManifest.Boundary(0, 1, 0),
        new BackupManifest.Coverage(false, 0, false, 0, 0, 0),
        new BackupManifest.ReferenceClosure("closure", 0, false), summaries, artifacts,
        Completion.INCOMPLETE);
  }

  private static void assertVerifiedRestore(RestoreResult restored, BackupManifest backup,
      List<TableName> sourceTables, Admin admin, HistoryLayout layout) throws Exception {
    assertNotEquals(backup.generation(), restored.targetGeneration());
    assertEquals(layout, restored.selectedLayout());
    assertEquals(restored.restoreRoot().targetGenerationId(), restored.targetGeneration());
    assertTrue(restored.targetGeneration() > 0);
    assertNotEquals(restored.restoreRoot().sourceCut().clusterId(), restored.targetClusterId());
    assertEquals(backup.snapshotProof().ownerEpoch(), restored.restoreRoot().sourceCut().ownerEpoch());
    assertEquals(backup.snapshotProof().stateVersion(), restored.restoreRoot().sourceCut().stateVersion());
    assertEquals(backup.boundary().sequenceS(), restored.restoreRoot().sourceCut().publishedSequence());
    assertEquals(backup.boundary().revisionR(), restored.restoreRoot().sourceCut().publishedRevision());
    assertEquals(backup.boundary().compactRevision(), restored.restoreRoot().sourceCut().compactRevision());
    assertEquals(sourceTables.size(), restored.targetTables().size());
    assertTrue(restored.targetTables().stream().noneMatch(sourceTables::contains));
    assertTrue(restored.targetTables().stream().allMatch(name ->
        name.getQualifierAsString().startsWith("j57r_")));
    assertTrue(restored.targetTables().stream().allMatch(name -> {
      try { return admin.tableExists(name); }
      catch (IOException failure) { return false; }
    }));
    assertEquals(sourceTables.size() - 1, restored.restoreRoot().tableProofs().size());
    for (var proof : restored.restoreRoot().tableProofs()) {
      assertEquals(proof.logical().sourceDigest(), proof.logical().targetDigest(),
          "each selected KV/history table must match its strong target readback");
    }
    if (layout == HistoryLayout.SEPARATE_HISTORY_TABLE) {
      var historyProof = restored.restoreRoot().tableProofs().stream()
          .filter(proof -> proof.tableId().equals("history")).findFirst().orElseThrow();
      assertTrue(historyProof.logical().sourceRecordCount() > 0,
          "the restore closure must include a retained historical KV version");
      assertEquals(historyProof.logical().sourceRecordCount(),
          historyProof.logical().targetRecordCount());
    } else {
      var nativeTable = backup.snapshotProof().tables().stream()
          .filter(proof -> proof.tableId().equals("current")).findFirst().orElseThrow();
      assertTrue(nativeTable.cellCount() > nativeTable.recordCount(),
          "the native layout backup must preserve multiple HBase cell versions per row");
    }
    assertSystemDomain(restored, SystemRecordType.INVOCATION, 0, 0);
    assertSystemDomain(restored, SystemRecordType.RESULT, 0, 0);
    assertSystemDomain(restored, SystemRecordType.CONTROL, 0, 0);
    assertSystemDomain(restored, SystemRecordType.EVENT, 2, 2);
    assertSystemDomain(restored, SystemRecordType.EVENT_REVISION_INDEX, 2, 2);
    assertSystemDomain(restored, SystemRecordType.LEASE_STATE, 1, 1);
    assertSystemDomain(restored, SystemRecordType.LEASE_ENUMERATION, 1, 1);
    assertSystemDomain(restored, SystemRecordType.LEASE_BINDING, 1, 1);
    assertSystemDomain(restored, SystemRecordType.EXPIRY_CANDIDATE, 1, 1);
    assertTrue(restored.restoreRoot().pageCheckpoints().stream()
        .allMatch(io.etcdhbase.core.maintenance.GenerationRebuildProgress.PageCheckpoint::complete));
    assertNotNull(restored.restoreRoot().systemTableProof());
  }

  private static void assertSystemDomain(RestoreResult restored, SystemRecordType type,
      long expectedSourceRows, long expectedTargetRows) {
    var proof = restored.restoreRoot().systemTableProof().recordTypeProofs().stream()
        .filter(item -> item.type() == type).findFirst().orElseThrow();
    assertEquals(expectedSourceRows, proof.sourceRowCount(), "source row count for " + type);
    assertEquals(expectedTargetRows, proof.targetRowCount(), "target row count for " + type);
  }

  private static void assertSystemArtifactContainsInvocation(BackupManifest manifest,
      Path backupDirectory, M3TableGroupPlan sourcePlan,
      List<InvocationBinding> expectedInvocations) throws Exception {
    var systemArtifact = manifest.snapshotProof().tables().stream()
        .filter(table -> table.tableId().equals("system"))
        .findFirst().orElseThrow();
    String artifactFile = java.util.HexFormat.of().formatHex(
        MessageDigest.getInstance("SHA-256").digest(
            systemArtifact.tableArtifactId().getBytes(StandardCharsets.UTF_8))) + ".j57";
    Map<ByteKey, InvocationBinding> expectedByIdentity = new HashMap<>();
    for (InvocationBinding expected : expectedInvocations) {
      InvocationBinding previous = expectedByIdentity.put(
          ByteKey.copyOf(expected.invocationId().bytes()), expected);
      assertNull(previous, "seeded invocation identities must be unique");
    }
    List<InvocationBinding> observedInvocations = new ArrayList<>();
    SnapshotRecordArtifactRestorer.streamTable(manifest, systemArtifact,
        backupDirectory.resolve("artifacts").resolve(artifactFile), sourcePlan.system(),
        (row, cells) -> {
          var key = sourcePlan.system().keyCodec().decode(row);
          if (key.type() != SystemRecordType.INVOCATION) return;
          assertEquals(1, cells.size(), "invocation rows must contain one live record cell");
          var valueCell = cells.getFirst();
          assertArrayEquals(sourcePlan.system().family(), valueCell.family());
          assertArrayEquals(new byte[] {'r'}, valueCell.qualifier());
          assertEquals(KeyValue.Type.Put, KeyValue.Type.codeToType(valueCell.type()));
          InvocationBinding expected = expectedByIdentity.remove(key.identity());
          assertNotNull(expected,
              "system artifact contains an unexpected or duplicate invocation identity");
          InvocationBinding actual = InvocationMessages.decode(valueCell.value());
          assertEquals(expected.invocationId(), actual.invocationId());
          assertEquals(expected.transactionId(), actual.transactionId());
          assertEquals(expected.preparedOwnerEpoch(), actual.preparedOwnerEpoch());
          assertEquals(expected.baseSequence(), actual.baseSequence());
          assertEquals(expected.baseRevision(), actual.baseRevision());
          assertEquals(expected.state(), actual.state());
          assertArrayEquals(InvocationMessages.encode(expected), valueCell.value());
          observedInvocations.add(actual);
        });
    assertTrue(expectedByIdentity.isEmpty(),
        "every seeded invocation must appear exactly once in the verified system artifact");
    assertEquals(2, observedInvocations.size(),
        "both selected source transactions must retain their invocation rows");
    assertEquals(2,
        observedInvocations.stream().map(InvocationBinding::transactionId).distinct().count(),
        "the two invocation rows must belong to separate selected transactions");
  }

  private void verifyCorruptAndMissingArtifactsFailBeforeDdl(Connection connection,
      User administrator, InitializationConfiguration initialization, Path backupDirectory,
      Admin admin, HistoryLayout layout) throws Exception {
    Path corrupt = copyBackup(backupDirectory,
        directory.resolve("corrupt-backup-" + layout.name()));
    Path first;
    try (var artifacts = Files.list(corrupt.resolve("artifacts"))) {
      first = artifacts.findFirst().orElseThrow();
    }
    byte[] bytes = Files.readAllBytes(first);
    bytes[bytes.length / 2] ^= 1;
    Files.write(first, bytes);
    UUID corruptOperation = UUID.randomUUID();
    try (AsyncConnection async = async(connection.getConfiguration(), administrator)) {
      BackupManifestValidationException corruptFailure = assertThrows(
          BackupManifestValidationException.class,
          () -> BackupRestoreImporter.restore(connection, async, initialization, "local",
              layout, "target-salt", TRUST_DOMAIN, corrupt,
              corruptOperation, OPERATION_TIMEOUT));
      assertTrue(corruptFailure.violations().contains("artifacts:digest-mismatch"));
    }
    assertNoOperationTables(admin, corruptOperation);

    Path missing = copyBackup(backupDirectory,
        directory.resolve("missing-backup-" + layout.name()));
    try (var entries = Files.list(missing.resolve("artifacts"))) {
      Files.delete(entries.findFirst().orElseThrow());
    }
    UUID missingOperation = UUID.randomUUID();
    try (AsyncConnection async = async(connection.getConfiguration(), administrator)) {
      IOException missingFailure = assertThrows(IOException.class,
          () -> BackupRestoreImporter.restore(connection, async, initialization, "local",
              layout, "target-salt", TRUST_DOMAIN, missing,
              missingOperation, OPERATION_TIMEOUT));
      assertEquals("backup artifact is unavailable", missingFailure.getMessage());
    }
    assertNoOperationTables(admin, missingOperation);
  }

  private void verifyLegacyAndUnsupportedBackupsFailBeforeDdl(Connection connection,
      User administrator, InitializationConfiguration initialization, Path backupDirectory,
      Admin admin, HistoryLayout layout) throws Exception {
    Path legacy = copyBackup(backupDirectory,
        directory.resolve("legacy-backup-" + layout.name()));
    Path manifestPath = legacy.resolve("manifest.json");
    ObjectNode legacyManifest = (ObjectNode) JSON.readTree(Files.readAllBytes(manifestPath));
    ObjectNode proof = (ObjectNode) legacyManifest.get("snapshot_proof");
    proof.put("proof_version", 1);
    proof.put("logical_format_version", SnapshotRecordArtifactWriter.LEGACY_FORMAT_VERSION);
    proof.remove(List.of("owner_epoch", "state_version"));
    Files.write(manifestPath, JSON.writeValueAsBytes(legacyManifest));
    UUID legacyOperation = UUID.randomUUID();
    try (AsyncConnection async = async(connection.getConfiguration(), administrator)) {
      assertThrows(Exception.class, () -> BackupRestoreImporter.restore(connection, async,
          initialization, "local", layout, "target-salt",
          TRUST_DOMAIN, legacy, legacyOperation, OPERATION_TIMEOUT));
    }
    assertNoOperationTables(admin, legacyOperation);

    Path unsupported = copyBackup(backupDirectory,
        directory.resolve("unsupported-backup-" + layout.name()));
    Path unsupportedManifestPath = unsupported.resolve("manifest.json");
    ObjectNode unsupportedManifest = (ObjectNode) JSON.readTree(
        Files.readAllBytes(unsupportedManifestPath));
    unsupportedManifest.put("format_version", 99);
    Files.write(unsupportedManifestPath, JSON.writeValueAsBytes(unsupportedManifest));
    UUID unsupportedOperation = UUID.randomUUID();
    try (AsyncConnection async = async(connection.getConfiguration(), administrator)) {
      assertThrows(Exception.class, () -> BackupRestoreImporter.restore(connection, async,
          initialization, "local", layout, "target-salt",
          TRUST_DOMAIN, unsupported, unsupportedOperation, OPERATION_TIMEOUT));
    }
    assertNoOperationTables(admin, unsupportedOperation);
  }

  private void verifySchemaDowngradeFailsBeforeDdl(Connection connection,
      User administrator, InitializationConfiguration initialization, HistoryLayout selectedLayout,
      Path backupDirectory, Admin admin) throws Exception {
    Path newerSchema = copyBackup(backupDirectory, directory.resolve("newer-schema-backup"));
    Path manifestPath = newerSchema.resolve("manifest.json");
    ObjectNode manifest = (ObjectNode) JSON.readTree(Files.readAllBytes(manifestPath));
    ((ObjectNode) manifest.get("format_profile")).put("schema_version",
        Math.addExact(initialization.schemaVersion(), 1));
    Files.write(manifestPath, JSON.writeValueAsBytes(manifest));

    UUID operation = UUID.randomUUID();
    try (AsyncConnection async = async(connection.getConfiguration(), administrator)) {
      IOException failure = assertThrows(IOException.class,
          () -> BackupRestoreImporter.restore(connection, async, initialization, "local",
              selectedLayout, "target-salt", TRUST_DOMAIN, newerSchema,
              operation, OPERATION_TIMEOUT),
          "an older target schema must not accept a newer source format");
      assertEquals("backup source schema or trust identity differs from selected J55 input",
          failure.getMessage());
    }
    assertNoOperationTables(admin, operation);
  }

  private void verifySameNameConflictIsPreserved(Connection connection,
      InitializationConfiguration initialization, Path backupDirectory, Admin admin,
      BackupManifest backup, HistoryLayout layout) throws Exception {
    UUID operation = UUID.randomUUID();
    UUID otherOperation = UUID.randomUUID();
    TableName conflict = restoreTableName(initialization.hbaseProfiles().getFirst().namespace(),
        operation, "t", "current");
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(conflict)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("x")).build())
        .setValue("j57.test.sentinel", "preserve")
        .setValue("etcdhbase.j57.restore.operation", otherOperation.toString())
        .build();
    admin.createTable(descriptor);
    TableDescriptor descriptorBefore = admin.getDescriptor(conflict);
    assertEquals(otherOperation.toString(),
        descriptorBefore.getValue("etcdhbase.j57.restore.operation"));
    try (Table table = connection.getTable(conflict)) {
      table.put(new Put(Bytes.toBytes("pre-existing-row"))
          .addColumn(Bytes.toBytes("x"), Bytes.toBytes("sentinel"),
              Bytes.toBytes("preserve")));
    }
    ByteKey dataBefore = digestTables(connection, List.of(conflict));
    try (AsyncConnection async = async(connection.getConfiguration(),
        User.create(UserGroupInformation.getCurrentUser()))) {
      assertThrows(IOException.class, () -> BackupRestoreImporter.restore(connection, async,
          initialization, "local", layout, "target-salt",
          TRUST_DOMAIN, backupDirectory, operation, OPERATION_TIMEOUT));
    }
    TableDescriptor descriptorAfter = admin.getDescriptor(conflict);
    assertEquals(descriptorBefore, descriptorAfter,
        "rejected restore must preserve the descriptor as stored by HBase");
    assertEquals(otherOperation.toString(),
        descriptorAfter.getValue("etcdhbase.j57.restore.operation"),
        "the colliding table remains owned by the other operation");
    assertEquals("preserve", descriptorAfter.getValue("j57.test.sentinel"));
    assertEquals(dataBefore, digestTables(connection, List.of(conflict)),
        "rejected restore must preserve pre-existing table data");
    assertEquals(List.of(conflict), Arrays.stream(admin.listTableNames())
        .filter(name -> name.getQualifierAsString().startsWith(
            "j57r_" + operation.toString().replace("-", "") + "_"))
        .sorted().toList(), "all names are preflighted before any restore DDL");
  }

  private void verifyAclDenial(Configuration configuration,
      InitializationConfiguration initialization, Path backupDirectory,
      List<TableName> sourceTables, Admin admin, HistoryLayout layout) throws Exception {
    User reader = User.create(UserGroupInformation.createRemoteUser("j57-import-reader"));
    UUID operation = UUID.randomUUID();
    try (Connection denied = ConnectionFactory.createConnection(configuration, reader);
         AsyncConnection deniedAsync = async(configuration, reader)) {
      IOException rejection = assertThrows(IOException.class,
          () -> BackupRestoreImporter.restore(denied, deniedAsync,
          initialization, "local", layout, "target-salt",
          TRUST_DOMAIN, backupDirectory, operation, OPERATION_TIMEOUT));
      assertEquals(io.etcdhbase.core.error.BackendFailure.Category.PERMISSION,
          HBaseFailures.classify(rejection).category());
    }
    assertNoOperationTables(admin, operation);
    assertTrue(sourceTables.stream().allMatch(name -> {
      try { return admin.tableExists(name); }
      catch (IOException failure) { return false; }
    }));
  }

  private static long elapsedNanos(long startedAt) {
    long elapsed = Math.subtractExact(System.nanoTime(), startedAt);
    if (elapsed <= 0) throw new IllegalStateException("monotonic test measurement did not advance");
    return elapsed;
  }

  private static void recordMeasurements(HistoryLayout layout, BackupManifest backup,
      long sourceFinalizedRevision, long restoredFinalizedRevision, long lostRevisions,
      long cutEstablishmentNanos, long snapshotExportNanos,
      long connectionFailureInjectionNanos,
      long sameOperationResumeNanos, long readOnlyVerifyNanos,
      long connectionFailureToOwnerTakeoverNanos,
      long lostAckToOwnerTakeoverNanos) throws IOException {
    String measurementDirectory = System.getProperty("j57.measurement-directory");
    if (measurementDirectory == null || measurementDirectory.isBlank()) return;
    String candidateHead = System.getProperty("j57.candidate-head", "");
    String candidateTree = System.getProperty("j57.candidate-tree", "");
    if (!candidateHead.matches("[0-9a-f]{40}") || !candidateTree.matches("[0-9a-f]{40}")) {
      throw new IOException("J57 candidate identity is required for measured gate evidence");
    }
    if (lostRevisions != 0 || sourceFinalizedRevision != restoredFinalizedRevision) {
      throw new IOException("restored CONTROL does not match the measured source cut");
    }
    ObjectNode result = JSON.createObjectNode();
    result.put("schema", "etcd-hbase-j57-measurement/v2");
    result.put("candidate_head", candidateHead);
    result.put("candidate_tree", candidateTree);
    result.put("history_layout", layout.name());
    result.put("backup_operation_id", backup.operationId().toString());
    result.put("source_cut_sequence", backup.boundary().sequenceS());
    result.put("source_finalized_revision", sourceFinalizedRevision);
    result.put("restored_finalized_revision", restoredFinalizedRevision);
    result.put("rpo_lost_finalized_revisions", lostRevisions);
    result.put("wall_clock_rpo_measured", false);
    result.put("cut_establishment_nanos", cutEstablishmentNanos);
    result.put("snapshot_export_nanos", snapshotExportNanos);
    result.put("connection_failure_injection_nanos", connectionFailureInjectionNanos);
    result.put("same_operation_resume_to_verified_nanos", sameOperationResumeNanos);
    result.put("read_only_verify_nanos", readOnlyVerifyNanos);
    result.put("connection_failure_to_owner_takeover_nanos",
        connectionFailureToOwnerTakeoverNanos);
    result.put("lost_ack_to_owner_takeover_nanos", lostAckToOwnerTakeoverNanos);
    Path directory = Path.of(measurementDirectory);
    if (!directory.isAbsolute()) throw new IOException("J57 measurement directory must be absolute");
    Files.createDirectories(directory);
    Path output = directory.resolve(layout.name().toLowerCase(java.util.Locale.ROOT) + ".json");
    Files.write(output, JSON.writeValueAsBytes(result), StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE);
  }

  private static Path copyBackup(Path source, Path target) throws IOException {
    Files.createDirectories(target);
    try (var paths = Files.walk(source)) {
      for (Path path : paths.sorted().toList()) {
        Path relative = source.relativize(path);
        if (relative.toString().isEmpty()) continue;
        Path destination = target.resolve(relative.toString());
        if (Files.isDirectory(path)) Files.createDirectories(destination);
        else Files.copy(path, destination);
      }
    }
    return target;
  }

  private static void assertNoOperationTables(Admin admin, UUID operation) throws Exception {
    String prefix = "j57r_" + operation.toString().replace("-", "") + "_";
    assertTrue(Arrays.stream(admin.listTableNames()).noneMatch(name ->
        name.getQualifierAsString().startsWith(prefix)));
  }

  private static TableName restoreTableName(String namespace, UUID operation,
      String role, String tableId) throws Exception {
    String digest = java.util.HexFormat.of().formatHex(
        MessageDigest.getInstance("SHA-256").digest(tableId.getBytes(StandardCharsets.UTF_8)))
        .substring(0, 16);
    return TableName.valueOf(namespace, "j57r_" + operation.toString().replace("-", "")
        + "_" + role + "_" + digest);
  }

  private static ByteKey digestTables(Connection connection, List<TableName> tables) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    for (TableName name : tables.stream().sorted().toList()) {
      digest.update(name.getName());
      try (Table table = connection.getTable(name);
           ResultScanner scanner = table.getScanner(new Scan().setRaw(true).readAllVersions()
               .setCaching(1))) {
        org.apache.hadoop.hbase.client.Result result;
        while ((result = scanner.next()) != null) {
          digest.update(result.getRow());
          for (Cell cell : result.rawCells()) {
            digest.update(CellUtil.cloneFamily(cell));
            digest.update(CellUtil.cloneQualifier(cell));
            digest.update(ByteBuffer.allocate(Long.BYTES).putLong(cell.getTimestamp()).array());
            digest.update(new byte[] {cell.getType().getCode()});
            digest.update(CellUtil.cloneValue(cell));
            digest.update(CellUtil.cloneTags(cell));
          }
        }
      }
    }
    return ByteKey.copyOf(digest.digest());
  }

  private static Connection failBeforeFirstStagingWrite(Connection delegate) {
    AtomicBoolean failed = new AtomicBoolean();
    return wrapConnection(delegate, (table, method, args) -> {
      if (method.getName().equals("mutateRow") && failed.compareAndSet(false, true)) {
        delegate.close();
        throw new IOException("simulated connection failure after durable table creation");
      }
      return invoke(table, method, args);
    });
  }

  private static Connection loseAckAfterFirstRealWrite(Connection delegate, AtomicBoolean lost) {
    return wrapConnection(delegate, (table, method, args) -> {
      Object result = invoke(table, method, args);
      if (method.getName().equals("mutateRow") && lost.compareAndSet(false, true)) {
        throw new IOException("simulated lost acknowledgement after the real HBase write");
      }
      return result;
    });
  }

  @FunctionalInterface
  private interface TableCall {
    Object call(Table table, java.lang.reflect.Method method, Object[] args) throws Throwable;
  }

  private static Connection wrapConnection(Connection delegate, TableCall tableCall) {
    return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
        new Class<?>[] {Connection.class}, (proxy, method, args) -> {
          Object value = invoke(delegate, method, args);
          if (!method.getName().equals("getTable") || !(value instanceof Table table)) return value;
          return Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
              (tableProxy, tableMethod, tableArgs) -> tableCall.call(table, tableMethod, tableArgs));
        });
  }

  private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args)
      throws Throwable {
    try { return method.invoke(target, args); }
    catch (InvocationTargetException failure) { throw failure.getCause(); }
  }

  private static AsyncConnection async(Configuration configuration, User user) throws Exception {
    return ConnectionFactory.createAsyncConnection(configuration, user)
        .get(60, TimeUnit.SECONDS);
  }

  private record BackupFormatStores(HBaseCommitControlStore control,
      HBaseSystemRecordStore records) {}

  private record BackupScenarioContext(Configuration configuration, User administrator,
      InitializationConfiguration initialization, HistoryLayout layout, Connection connection,
      Admin admin, HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      M3TableGroupPlan sourcePlan, HBaseCommitControlStore control, BackupCut cut) {}

  private record BackupCut(UUID operationId, long generation, SeededSource seededSource,
      long establishmentNanos) {}

  private record ExportedBackup(BackupManifest manifest, Path operationDirectory,
      List<TableName> sourceTables, ByteKey sourceDigest, long snapshotExportNanos,
      HBaseBackupCutReader.PersistedCut persistedCut) {}

  private record ResumeMeasurements(long connectionFailureInjectionNanos,
      long sameOperationResumeNanos, long readOnlyVerifyNanos,
      long connectionFailureToOwnerTakeoverNanos,
      long restoredFinalizedRevision) {}

  private record ExportAndRestoreResult(ExportedBackup backup, ResumeMeasurements resume) {}

  private record SeededSource(LeaseState leaseState, List<InvocationBinding> invocations) {
    private SeededSource {
      invocations = List.copyOf(invocations);
    }
  }

  private static HBaseCredentialAuthenticator localAclSuperuserAuthenticator(
      String expectedPrincipal) {
    return new HBaseCredentialAuthenticator() {
      @Override
      public void validateConfiguration(Configuration configuration) {
        if (!"simple".equals(configuration.get("hbase.security.authentication", "simple"))
            || !"simple".equals(configuration.get("hadoop.security.authentication", "simple"))
            || !configuration.getBoolean("hbase.security.authorization", false)
            || !configuration.getStringCollection("hbase.superuser").contains(expectedPrincipal)
            || !"org.apache.hadoop.hbase.client.ZKConnectionRegistry".equals(
                configuration.get("hbase.client.registry.impl", ""))
            || !Arrays.stream(configuration.get("hbase.zookeeper.quorum", "").split(",", -1))
                .allMatch(endpoint -> endpoint.equals("127.0.0.1")
                    || endpoint.equals("localhost") || endpoint.equals("::1"))) {
          throw new IllegalArgumentException(
              "integration identity requires loopback SIMPLE HBase with ACL authorization");
        }
      }

      @Override
      public HBaseUserContext authenticate(BackendCredentials credentials,
          AuthenticationScope ignored) throws Exception {
        char[] secret = credentials.copySecret(0);
        Arrays.fill(secret, '\0');
        UserGroupInformation current = UserGroupInformation.getCurrentUser();
        if (!expectedPrincipal.equals(current.getShortUserName())
            || !expectedPrincipal.equals(credentials.principal())) {
          throw new IOException("integration identity must be the local ACL superuser");
        }
        User user = User.create(current);
        AtomicBoolean closed = new AtomicBoolean();
        return new HBaseUserContext() {
          @Override
          public User user() {
            if (closed.get()) throw new IllegalStateException("backend user context is closed");
            return user;
          }

          @Override
          public void close() {
            closed.set(true);
          }
        };
      }
    };
  }

  private static <T> T await(CompletableFuture<T> future) throws Exception {
    return future.get(OPERATION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
  }
}
