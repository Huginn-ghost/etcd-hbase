package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
  private LeaseState expectedLeaseState;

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
        expectedLeaseState = LeaseState.grant(new LeaseIdentity(735, 9), 86_400,
            Math.addExact(System.currentTimeMillis(), TimeUnit.DAYS.toMillis(2)), 1);
        BackupCut backupCut = establishBackupCut(admin, provider, identity, sourcePlan,
            expectedLeaseState);
        exportAndRestore(connection, admin, administrator, configuration, initialization,
            provider, identity, sourcePlan, backupCut, layout, expectedLeaseState);
      }
    }
  }

  private static BackupCut establishBackupCut(Admin admin,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      M3TableGroupPlan sourcePlan, LeaseState expectedLeaseState) throws Exception {
    UUID backupOperation = UUID.randomUUID();
    long generation;
    try (RequestScope scope = RequestScope.withTimeout(OPERATION_TIMEOUT)) {
      BackupFormatStores backupStores = enableBackupFormat(admin, provider, identity,
          sourcePlan, scope);
      HBaseMaterializationStore materialization = await(HBaseMaterializationStore.open(provider,
          identity, sourcePlan.primary(), sourcePlan.current(), scope));
      seedSelectedSource(backupStores.control(), backupStores.records(), materialization,
          sourcePlan, expectedLeaseState, scope);
      var status = await(new BackupConsistentCutCoordinator(
          new BackupMaintenanceOperationStore(backupStores.control()),
          (request, closureScope) -> materialization.verifyBackupPhysicalClosure(closureScope))
          .establish(backupOperation, scope));
      assertEquals(BackupMaintenanceFence.Phase.CUT_ESTABLISHED, status.phase());
      generation = status.generation();
    }
    return new BackupCut(backupOperation, generation);
  }

  private void exportAndRestore(Connection connection, Admin admin, User administrator,
      Configuration configuration, InitializationConfiguration initialization,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      M3TableGroupPlan sourcePlan, BackupCut backupCut, HistoryLayout layout,
      LeaseState expectedLeaseState) throws Exception {
    String physicalClusterId = admin.getClusterMetrics().getClusterId();
    assertNotNull(physicalClusterId);
    BackupManifest planned = backupPlan(admin, sourcePlan, physicalClusterId,
        backupCut.operationId(), backupCut.generation());
    Path operationDirectory = directory.resolve("j57.3-operation-" + layout.name());
    Files.createDirectories(operationDirectory);
    Path manifestPath = operationDirectory.resolve("manifest.json");
    HBaseBackupCutReader cutReader = new HBaseBackupCutReader();
    HBaseBackupCutReader.PersistedCut exportCut = cutReader.read(connection, sourcePlan.system(),
        backupCut.operationId(), backupCut.generation());
    BackupSnapshotExportRun exportRun = BackupSnapshotExportRun.start(planned, connection,
        administrator, configuration, sourcePlan, operationDirectory, manifestPath);
    // Advance only liveness after the source proof version has been captured.
    advanceOwnerHeartbeat(provider, identity, sourcePlan.system());
    exportRun.run();
    BackupManifest complete = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(manifestPath);
    assertEquals(Completion.COMPLETE, complete.completion());
    assertSystemArtifactContainsInvocation(complete, operationDirectory, sourcePlan);
    assertEquals(2, complete.snapshotProof().proofVersion());
    assertTrue(complete.snapshotProof().ownerEpoch() > 0);
    assertTrue(complete.snapshotProof().stateVersion() > 0);

    HBaseBackupCutReader.PersistedCut persistedCut = cutReader.read(connection,
        sourcePlan.system(), backupCut.operationId(), backupCut.generation());
    assertEquals(complete.snapshotProof().ownerEpoch(), persistedCut.ownerEpoch());
    assertEquals(exportCut.stateVersion(), complete.snapshotProof().stateVersion());
    assertNotEquals(complete.snapshotProof().stateVersion(), persistedCut.stateVersion());
    assertTrue(exportCut.hasSameStableIdentity(persistedCut));
    List<TableName> sourceTables = sourcePlan.source().tables().stream()
        .map(table -> TableName.valueOf(sourcePlan.source().namespace(), table.tableName()))
        .toList();
    ByteKey sourceBefore = digestTables(connection, sourceTables);

    verifyCrashResume(connection, configuration, administrator, initialization, operationDirectory,
        complete, sourceTables, admin, layout, sourcePlan, provider, identity, expectedLeaseState);
    verifyUnknownAckRecovery(connection, configuration, administrator, initialization,
        operationDirectory, complete, sourceTables, admin, layout, sourcePlan, provider, identity,
        expectedLeaseState);
    verifyCorruptAndMissingArtifactsFailBeforeDdl(connection, administrator, initialization,
        operationDirectory, admin, layout);
    verifyLegacyAndUnsupportedBackupsFailBeforeDdl(connection, administrator, initialization,
        operationDirectory, admin, layout);
    verifySameNameConflictIsPreserved(connection, initialization, operationDirectory, admin,
        complete, layout);
    verifyAclDenial(configuration, initialization, operationDirectory, sourceTables, admin, layout);

    assertEquals(sourceBefore, digestTables(connection, sourceTables),
        "snapshot export and isolated restore must not mutate source tables");
    assertEquals(persistedCut, new HBaseBackupCutReader().read(connection,
        sourcePlan.system(), backupCut.operationId(), backupCut.generation()));
  }

  private static void verifyCrashResume(Connection connection, Configuration configuration,
      User administrator, InitializationConfiguration initialization, Path operationDirectory,
      BackupManifest complete, List<TableName> sourceTables, Admin admin, HistoryLayout layout,
      M3TableGroupPlan sourcePlan, HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, LeaseState expectedLeaseState) throws Exception {
    UUID operation = UUID.randomUUID();
    assertNoOperationTables(admin, operation);
    try (Connection crashBase = ConnectionFactory.createConnection(configuration, administrator);
         AsyncConnection crashAsync = async(configuration, administrator)) {
      Connection crashAtDurableCreate = failBeforeFirstStagingWrite(crashBase);
      assertThrows(IOException.class, () -> BackupRestoreImporter.restore(crashAtDurableCreate,
          crashAsync, initialization, "local", layout, "target-salt", TRUST_DOMAIN,
          operationDirectory, operation, OPERATION_TIMEOUT));
    }
    try (AsyncConnection async = async(configuration, administrator)) {
      RestoreResult resumed = BackupRestoreImporter.restore(connection, async, initialization,
          "local", layout, "target-salt", TRUST_DOMAIN, operationDirectory, operation,
          OPERATION_TIMEOUT);
      assertVerifiedRestore(resumed, complete, sourceTables, admin, layout);
      assertRestoredLeaseState(resumed, initialization, sourcePlan, provider, identity,
          expectedLeaseState);
    }
  }

  private static void verifyUnknownAckRecovery(Connection connection, Configuration configuration,
      User administrator, InitializationConfiguration initialization, Path operationDirectory,
      BackupManifest complete, List<TableName> sourceTables, Admin admin, HistoryLayout layout,
      M3TableGroupPlan sourcePlan, HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, LeaseState expectedLeaseState) throws Exception {
    UUID operation = UUID.randomUUID();
    assertNoOperationTables(admin, operation);
    AtomicBoolean ackLost = new AtomicBoolean();
    try (Connection ackBase = ConnectionFactory.createConnection(configuration, administrator);
         AsyncConnection async = async(configuration, administrator)) {
      Connection afterWriteLostAck = loseAckAfterFirstRealWrite(ackBase, ackLost);
      RestoreResult restored = BackupRestoreImporter.restore(afterWriteLostAck, async,
          initialization, "local", layout, "target-salt", TRUST_DOMAIN, operationDirectory,
          operation, OPERATION_TIMEOUT);
      assertTrue(ackLost.get(), "the fault was injected after a successful real HBase mutation");
      assertVerifiedRestore(restored, complete, sourceTables, admin, layout);
      assertRestoredLeaseState(restored, initialization, sourcePlan, provider, identity,
          expectedLeaseState);
    }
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

  private static void seedSelectedSource(HBaseCommitControlStore control,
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
        new StorageMetadata(1, 2, 1, leaseState.identity().leaseId(),
            StorageMetadata.State.LIVE, value.length), value);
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
    cas(control, scope, current -> current.advanceCompactRevision(2));
    var binding = new io.etcdhbase.core.lease.LeaseBindingVersion(
        leaseState.identity(), key, true, 1, 1, 2);
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.LEASE_BINDING, binding.recordIdentity().encode(),
            io.etcdhbase.hbase.codec.LeaseBindingMessages.encode(binding), scope)));
    ByteKey leaseStateIdentity = LeaseRecordIdentity.stateVersion(
        leaseState.identity().leaseId(), leaseState.sequence());
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.LEASE_STATE, leaseStateIdentity,
            LeaseStateMessages.encode(leaseState), scope)));
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.LEASE_ENUMERATION,
            LeaseRecordIdentity.enumeration(leaseState.identity().leaseId()),
            new LeaseEnumerationPointer(leaseState.sequence()).encode(), scope)));
    var expiryCandidate = new ExpiryCandidateIdentity(leaseState.deadlineEpochMillis(),
        leaseState.identity().leaseId(), leaseState.identity().incarnation(),
        leaseState.renewalGeneration());
    assertEquals(io.etcdhbase.core.commit.SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(SystemRecordType.EXPIRY_CANDIDATE, expiryCandidate.encode(),
            new ExpiryCandidateRecord(leaseState.sequence()).encode(), scope)));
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
      var binding = new io.etcdhbase.core.lease.LeaseBindingVersion(expected.identity(),
          ByteKey.copyOf("j57-source-key".getBytes(StandardCharsets.UTF_8)), true, 1, 1, 2);
      assertEquals(binding, io.etcdhbase.hbase.codec.LeaseBindingMessages.decode(await(records.read(
          SystemRecordType.LEASE_BINDING, binding.recordIdentity().encode(), scope)).orElseThrow()));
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
      assertEquals(new ExpiryCandidateRecord(expected.sequence()),
          ExpiryCandidateRecord.decode(await(records.read(SystemRecordType.EXPIRY_CANDIDATE,
              candidate.encode(), scope)).orElseThrow()));
    }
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
    assertSystemDomain(restored, SystemRecordType.INVOCATION, 0, 0);
    assertSystemDomain(restored, SystemRecordType.RESULT, 0, 0);
    assertSystemDomain(restored, SystemRecordType.CONTROL, 0, 0);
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
      Path backupDirectory, M3TableGroupPlan sourcePlan) throws Exception {
    var systemArtifact = manifest.snapshotProof().tables().stream()
        .filter(table -> table.tableId().equals("system"))
        .findFirst().orElseThrow();
    String artifactFile = java.util.HexFormat.of().formatHex(
        MessageDigest.getInstance("SHA-256").digest(
            systemArtifact.tableArtifactId().getBytes(StandardCharsets.UTF_8))) + ".j57";
    AtomicInteger invocations = new AtomicInteger();
    SnapshotRecordArtifactRestorer.streamTable(manifest, systemArtifact,
        backupDirectory.resolve("artifacts").resolve(artifactFile), sourcePlan.system(),
        (row, cells) -> {
          if (sourcePlan.system().keyCodec().decode(row).type() == SystemRecordType.INVOCATION) {
            invocations.incrementAndGet();
          }
        });
    assertEquals(1, invocations.get(),
        "verified system artifact must contain the seeded invocation");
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
        throw new IOException("simulated process loss after durable table creation");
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

  private record BackupCut(UUID operationId, long generation) {}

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
