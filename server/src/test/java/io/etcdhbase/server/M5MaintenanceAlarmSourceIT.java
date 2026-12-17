package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.InitializationConfiguration;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.InvocationId;
import io.etcdhbase.core.commit.MaterializationStore;
import io.etcdhbase.core.commit.PreparedCandidate;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.TransactionId;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.membership.MaintenanceAlarm;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.storage.StorageMetadata;
import io.etcdhbase.core.storage.StoredRecord;
import io.etcdhbase.hbase.codec.RevisionTimestamp;
import io.etcdhbase.hbase.codec.RowFenceMessages;
import io.etcdhbase.hbase.codec.StorageMessages;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.HBaseMaintenanceAlarmStore;
import io.etcdhbase.hbase.storage.HBaseMaterializationStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.hbase.storage.M3TestEnvironment;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import io.etcdhbase.server.commit.TableGroupStores;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.quotas.QuotaSettingsFactory;
import org.apache.hadoop.hbase.quotas.SpaceQuotaSnapshotView;
import org.apache.hadoop.hbase.quotas.SpaceViolationPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Verifies the real table-group corruption source and its adjacent fail-closed cases. */
@Timeout(600)
class M5MaintenanceAlarmSourceIT {
  private static final Duration REQUEST_TIMEOUT = Duration.ofMinutes(3);
  private static final SnapshotPinConfiguration PIN_CONFIGURATION =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));
  private static final byte[] METADATA = {'m'};
  private static final byte[] CURRENT_FENCE = {'f'};

  @Test
  void persistsOnlyConfirmedMaterializationCorruption() throws Exception {
    try (M3TestEnvironment fixture = M3TestEnvironment.start(StorageTableBinding.Layout.NATIVE)) {
      AsyncConnection connection = connection(fixture);
      var admin = connection.getAdmin();
      enableMaintenanceAlarms(fixture, admin);
      limitNativeVersions(fixture, admin, 2);

      assertWrongOwnerDoesNotAlarm(fixture, admin);
      TableGroupStores stores = openStores(fixture);
      assertDeniedIdentityDoesNotAlarm(fixture);
      assertUnavailableTableDoesNotAlarm(fixture, admin, stores);
      assertVersionLimitDoesNotAlarm(fixture, stores);
      assertRetiredFenceDoesNotAlarm(fixture, connection, stores);
      assertAlarmWriteFailurePreservesCorruption(fixture, connection, admin, stores);
      assertConfirmedCorruptionIsPersisted(fixture, connection, stores);
    }
  }

  private static void assertWrongOwnerDoesNotAlarm(M3TestEnvironment fixture, AsyncAdmin admin)
      throws Exception {
    TableDescriptor validPrimaryDescriptor = await(admin.getDescriptor(fixture.primary().table()));
    TableDescriptor wrongOwnerDescriptor = TableDescriptorBuilder
        .newBuilder(validPrimaryDescriptor)
        .setValue("etcdhbase.m0.plan-fingerprint", "0".repeat(64))
        .build();
    await(admin.modifyTable(wrongOwnerDescriptor));
    try {
      CompletionException startupFailure = assertThrows(CompletionException.class,
          () -> openStores(fixture));
      BackendFailure classified = assertInstanceOf(BackendFailure.class, startupFailure.getCause());
      assertInstanceOf(IllegalArgumentException.class, classified.getCause());
    } finally {
      await(admin.modifyTable(validPrimaryDescriptor));
    }
    assertNoAlarms(fixture);
  }

  private static void assertDeniedIdentityDoesNotAlarm(M3TestEnvironment fixture) throws Exception {
    String deniedTableGroupId = fixture.system().tableGroupId() + "-denied";
    var deniedIdentity = new AuthorizedBackendIdentity("fixture-provider", "fixture-subject",
        "fixture-context", new AuthenticationScope(deniedTableGroupId,
            fixture.identity().scope().connectionProfileId()), Set.of(deniedTableGroupId), 0);
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      CompletionException permissionFailure = assertThrows(CompletionException.class,
          () -> HBaseMaterializationStore.openForTableGroup(fixture.factory(), deniedIdentity,
              fixture.system(), fixture.primary(), fixture.current(), scope).join());
      BackendFailure classified = assertInstanceOf(BackendFailure.class,
          permissionFailure.getCause());
      assertEquals(BackendFailure.Category.PERMISSION, classified.category());
    }
    assertNoAlarms(fixture);
  }

  private static void assertUnavailableTableDoesNotAlarm(M3TestEnvironment fixture, AsyncAdmin admin,
      TableGroupStores stores) throws Exception {
    PreparedCandidate unavailableCandidate = liveCandidate(
        ByteKey.copyOf(new byte[] {0x21}), 0, 1, 2, 2, 1, new byte[] {1});
    await(admin.disableTable(fixture.primary().table()));
    try {
      CompletionException rpcFailure = preflightFailure(stores, unavailableCandidate);
      BackendFailure classified = assertInstanceOf(BackendFailure.class, rpcFailure.getCause());
      assertEquals(BackendFailure.Category.UNAVAILABLE, classified.category());
    } finally {
      await(admin.enableTable(fixture.primary().table()));
    }
    assertNoAlarms(fixture);
  }

  private static void assertVersionLimitDoesNotAlarm(M3TestEnvironment fixture,
      TableGroupStores stores) throws Exception {
    ByteKey capacityKey = ByteKey.copyOf(new byte[] {0x22});
    assertEquals(MaterializationStore.ApplyResult.APPLIED,
        apply(stores, liveCandidate(capacityKey, 0, 1, 2, 2, 1, new byte[] {1})));
    assertEquals(MaterializationStore.ApplyResult.APPLIED,
        apply(stores, liveCandidate(capacityKey, 1, 2, 3, 2, 2, new byte[] {2})));
    CompletionException capacityFailure = preflightFailure(stores,
        liveCandidate(capacityKey, 2, 3, 4, 2, 3, new byte[] {3}));
    BackendFailure capacity = assertInstanceOf(BackendFailure.class, capacityFailure.getCause());
    assertEquals(BackendFailure.Category.RESOURCE_LIMIT, capacity.category());
    assertNoAlarms(fixture);
  }

  private static void assertRetiredFenceDoesNotAlarm(M3TestEnvironment fixture, AsyncConnection connection,
      TableGroupStores stores) throws Exception {
    ByteKey retiredKey = ByteKey.copyOf(new byte[] {0x25});
    PreparedCandidate retiredCandidate = liveCandidate(
        retiredKey, 0, 6, 7, 7, 1, new byte[] {6});
    RowFenceMessages.Fence retiredFence = new RowFenceMessages.Fence(
        RowFenceMessages.RowKind.NATIVE, RowFenceMessages.State.RETIRED, 1,
        retiredCandidate.transactionId(), 7, retiredCandidate.contentDigest(), 0, 1, 0);
    byte[] retiredRow = fixture.primary().codec().encode(retiredKey, 7);
    var retiredGuard = new Put(retiredRow).addColumn(fixture.primary().family(), CURRENT_FENCE,
        RevisionTimestamp.timestamp(7), RowFenceMessages.encode(retiredFence));
    await(connection.getTableBuilder(fixture.primary().table()).build().put(retiredGuard));
    CompletionException retiredFailure = preflightFailure(stores, retiredCandidate);
    assertInstanceOf(IllegalStateException.class, retiredFailure.getCause());
    assertNoAlarms(fixture);
  }

  private static void assertAlarmWriteFailurePreservesCorruption(M3TestEnvironment fixture,
      AsyncConnection connection, AsyncAdmin admin, TableGroupStores stores) throws Exception {
    ByteKey alarmWriteFailureKey = ByteKey.copyOf(new byte[] {0x23});
    long alarmWriteFailureRevision = 5;
    persistOrphanMetadata(connection, fixture, alarmWriteFailureKey, alarmWriteFailureRevision);
    await(admin.disableTable(fixture.system().table()));
    try {
      CompletionException alarmWriteFailure = preflightFailure(stores,
          liveCandidate(alarmWriteFailureKey, 0, alarmWriteFailureRevision - 1,
              alarmWriteFailureRevision, alarmWriteFailureRevision, 1, new byte[] {4}));
      IllegalArgumentException originalFailure = assertInstanceOf(IllegalArgumentException.class,
          alarmWriteFailure.getCause());
      assertTrue(originalFailure.getSuppressed().length > 0,
          "alarm persistence failure should remain secondary to the corruption failure");
    } finally {
      await(admin.enableTable(fixture.system().table()));
    }
    assertNoAlarms(fixture);
  }

  private static void assertConfirmedCorruptionIsPersisted(M3TestEnvironment fixture,
      AsyncConnection connection, TableGroupStores stores) throws Exception {
    ByteKey corruptKey = ByteKey.copyOf(new byte[] {0x24});
    long corruptRevision = 6;
    byte[] corruptRow = persistOrphanMetadata(connection, fixture, corruptKey, corruptRevision);

    CompletionException corruptionFailure = preflightFailure(stores,
        liveCandidate(corruptKey, 0, corruptRevision - 1, corruptRevision,
            corruptRevision, 1, new byte[] {5}));
    assertInstanceOf(IllegalArgumentException.class, corruptionFailure.getCause());

    MaintenanceAlarm corruptAlarm = readAlarm(fixture, MaintenanceAlarm.Type.CORRUPT)
        .orElseThrow();
    assertEquals("hbase.m2.row_integrity", corruptAlarm.evidenceSource());
    MessageDigest fingerprint = MessageDigest.getInstance("SHA-256");
    fingerprint.update("hbase.m2.row_integrity".getBytes(StandardCharsets.US_ASCII));
    fingerprint.update((byte) 0);
    fingerprint.update(corruptRow);
    assertArrayEquals(fingerprint.digest(),
        corruptAlarm.evidenceFingerprint().bytes());
    assertTrue(corruptAlarm.detectedAtEpochMillis() > 0);
    assertTrue(readAlarm(fixture, MaintenanceAlarm.Type.NOSPACE).isEmpty());
  }

  @Test
  void persistsCorruptForHistoryFenceRevisionMismatch() throws Exception {
    try (M3TestEnvironment fixture = M3TestEnvironment.start(StorageTableBinding.Layout.HISTORY)) {
      AsyncConnection connection = connection(fixture);
      var admin = connection.getAdmin();
      enableMaintenanceAlarms(fixture, admin);
      TableGroupStores stores = openStores(fixture);
      ByteKey key = ByteKey.copyOf(new byte[] {0x31});
      PreparedCandidate valid = liveCandidate(key, 0, 7, 8, 8, 1, new byte[] {1});
      assertEquals(MaterializationStore.ApplyResult.APPLIED, apply(stores, valid));

      byte[] validRow = fixture.primary().codec().encode(key, 8);
      byte[] corruptRow = fixture.primary().codec().encode(key, 9);
      var table = connection.getTableBuilder(fixture.primary().table()).build();
      var persisted = await(table.get(
          new Get(validRow).addFamily(fixture.primary().family())));
      assertTrue(!persisted.isEmpty());
      Put mismatched = new Put(corruptRow);
      for (Cell cell : persisted.rawCells()) {
        mismatched.addColumn(fixture.primary().family(), CellUtil.cloneQualifier(cell),
            cell.getTimestamp(), CellUtil.cloneValue(cell));
      }
      await(table.put(mismatched));

      PreparedCandidate next = liveCandidate(key, 1, 8, 9, 8, 2, new byte[] {2});
      try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
        CompletionException corruptionFailure = assertThrows(CompletionException.class,
            () -> stores.materialization().applySelected(decision(next), next, scope).join());
        assertInstanceOf(IllegalArgumentException.class, corruptionFailure.getCause());
      }

      MaintenanceAlarm corruptAlarm = readAlarm(fixture, MaintenanceAlarm.Type.CORRUPT)
          .orElseThrow();
      assertEquals("hbase.m2.row_integrity", corruptAlarm.evidenceSource());
      assertTrue(corruptAlarm.detectedAtEpochMillis() > 0);
      assertTrue(readAlarm(fixture, MaintenanceAlarm.Type.NOSPACE).isEmpty());
    }
  }

  @Test
  void persistsRealNoWritesQuotaAlarmAcrossRuntimeRestart() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startWithSpaceQuotas()) {
      var initialization = initialization(
          cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1));
      var source = TableGroupPlanFactory.create(initialization, "local", null);
      var plan = M3TableGroupPlan.from(source);
      var authentication = new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id());
      try (var initializer = new HBaseBackendIdentityProvider(source.identityProviderId(), authentication,
              cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
              (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
              1, 1, Duration.ofSeconds(30));
           var credentials = new BackendCredentials("m5-alarm-initializer", new char[0])) {
        var identity = initializer.authenticate(credentials, authentication)
            .toCompletableFuture().get(30, TimeUnit.SECONDS);
        var firstActivation = activation("9223372036854775808");
        M3TableGroupInitializer.initializeFresh(plan,
            "sha256:" + source.fingerprint(), identity, initializer,
            firstActivation.pinConfiguration());

        enableMaintenanceAlarms(cluster, plan);
        RuntimeConfiguration runtime = runtimeConfiguration(initialization);
        seedQuotaTable(runtime, firstActivation);
        M3TableGroupRuntimeIT.waitForLeaseExpiry(plan, initializer, identity);
        assertNoWritesQuotaRejectsMaterialization(cluster, plan, initializer, identity);

        MaintenanceAlarm beforeRestart = readAlarm(initializer, identity, plan,
            MaintenanceAlarm.Type.NOSPACE).orElseThrow();
        assertEquals("hbase.m2.materialization_write", beforeRestart.evidenceSource());
        assertTrue(beforeRestart.detectedAtEpochMillis() > 0);
        assertTrue(readAlarm(initializer, identity, plan, MaintenanceAlarm.Type.CORRUPT).isEmpty());

        assertQuotaAlarmSurvivesRestart(runtime, initializer, identity, plan, beforeRestart);
      }
    }
  }

  private static void enableMaintenanceAlarms(TemporaryHBaseClusterProcess cluster,
      M3TableGroupPlan plan) throws Exception {
    try (AsyncConnection connection = await(
        ConnectionFactory.createAsyncConnection(cluster.clientConfiguration()))) {
      enableMaintenanceAlarms(connection.getAdmin(), plan.system());
    }
  }

  private static void seedQuotaTable(RuntimeConfiguration runtime,
      M3RuntimeConfiguration firstActivation) throws Exception {
    try (RuntimeServer server = RuntimeServer.startM3(runtime, firstActivation)) {
      assertTrue(server.dataReady());
      put(server, "quota-seed", randomPayload(256 * 1024));
    }
  }

  private static void assertNoWritesQuotaRejectsMaterialization(TemporaryHBaseClusterProcess cluster,
      M3TableGroupPlan plan, HBaseBackendIdentityProvider initializer,
      AuthorizedBackendIdentity identity) throws Exception {
    try (AsyncConnection connection = await(
        ConnectionFactory.createAsyncConnection(cluster.clientConfiguration()))) {
      var admin = connection.getAdmin();
      await(admin.flush(plan.primary().table()));
      await(admin.setQuota(QuotaSettingsFactory.limitTableSpace(
          plan.primary().table(), 1, SpaceViolationPolicy.NO_WRITES)));
      SpaceQuotaSnapshotView snapshot = awaitNoWritesViolation(admin, plan.primary().table());
      assertEquals(1, snapshot.getLimit());
      assertTrue(snapshot.getUsage() > snapshot.getLimit(),
          "the Master snapshot should show stored data beyond the table quota");

      // Let the RegionServer policy refresher consume the Master's violation snapshot.
      Thread.sleep(TimeUnit.SECONDS.toMillis(5));

      TableGroupStores stores = openStores(initializer, identity, plan);
      ByteKey key = ByteKey.copyOf(new byte[] {0x42, 0x16});
      PreparedCandidate candidate = liveCandidate(key, 0, 1, 2, 2, 1, randomPayload(1024));
      CompletionException quotaFailure;
      try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
        await(stores.materialization().preflight(candidate, scope));
        quotaFailure = assertThrows(CompletionException.class,
            () -> stores.materialization().applySelected(decision(candidate), candidate, scope).join());
      }
      BackendFailure classified = assertInstanceOf(BackendFailure.class, quotaFailure.getCause());
      assertEquals(BackendFailure.Category.UNAVAILABLE, classified.category());
    }
  }

  private static void assertQuotaAlarmSurvivesRestart(RuntimeConfiguration runtime,
      HBaseBackendIdentityProvider initializer, AuthorizedBackendIdentity identity,
      M3TableGroupPlan plan, MaintenanceAlarm beforeRestart) throws Exception {
    try (RuntimeServer restarted = RuntimeServer.startM3(runtime, activation("2"))) {
      assertTrue(restarted.dataReady());
      assertEquals(beforeRestart, readAlarm(initializer, identity, plan,
          MaintenanceAlarm.Type.NOSPACE).orElseThrow());
    }
  }

  private static TableGroupStores openStores(M3TestEnvironment fixture) throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      return TableGroupStores.open(fixture.factory(), fixture.identity(), fixture.system(),
          fixture.primary(), fixture.current(), PIN_CONFIGURATION, scope).join();
    }
  }

  private static void enableMaintenanceAlarms(M3TestEnvironment fixture,
      org.apache.hadoop.hbase.client.AsyncAdmin admin) throws Exception {
    TableDescriptor descriptor = await(admin.getDescriptor(fixture.system().table()));
    await(admin.modifyTable(fixture.system().withMaintenanceAlarmCapability(descriptor)));
  }

  private static void enableMaintenanceAlarms(
      org.apache.hadoop.hbase.client.AsyncAdmin admin, SystemTableBinding system) throws Exception {
    TableDescriptor descriptor = await(admin.getDescriptor(system.table()));
    await(admin.modifyTable(system.withMaintenanceAlarmCapability(descriptor)));
  }

  private static void limitNativeVersions(M3TestEnvironment fixture,
      org.apache.hadoop.hbase.client.AsyncAdmin admin, int maximumVersions) throws Exception {
    TableDescriptor descriptor = await(admin.getDescriptor(fixture.primary().table()));
    var family = ColumnFamilyDescriptorBuilder.newBuilder(
        descriptor.getColumnFamily(fixture.primary().family()))
        .setMaxVersions(maximumVersions)
        .build();
    await(admin.modifyTable(TableDescriptorBuilder.newBuilder(descriptor)
        .modifyColumnFamily(family).build()));
  }

  private static byte[] persistOrphanMetadata(AsyncConnection connection,
      M3TestEnvironment fixture, ByteKey key, long revision) throws Exception {
    byte[] row = fixture.primary().codec().encode(key, revision);
    StoredRecord orphanMetadata = StoredRecord.metadataOnly(key,
        new StorageMetadata(revision, revision, 1, 0, StorageMetadata.State.TOMBSTONE, 0));
    var put = new Put(row).addColumn(fixture.primary().family(), METADATA,
        RevisionTimestamp.timestamp(revision), StorageMessages.metadata(orphanMetadata.metadata()));
    await(connection.getTableBuilder(fixture.primary().table()).build().put(put));
    return row;
  }

  private static AsyncConnection connection(M3TestEnvironment fixture) throws Exception {
    return await(fixture.factory().connectionFor(fixture.identity()).toCompletableFuture());
  }

  private static CompletionException preflightFailure(TableGroupStores stores,
      PreparedCandidate candidate) {
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      return assertThrows(CompletionException.class,
          () -> stores.materialization().preflight(candidate, scope).join());
    }
  }

  private static MaterializationStore.ApplyResult apply(TableGroupStores stores,
      PreparedCandidate candidate) throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      await(stores.materialization().preflight(candidate, scope));
      return await(stores.materialization().applySelected(decision(candidate), candidate, scope));
    }
  }

  private static PreparedCandidate liveCandidate(ByteKey key, long baseSequence,
      long baseRevision, long revision, long createRevision, long version, byte[] value) {
    var record = StoredRecord.live(key,
        new StorageMetadata(createRevision, revision, version, 0,
            StorageMetadata.State.LIVE, value.length), value);
    return new PreparedCandidate(TransactionId.create(), 1, baseSequence, baseRevision, record);
  }

  private static CommitDecision decision(PreparedCandidate candidate) {
    TransactionId transactionId = candidate.transactionId();
    byte[] root = ByteBuffer.allocate(17).put(transactionId.bytes()).put((byte) 3).array();
    return new CommitDecision(transactionId, InvocationId.create(), candidate.baseSequence() + 1,
        candidate.baseRevision(), candidate.record().metadata().modificationRevision(),
        ByteKey.copyOf(root), candidate.contentDigest(), true);
  }

  private static Optional<MaintenanceAlarm> readAlarm(M3TestEnvironment fixture,
      MaintenanceAlarm.Type type) throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      var records = await(HBaseSystemRecordStore.open(
          fixture.factory(), fixture.identity(), fixture.system(), scope));
      return await(new HBaseMaintenanceAlarmStore(records).read(type, scope));
    }
  }

  private static Optional<MaintenanceAlarm> readAlarm(HBaseBackendIdentityProvider factory,
      AuthorizedBackendIdentity identity, M3TableGroupPlan plan, MaintenanceAlarm.Type type)
      throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      var records = await(HBaseSystemRecordStore.open(factory, identity, plan.system(), scope));
      return await(new HBaseMaintenanceAlarmStore(records).read(type, scope));
    }
  }

  private static TableGroupStores openStores(HBaseBackendIdentityProvider factory,
      AuthorizedBackendIdentity identity, M3TableGroupPlan plan) throws Exception {
    try (RequestScope scope = RequestScope.withTimeout(REQUEST_TIMEOUT)) {
      return await(TableGroupStores.open(factory, identity, plan.system(), plan.primary(),
          plan.current(), PIN_CONFIGURATION, scope));
    }
  }

  private static SpaceQuotaSnapshotView awaitNoWritesViolation(
      org.apache.hadoop.hbase.client.AsyncAdmin admin, TableName table) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
    SpaceQuotaSnapshotView latest = null;
    while (System.nanoTime() - deadline < 0) {
      latest = admin.getCurrentSpaceQuotaSnapshot(table).get(15, TimeUnit.SECONDS);
      if (latest != null && latest.getQuotaStatus().isInViolation()
          && latest.getQuotaStatus().getPolicy().orElse(null) == SpaceViolationPolicy.NO_WRITES) {
        return latest;
      }
      Thread.sleep(250);
    }
    throw new AssertionError("Master did not report the NO_WRITES quota violation: " + latest);
  }

  private static InitializationConfiguration initialization(int port) throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "j05", "native-cell-versions.json")));
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("namespace", "m5_alarm_" + UUID.randomUUID().toString().replace("-", ""))
        .put("quorum", "127.0.0.1").put("client_port", port);
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    return new InitializationConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  private static RuntimeConfiguration runtimeConfiguration(InitializationConfiguration initial) {
    return new RuntimeConfiguration(initial.schemaVersion(),
        List.of(new RuntimeConfiguration.Listener("m5-alarm", "127.0.0.1", 0, "local")),
        initial.hbaseProfiles(), initial.saltProfiles(), initial.tableGroups(),
        new RuntimeConfiguration.ResourceBudgets(65_536, 2, 30_000,
            4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS));
  }

  private static M3RuntimeConfiguration activation(String memberId) {
    return new M3RuntimeConfiguration(memberId, 3_000, 300, 60_000, 30_000,
        512L << 20, 1_572_864, 2, 16, 60_000);
  }

  private static Rpc.PutResponse put(RuntimeServer server, String key, byte[] value) throws Exception {
    var channel = NettyChannelBuilder.forAddress("127.0.0.1",
        server.boundListeners().getFirst().port()).usePlaintext().build();
    try {
      return KVGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS).put(
          Rpc.PutRequest.newBuilder().setKey(ByteString.copyFromUtf8(key))
              .setValue(ByteString.copyFrom(value)).build());
    } finally {
      channel.shutdownNow();
      assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  private static byte[] randomPayload(int length) {
    byte[] value = new byte[length];
    new Random(0x4d35414cL + length).nextBytes(value);
    return value;
  }

  private static void assertNoAlarms(M3TestEnvironment fixture) throws Exception {
    assertTrue(readAlarm(fixture, MaintenanceAlarm.Type.CORRUPT).isEmpty());
    assertTrue(readAlarm(fixture, MaintenanceAlarm.Type.NOSPACE).isEmpty());
  }

  private static <T> T await(CompletableFuture<T> future) throws Exception {
    return future.get(60, TimeUnit.SECONDS);
  }
}
