package io.etcdhbase.admin.backup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.ClientProfile;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.CredentialSource;
import io.etcdhbase.admin.config.BootstrapOperatorConfiguration.Identity;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.commit.BackupMaintenanceFence;
import io.etcdhbase.core.commit.CommitDecision;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.InvocationBinding;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.scan.ScanScheduler;
import io.etcdhbase.grpc.RequestCompletionRecorder;
import io.etcdhbase.grpc.RequestScopeInterceptor;
import io.etcdhbase.hbase.api.HBaseCredentialAuthenticator;
import io.etcdhbase.hbase.api.HBaseUserContext;
import io.etcdhbase.hbase.backup.HBaseBackupCutReader;
import io.etcdhbase.hbase.backup.TemporaryExportHBaseClusterProcess;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.server.commit.LeaseBudgetProfile;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.commit.TableGroupStores;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.M3RuntimeConfigurationLoader;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Exercises the full J57.3 run against an isolated, ACL-enabled MiniDFS/HBase cluster. */
@Timeout(900)
public final class BackupSnapshotExportRunIT {
  private static final ObjectMapper JSON = JsonMapper.builder()
      .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .build();
  private static final SnapshotPinConfiguration PINS =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));
  private static final RuntimeConfiguration.ResourceBudgets RESOURCES =
      new RuntimeConfiguration.ResourceBudgets(65_536, 2, 30_000, 4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS);

  private static final long EXPIRING_LEASE = 57_501;
  private static final long LIVE_LEASE = 57_502;
  private static final ByteString EXPIRING_KEY = ByteString.copyFromUtf8("j57-restored-expiring");
  private static final ByteString SECOND_EXPIRING_KEY = ByteString.copyFromUtf8("j57-restored-expiring-2");
  private static final ByteString LIVE_KEY = ByteString.copyFromUtf8("j57-restored-live");

  /** Runs the actual export/import and target-runtime startup in an isolated Mini HBase. */
  public static void verifyRestoredLeaseClosure() throws Exception {
    String superuser = UserGroupInformation.getCurrentUser().getShortUserName();
    try (TemporaryExportHBaseClusterProcess cluster = TemporaryExportHBaseClusterProcess.start(superuser)) {
      verifyRestoredLeaseClosure(cluster, superuser);
    }
  }

  private static void verifyRestoredLeaseClosure(TemporaryExportHBaseClusterProcess cluster,
      String superuser) throws Exception {
    Configuration configuration = cluster.clientConfiguration();
    M3TableGroupPlan source = tablePlan(configuration);
    AuthenticationScope authentication = new AuthenticationScope(
        source.source().tableGroupId(), source.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(source.source().identityProviderId(),
            authentication, configuration, aclEnabledTestAuthenticator(superuser),
            (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(namespaces -> null),
            1, 1, Duration.ofSeconds(30));
         var credentials = new BackendCredentials(superuser, new char[0])) {
      var identity = provider.authenticate(credentials, authentication).toCompletableFuture()
          .get(30, TimeUnit.SECONDS);
      M3TableGroupInitializer.initializeFresh(source, "sha256:" + source.source().fingerprint(),
          identity, provider, PINS);
      verifyRestoredLeaseClosure(source, configuration, provider, identity, superuser);
    }
  }

  private static void verifyRestoredLeaseClosure(M3TableGroupPlan source,
      Configuration configuration, HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, String superuser) throws Exception {
    var activation = activation();
    var budgets = createRuntimeBudgets(source.source().tableGroupId(), activation);
    Path directory = Files.createTempDirectory(Path.of("target"), "j57-restored-lease-");
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30))) {
      var runtime = openRuntime(source, activation, provider, identity, budgets, scans);
      try {
        createLeaseBoundKeys(runtime);
        var before = readLeaseSnapshot(source, provider, identity, LIVE_LEASE);
        var expires = readLeaseSnapshot(source, provider, identity, EXPIRING_LEASE);
        var sourcePinRegistry = readPinRegistryIdentity(source, provider, identity);
        var cut = establishCut(source, provider, identity);
        var restored = exportAndImport(source, configuration, provider, identity, superuser,
            cut, directory);
        runtime.close();
        runtime.drained().get(60, TimeUnit.SECONDS);
        assertRestoredRuntime(restored, activation, provider, identity, before, sourcePinRegistry,
            Math.addExact(expires.deadlineEpochMillis(), 1));
      } finally {
        runtime.close();
        runtime.drained().get(60, TimeUnit.SECONDS);
      }
    } finally {
      deleteRecursively(directory);
    }
  }

  private static void createLeaseBoundKeys(M3TableGroupRuntime runtime) throws Exception {
    try (var rpc = LocalKvRpc.start(runtime.kvService(), runtime.leaseService())) {
      assertEquals(EXPIRING_LEASE, rpc.grant(EXPIRING_LEASE, 300).getID());
      assertEquals(LIVE_LEASE, rpc.grant(LIVE_LEASE, 3_600).getID());
      rpc.put(Rpc.PutRequest.newBuilder().setKey(EXPIRING_KEY)
          .setValue(ByteString.copyFromUtf8("expires")).setLease(EXPIRING_LEASE).build());
      rpc.put(Rpc.PutRequest.newBuilder().setKey(SECOND_EXPIRING_KEY)
          .setValue(ByteString.copyFromUtf8("also-expires")).setLease(EXPIRING_LEASE).build());
      rpc.put(Rpc.PutRequest.newBuilder().setKey(LIVE_KEY)
          .setValue(ByteString.copyFromUtf8("live")).setLease(LIVE_LEASE).build());
    }
  }

  private static io.etcdhbase.core.lease.LeaseState readLeaseSnapshot(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity, long leaseId)
      throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var stores = TableGroupStores.open(provider, identity, plan.system(), plan.primary(),
          plan.current(), PINS, scope).get(30, TimeUnit.SECONDS);
      long sequence = stores.control().read(scope).join().orElseThrow().state().finalizedSequence();
      var entry = stores.records().latestAtOrBefore(io.etcdhbase.core.commit.SystemRecordType.LEASE_STATE,
          io.etcdhbase.core.lease.LeaseRecordIdentity.routePrefix(leaseId), sequence, scope)
          .join().orElseThrow();
      return io.etcdhbase.hbase.codec.LeaseStateMessages.decode(entry.value());
    }
  }

  private record RestoredTarget(M3TableGroupPlan plan, long sourceRevision) {}

  private static io.etcdhbase.core.bytes.ByteKey readPinRegistryIdentity(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      return TableGroupStores.open(provider, identity, plan.system(), plan.primary(), plan.current(),
          PINS, scope).get(30, TimeUnit.SECONDS).pins().registryIdentity();
    }
  }

  private static RestoredTarget exportAndImport(M3TableGroupPlan source,
      Configuration configuration, HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, String superuser,
      BackupMaintenanceOperationStore.Status cut, Path directory) throws Exception {
    User user = User.create(UserGroupInformation.createRemoteUser(superuser));
    try (Connection connection = ConnectionFactory.createConnection(configuration, user);
         var async = ConnectionFactory.createAsyncConnection(configuration, user).get(60, TimeUnit.SECONDS);
         Admin admin = connection.getAdmin()) {
      var persisted = new HBaseBackupCutReader().read(connection, source.system(),
          cut.operationId(), cut.generation());
      var plan = incompletePlan(admin, source, cut, persisted);
      Path manifest = directory.resolve("manifest.json");
      run(plan, connection, user, configuration, source, directory, manifest);
      var complete = new BackupManifestFileReader(BackupManifestLimits.defaults()).read(manifest);
      Path configPath = directory.resolve("initialization.json");
      writeCommandInitialization(configuration, configPath, source);
      ObjectNode tree = (ObjectNode) JSON.readTree(Files.readAllBytes(configPath));
      ObjectNode salt = ((ObjectNode) tree.withArray("salt_profiles").get(0)).deepCopy();
      salt.put("id", "restore-target-salt");
      tree.withArray("salt_profiles").add(salt);
      var initialization = new InitializationConfigurationLoader().load(
          new ByteArrayInputStream(JSON.writeValueAsBytes(tree)));
      UUID restoreOperation = UUID.randomUUID();
      var restored = io.etcdhbase.admin.BackupRestoreImporter.restore(connection, async,
          initialization, source.source().tableGroupId(), source.source().historyLayout(),
          "restore-target-salt", complete.source().trustDomainId(), directory, restoreOperation,
          Duration.ofMinutes(3));
      var resumed = io.etcdhbase.admin.BackupRestoreImporter.restore(connection, async,
          initialization, source.source().tableGroupId(), source.source().historyLayout(),
          "restore-target-salt", complete.source().trustDomainId(), directory, restoreOperation,
          Duration.ofMinutes(3));
      assertEquals(restored.targetTables(), resumed.targetTables());
      assertEquals(restored.restoreRoot().digest(), resumed.restoreRoot().digest());
      var summaries = complete.tables().stream()
          .sorted(java.util.Comparator.comparing(BackupManifest.TableSummary::tableId)).toList();
      assertEquals(summaries.size(), restored.targetTables().size());
      var targetNames = new java.util.HashMap<String, String>();
      for (int i = 0; i < summaries.size(); i++) {
        targetNames.put(TableName.valueOf(summaries.get(i).physicalName()).getQualifierAsString(),
            restored.targetTables().get(i).getQualifierAsString());
      }
      ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
      group.put("salt_profile_id", "restore-target-salt");
      renameRestoredTable((ObjectNode) group.get("system_table"), targetNames);
      for (var candidate : group.withArray("history_candidates")) {
        for (var table : candidate.withArray("tables")) {
          renameRestoredTable((ObjectNode) table, targetNames);
        }
      }
      var targetInitialization = new InitializationConfigurationLoader().load(
          new ByteArrayInputStream(JSON.writeValueAsBytes(tree)));
      var target = M3TableGroupPlan.from(TableGroupPlanFactory.create(targetInitialization,
          source.source().tableGroupId(), source.source().historyLayout()));
      assertTrue(restored.targetTables().contains(target.system().table()));
      assertTrue(restored.targetTables().contains(target.primary().table()));
      assertTrue(target.current().isEmpty() || restored.targetTables().contains(target.current().orElseThrow().table()));
      return new RestoredTarget(target, complete.boundary().revisionR());
    }
  }

  private static void renameRestoredTable(ObjectNode table, Map<String, String> targetNames) {
    String replacement = targetNames.get(table.path("table_name").asText());
    if (replacement != null) table.put("table_name", replacement);
  }

  private static void assertRestoredRuntime(RestoredTarget restored, M3RuntimeConfiguration activation,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      io.etcdhbase.core.lease.LeaseState liveBefore,
      io.etcdhbase.core.bytes.ByteKey sourcePinRegistry, long recoveredTime) throws Exception {
    assertTrue(recoveredTime < liveBefore.deadlineEpochMillis(),
        "the control Lease must still be live at the recovered clock");
    var plan = restored.plan();
    var budgets = createRuntimeBudgets(plan.source().tableGroupId(), activation);
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30))) {
      M3TableGroupRuntime runtime;
      try (var startup = RequestScope.withTimeout(Duration.ofSeconds(120))) {
        runtime = M3TableGroupRuntime.openWithLeaseTimeSource(plan, activation, RESOURCES, provider,
            identity, budgets, scans, startup, ignored -> () ->
                new io.etcdhbase.core.lease.LeaseTimeObservation(recoveredTime, recoveredTime, true));
      }
      try {
        assertTrue(runtime.isReady());
        try (var rpc = LocalKvRpc.start(runtime.kvService(), runtime.leaseService())) {
          assertEquals(0, rpc.range(EXPIRING_KEY).getKvsCount());
          assertEquals(0, rpc.range(SECOND_EXPIRING_KEY).getKvsCount());
          assertEquals(1, rpc.range(LIVE_KEY).getKvsCount());
        }
        assertEquals(liveBefore.deadlineEpochMillis(),
            readLeaseSnapshot(plan, provider, identity, LIVE_LEASE).deadlineEpochMillis());
        assertFalse(sourcePinRegistry.equals(readPinRegistryIdentity(plan, provider, identity)),
            "the restored target must not reuse the source pin registry incarnation");
        assertRestoredDeleteEvent(plan, provider, identity, restored.sourceRevision() + 1);
      } finally {
        runtime.close();
        runtime.drained().get(60, TimeUnit.SECONDS);
      }
    }
  }

  private static void assertRestoredDeleteEvent(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity, long revision)
      throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var stores = TableGroupStores.open(provider, identity, plan.system(), plan.primary(),
          plan.current(), PINS, scope).get(30, TimeUnit.SECONDS);
      var state = stores.control().read(scope).join().orElseThrow().state();
      assertEquals(revision, state.publishedRevision(), "expiry must publish one atomic KV revision");
      var index = new io.etcdhbase.hbase.storage.HBaseEventRevisionIndexRepository(stores.records())
          .read(revision, scope).join().orElseThrow();
      var decision = stores.decisions().read(index.decision().sequence(), scope).join().orElseThrow();
      assertEquals(index.decision(), decision);
      var root = stores.manifestRepository().readRoot(decision.manifestRoot(), scope).join().orElseThrow();
      var eventDirectory = root.eventDirectory().orElseThrow();
      assertEquals(0, eventDirectory.level());
      var page = stores.manifestRepository().readEventPage(eventDirectory.identity(), scope).join().orElseThrow();
      assertEquals(2, page.events().size());
      var deletedKeys = new java.util.HashSet<io.etcdhbase.core.bytes.ByteKey>();
      for (var reference : page.events()) {
        var event = stores.manifestRepository().readEvent(reference.identity(), scope).join().orElseThrow();
        assertEquals(io.etcdhbase.core.commit.PreparedEvent.Kind.DELETE, event.kind());
        assertEquals(revision, event.current().metadata().modificationRevision());
        deletedKeys.add(event.current().key());
      }
      assertEquals(Set.of(io.etcdhbase.core.bytes.ByteKey.copyOf(EXPIRING_KEY.toByteArray()),
          io.etcdhbase.core.bytes.ByteKey.copyOf(SECOND_EXPIRING_KEY.toByteArray())), deletedKeys);
    }
  }

  @Test
  void completeRunWritesVerifiedArtifactsAndResumesTheSameCutAfterPartialFailure()
      throws Exception {
    String superuser = UserGroupInformation.getCurrentUser().getShortUserName();
    try (TemporaryExportHBaseClusterProcess cluster =
        TemporaryExportHBaseClusterProcess.start(superuser)) {
      runAgainstCluster(cluster, superuser);
    }
  }

  @Test
  void safeFailureDiagnosticOmitsExceptionMessages() {
    String diagnostic = safeFailureDiagnostic(4,
        new IllegalStateException("diagnostic-secret-marker"), 12);

    assertTrue(diagnostic.contains("IllegalStateException"));
    assertFalse(diagnostic.contains("diagnostic-secret-marker"));
    assertTrue(safeFailureDiagnostic(0, null, 0).isEmpty());
  }

  private static void runAgainstCluster(TemporaryExportHBaseClusterProcess cluster,
      String superuser) throws Exception {
    Configuration configuration = cluster.clientConfiguration();
    M3TableGroupPlan tablePlan = tablePlan(configuration);
    AuthenticationScope authentication = new AuthenticationScope(
        tablePlan.source().tableGroupId(), tablePlan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(
            tablePlan.source().identityProviderId(), authentication, configuration,
            aclEnabledTestAuthenticator(superuser),
            (connection, ignored) ->
                connection.getAdmin().listNamespaces().thenApply(namespaces -> null),
            1, 1, Duration.ofSeconds(30));
         var credentials = new BackendCredentials(superuser, new char[0])) {
      AuthorizedBackendIdentity identity = provider.authenticate(credentials, authentication)
          .toCompletableFuture().get(30, TimeUnit.SECONDS);
      M3TableGroupInitializer.initializeFresh(tablePlan,
          "sha256:" + tablePlan.source().fingerprint(), identity, provider, PINS);
      runWithOwner(tablePlan, configuration, provider, identity, superuser);
    }
  }

  private static HBaseCredentialAuthenticator aclEnabledTestAuthenticator(String superuser) {
    return new HBaseCredentialAuthenticator() {
      @Override
      public void validateConfiguration(Configuration configuration) {
        boolean localSimpleAuth = "simple".equals(
            configuration.get("hbase.security.authentication", "simple"))
            && "simple".equals(configuration.get("hadoop.security.authentication", "simple"));
        boolean aclAuthorization = configuration.getBoolean("hbase.security.authorization", false);
        boolean localZookeeper = "org.apache.hadoop.hbase.client.ZKConnectionRegistry".equals(
            configuration.get("hbase.client.registry.impl"))
            && "127.0.0.1".equals(configuration.get("hbase.zookeeper.quorum"));
        if (!localSimpleAuth || !aclAuthorization || !localZookeeper) {
          throw new IllegalArgumentException("backup IT requires its local ACL-enabled MiniCluster");
        }
      }

      @Override
      public HBaseUserContext authenticate(BackendCredentials credentials,
          AuthenticationScope scope) {
        if (!superuser.equals(credentials.principal())) {
          throw new IllegalArgumentException("backup IT accepts only the local MiniCluster superuser");
        }
        User user = User.create(UserGroupInformation.createRemoteUser(superuser));
        return new HBaseUserContext() {
          @Override public User user() { return user; }
          @Override public void close() {}
        };
      }
    };
  }

  private static void runWithOwner(M3TableGroupPlan tablePlan, Configuration configuration,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      String superuser) throws Exception {
    M3RuntimeConfiguration activation = activation();
    String tableGroup = tablePlan.source().tableGroupId();
    var budgets = createRuntimeBudgets(tableGroup, activation);
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30))) {
      M3TableGroupRuntime runtime = openRuntime(tablePlan, activation, provider, identity,
          budgets, scans);
      try {
        assertTrue(runtime.isReady());
        Rpc.PutResponse put = writeRealKey(runtime);
        assertEquals(2, put.getHeader().getRevision());
        BackupMaintenanceOperationStore.Status cut = establishCut(tablePlan, provider, identity);
        assertEquals(BackupMaintenanceFence.Phase.CUT_ESTABLISHED, cut.phase());
        runFailureResumeAndVerify(tablePlan, configuration, superuser, cut);
      } finally {
        runtime.close();
        runtime.drained().get(60, TimeUnit.SECONDS);
      }
    }
  }

  private static BudgetManager createRuntimeBudgets(
      String tableGroup, M3RuntimeConfiguration activation) {
    // Match the production single-group budget formula without admitting a second runtime group.
    var groupReserve = LeaseBudgetProfile.perGroupCapacity(activation.maxEtcdRequestBytes());
    var globalReserve = LeaseBudgetProfile.capacityForGroups(1, activation.maxEtcdRequestBytes());
    int requests = Math.addExact(
        Math.addExact(Math.multiplyExact(RESOURCES.maxConcurrentRequests(), 2), 1),
        globalReserve.requests());
    int operations = Math.addExact(
        Math.addExact(Math.multiplyExact(RESOURCES.maxConcurrentRequests(), 4), 2),
        globalReserve.operations());
    int scanners = Math.addExact(RESOURCES.maxScannersPerTable(), groupReserve.scanners());
    int cleanup = Math.addExact(operations, scanners);
    long memory = activation.memoryBytes();
    long scanQueueBytes = Math.min(memory, Math.multiplyExact((long) requests,
        Math.addExact(256L, Math.multiplyExact(3L, RESOURCES.maxRequestBytes()))));
    var limits = new BudgetManager.Limits(requests, requests, operations, scanners,
        cleanup, scanQueueBytes, memory);
    return new BudgetManager(limits, Map.of(tableGroup, limits), limits,
        globalReserve, Map.of(tableGroup, groupReserve));
  }

  private static M3TableGroupRuntime openRuntime(M3TableGroupPlan tablePlan,
      M3RuntimeConfiguration activation, HBaseBackendIdentityProvider provider,
      AuthorizedBackendIdentity identity, io.etcdhbase.core.scan.BudgetManager budgets,
      ScanScheduler scans) throws Exception {
    try (var startup = RequestScope.withTimeout(Duration.ofSeconds(120))) {
      return M3TableGroupRuntime.open(tablePlan, activation, RESOURCES, provider, identity,
          budgets, scans, startup);
    }
  }

  private static Rpc.PutResponse writeRealKey(M3TableGroupRuntime runtime) throws Exception {
    try (LocalKvRpc rpc = LocalKvRpc.start(runtime.kvService())) {
      return rpc.put(Rpc.PutRequest.newBuilder()
          .setKey(ByteString.copyFromUtf8("j57-backup-it-key"))
          .setValue(ByteString.copyFromUtf8("j57-backup-it-value"))
          .build());
    }
  }

  private static BackupMaintenanceOperationStore.Status establishCut(M3TableGroupPlan tablePlan,
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity) throws Exception {
    UUID operationId = UUID.randomUUID();
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(120))) {
      TableGroupStores stores = TableGroupStores.open(provider, identity, tablePlan.system(),
          tablePlan.primary(), tablePlan.current(), PINS, scope).get(60, TimeUnit.SECONDS);
      var state = stores.control().read(scope).get(30, TimeUnit.SECONDS).orElseThrow().state();
      assertTrue(state.supportsEventRevisionIndex(),
          "M3 runtime must enable event revision indexing before backup");
      assertTrue(state.eventRegistryNamespace().isPresent(),
          "M3 runtime must select the event registry under its owner fence");
      List<String> bindingMismatches = decisionBindingMismatches(stores, state.publishedSequence(), scope);
      assertTrue(bindingMismatches.isEmpty(),
          () -> "real durable decisions disagree with their invocation bindings: "
              + String.join("; ", bindingMismatches));
      EventHistoryPinManager eventPins = EventHistoryPinManager.openSelected(stores.records(),
          stores.control(), PINS, Clock.systemUTC(), scope).get(30, TimeUnit.SECONDS);
      return stores.backupConsistentCutCoordinator(java.util.Optional.of(eventPins))
          .establish(operationId, scope).get(100, TimeUnit.SECONDS);
    }
  }

  private static List<String> decisionBindingMismatches(TableGroupStores stores,
      long publishedSequence, RequestScope scope) throws Exception {
    List<String> mismatches = new ArrayList<>();
    for (long sequence = 1; sequence <= publishedSequence; sequence++) {
      var decision = stores.decisions().read(sequence, scope).get(30, TimeUnit.SECONDS);
      if (decision.isEmpty()) continue;
      CommitDecision durableDecision = decision.orElseThrow();
      var binding = stores.invocations().read(durableDecision.invocationId(), scope)
          .get(30, TimeUnit.SECONDS);
      if (binding.isEmpty()) continue;
      InvocationBinding durableBinding = binding.orElseThrow();
      if (matchesLiveBinding(durableDecision, durableBinding)) continue;
      mismatches.add(describeBindingMismatch(durableDecision, durableBinding));
    }
    return List.copyOf(mismatches);
  }

  private static boolean matchesLiveBinding(CommitDecision decision, InvocationBinding binding) {
    return binding.invocationId().equals(decision.invocationId())
        && binding.transactionId().equals(decision.transactionId())
        && binding.manifestRoot().filter(decision.manifestRoot()::equals).isPresent()
        && (binding.state() == InvocationBinding.State.SEALED
            || binding.state() == InvocationBinding.State.SELECTED
            || binding.state() == InvocationBinding.State.WINDOW_CLOSED);
  }

  private static String describeBindingMismatch(CommitDecision decision, InvocationBinding binding) {
    return "sequence=" + decision.sequence()
        + ", revision=" + decision.revision()
        + ", invocation=" + decision.invocationId()
        + ", transactionMatches=" + binding.transactionId().equals(decision.transactionId())
        + ", rootMatches=" + binding.manifestRoot().filter(decision.manifestRoot()::equals).isPresent()
        + ", bindingState=" + binding.state()
        + ", bindingBase=" + binding.baseSequence() + "/" + binding.baseRevision();
  }

  private static void runFailureResumeAndVerify(M3TableGroupPlan tablePlan,
      Configuration configuration, String superuser,
      BackupMaintenanceOperationStore.Status cut) throws Exception {
    User adminUser = User.create(UserGroupInformation.createRemoteUser(superuser));
    try (Connection connection = ConnectionFactory.createConnection(configuration, adminUser);
         Admin admin = connection.getAdmin()) {
      HBaseBackupCutReader.PersistedCut persistedCut = new HBaseBackupCutReader().read(
          connection, tablePlan.system(), cut.operationId(), cut.generation());
      BackupManifest plan = incompletePlan(admin, tablePlan, cut, persistedCut);
      BackupPlanCommand.validatePlan(plan);
      Path outputRoot = Files.createTempDirectory(Path.of("target"), "j57-full-backup-");
      try {
        exerciseOperation(connection, admin, adminUser, configuration, tablePlan, persistedCut,
            outputRoot, plan);
      } finally {
        deleteRecursively(outputRoot);
      }
    }
  }

  private static void exerciseOperation(Connection connection, Admin admin, User adminUser,
      Configuration configuration, M3TableGroupPlan tablePlan,
      HBaseBackupCutReader.PersistedCut cut, Path outputRoot, BackupManifest plan)
      throws Exception {
    Path operationDirectory = outputRoot.resolve(operationDirectoryName(plan));
    Path manifestPath = operationDirectory.resolve("manifest.json");
    Path planPath = outputRoot.resolve("plan.json");
    Path initializationPath = outputRoot.resolve("initialization.json");
    Path operatorPath = outputRoot.resolve("operator.json");
    writeManifest(planPath, plan);
    writeCommandInitialization(configuration, initializationPath, tablePlan);
    writeCommandOperator(configuration, operatorPath,
        plan.source().trustDomainId(), tablePlan);
    Files.createDirectories(operationDirectory.resolve("artifacts"));

    failAfterSnapshots(plan, connection, adminUser, configuration, tablePlan,
        operationDirectory, manifestPath);
    assertSnapshotInventory(admin, plan);
    rejectWrongGeneration(plan, connection, adminUser, configuration, tablePlan,
        operationDirectory, manifestPath);
    rejectWrongJournalCut(plan, connection, adminUser, configuration, tablePlan,
        operationDirectory, manifestPath);
    removeArtifactBlocker(plan, operationDirectory, tablePlan);
    runComplete(plan, connection, adminUser, configuration, tablePlan, planPath,
        outputRoot, initializationPath, operatorPath, manifestPath);

    BackupManifest completed = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(manifestPath);
    assertEquals(plan.operationId(), completed.operationId());
    assertEquals(plan.generation(), completed.generation());
    assertEquals(cut.sequence(), completed.boundary().sequenceS());
    assertEquals(cut.revision(), completed.boundary().revisionR());
    assertEquals(cut.compactRevision(), completed.boundary().compactRevision());
    verifyCompletedArtifacts(completed, operationDirectory, tablePlan);
    assertSnapshotInventory(admin, completed);
    verifyCommandCompleteFastPath(planPath, outputRoot, initializationPath, operatorPath,
        tablePlan);
  }

  private static void failAfterSnapshots(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path operationDirectory,
      Path manifestPath) throws Exception {
    BackupManifest.TableSummary blockedTable = blockedTable(plan, tablePlan);
    BackupManifest.Artifact blockedArtifact = tableArtifact(plan, blockedTable.tableId());
    Path blocker = BackupSnapshotExportCommand.artifactPath(
        operationDirectory.resolve("artifacts"), blockedArtifact.artifactId());
    Files.createDirectories(blocker);
    Files.writeString(blocker.resolve("keep"), "force atomic install failure");

    assertThrows(IOException.class, () -> run(plan, connection, user, configuration,
        tablePlan, operationDirectory, manifestPath));
    assertIncompleteWithPartialArtifacts(manifestPath);
  }

  private static void rejectWrongGeneration(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path operationDirectory,
      Path manifestPath) {
    BackupManifest wrongGeneration = new BackupManifest(plan.formatVersion(), plan.operationId(),
        plan.source(), plan.generation() + 1, plan.formatProfile(), plan.boundary(), plan.coverage(),
        plan.referenceClosure(), plan.tables(), plan.artifacts(), plan.completion());
    IOException rejection = assertThrows(IOException.class,
        () -> BackupSnapshotExportRun.start(wrongGeneration, connection, user, configuration,
            tablePlan, operationDirectory, manifestPath));
    assertTrue(rejection.getMessage().contains("requested consistent cut"));
  }

  private static void rejectWrongJournalCut(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path operationDirectory,
      Path manifestPath) throws IOException {
    Path journal = operationDirectory.resolve("operation.json");
    byte[] original = Files.readAllBytes(journal);
    ObjectNode altered = (ObjectNode) JSON.readTree(original);
    altered.put("sequence", altered.path("sequence").asLong() + 1);
    Files.write(journal, JSON.writeValueAsBytes(altered));
    try {
      IOException rejection = assertThrows(IOException.class,
          () -> BackupSnapshotExportRun.start(plan, connection, user, configuration,
              tablePlan, operationDirectory, manifestPath));
      assertTrue(rejection.getMessage().contains("different frozen cut"));
    } finally {
      Files.write(journal, original);
    }
    assertIncomplete(manifestPath);
  }

  private static void removeArtifactBlocker(BackupManifest plan, Path operationDirectory,
      M3TableGroupPlan tablePlan) throws IOException {
    BackupManifest.TableSummary blockedTable = blockedTable(plan, tablePlan);
    String artifactId = tableArtifact(plan, blockedTable.tableId()).artifactId();
    deleteRecursively(BackupSnapshotExportCommand.artifactPath(
        operationDirectory.resolve("artifacts"), artifactId));
  }

  private static BackupManifest.TableSummary blockedTable(BackupManifest plan,
      M3TableGroupPlan tablePlan) {
    String systemName = tablePlan.system().table().getNameAsString();
    return plan.tables().stream().filter(table -> !table.physicalName().equals(systemName))
        .findFirst().orElseThrow();
  }

  private static BackupManifest.Artifact tableArtifact(BackupManifest plan, String tableId) {
    return plan.artifacts().stream().filter(artifact -> tableId.equals(artifact.tableId()))
        .findFirst().orElseThrow();
  }

  private static void runComplete(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path planPath, Path outputRoot,
      Path initializationPath, Path operatorPath, Path manifestPath) throws Exception {
    ByteArrayOutputStream stdout = new ByteArrayOutputStream();
    ByteArrayOutputStream stderr = new ByteArrayOutputStream();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    int status = BackupSnapshotExportCommand.run(commandArgs(initializationPath, operatorPath,
        planPath, outputRoot, tablePlan), new java.io.PrintStream(stdout),
        new java.io.PrintStream(stderr), new BackupSnapshotExportCommand.ManagementIdentityScope() {
          @Override
          public <T> T withManagementIdentity(
              io.etcdhbase.admin.config.InitializationConfiguration initialization,
              BootstrapOperatorConfiguration operator, M3TableGroupPlan selectedPlan,
              io.etcdhbase.admin.BackupSnapshotExportConnections.Action<T> action)
              throws Exception {
            return action.run(connection, user, configuration);
          }
        }, failure::set);
    assertEquals(0, status, safeFailureDiagnostic(status, failure.get(), stderr.size()));
    assertTrue(stdout.toString(java.nio.charset.StandardCharsets.UTF_8)
        .contains("backup_state: COMPLETE"));
    BackupManifest completed = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(manifestPath);
    assertEquals(BackupManifest.Completion.COMPLETE, completed.completion());
  }

  private static String safeFailureDiagnostic(int status, Throwable failure, int stderrBytes) {
    // Exception messages and stderr can contain paths, configuration, or credentials.
    if (status == 0) return "";
    StringBuilder diagnostic = new StringBuilder("snapshot-export exited with status ")
        .append(status);
    if (stderrBytes > 0) diagnostic.append("; command emitted stderr");
    if (failure == null) return diagnostic.append("; no exception was captured").toString();
    Throwable current = failure;
    for (int depth = 0; current != null && depth < 6; depth++) {
      diagnostic.append(depth == 0 ? "; cause=" : " caused by ")
          .append(current.getClass().getName());
      StackTraceElement[] frames = current.getStackTrace();
      if (frames.length > 0) {
        StackTraceElement location = frames[0];
        diagnostic.append(" at ").append(location.getClassName()).append('#')
            .append(location.getMethodName()).append(':').append(location.getLineNumber());
      }
      current = current.getCause();
    }
    return diagnostic.toString();
  }

  private static void run(BackupManifest plan, Connection connection, User user,
      Configuration configuration, M3TableGroupPlan tablePlan, Path operationDirectory,
      Path manifestPath) throws Exception {
    BackupSnapshotExportRun.start(plan, connection, user, configuration,
        tablePlan, operationDirectory, manifestPath).run();
  }

  private static void assertIncomplete(Path manifestPath) throws IOException {
    BackupManifest manifest = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(manifestPath);
    assertEquals(BackupManifest.Completion.INCOMPLETE, manifest.completion());
  }

  private static void assertIncompleteWithPartialArtifacts(Path manifestPath) throws IOException {
    BackupManifest manifest = new BackupManifestFileReader(BackupManifestLimits.defaults())
        .read(manifestPath);
    assertEquals(BackupManifest.Completion.INCOMPLETE, manifest.completion());
    assertTrue(manifest.artifacts().stream()
        .anyMatch(artifact -> artifact.state() == BackupManifest.ArtifactState.SEALED));
    assertTrue(manifest.artifacts().stream()
        .anyMatch(artifact -> artifact.state() == BackupManifest.ArtifactState.PARTIAL));
  }

  private static void verifyCompletedArtifacts(BackupManifest manifest, Path operationDirectory,
      M3TableGroupPlan tablePlan) throws Exception {
    assertEquals(BackupManifest.Completion.COMPLETE, manifest.completion());
    BackupManifest.SnapshotProof proof = manifest.snapshotProof();
    assertNotNull(proof);
    assertTrue(proof.eventRecordCount() > 0);
    assertTrue(proof.tables().stream().anyMatch(table -> table.recordCount() > 0));

    Path artifactsDirectory = operationDirectory.resolve("artifacts");
    Map<String, Path> paths = manifest.artifacts().stream().collect(
        java.util.stream.Collectors.toUnmodifiableMap(BackupManifest.Artifact::artifactId,
            artifact -> BackupSnapshotExportCommand.artifactPath(
                artifactsDirectory, artifact.artifactId())));
    for (BackupManifest.Artifact artifact : manifest.artifacts()) {
      assertEquals(BackupManifest.ArtifactState.SEALED, artifact.state());
      assertNotNull(artifact.sha256());
      assertEquals(artifact.byteCount(), Files.size(paths.get(artifact.artifactId())));
      assertTrue(artifact.byteCount() > 0);
    }
    VerifiedBackupManifest.verifyComplete(manifest,
        BackupSnapshotExportCommand.contentSource(manifest, paths), BackupManifestLimits.defaults());
    SnapshotRecordArtifactWriter.verifySystemDomainBindings(manifest, paths, tablePlan.system());
  }

  private static void assertSnapshotInventory(Admin admin, BackupManifest manifest)
      throws IOException {
    for (BackupManifest.TableSummary table : manifest.tables()) {
      String expected = HBaseSnapshotExporter.snapshotName(
          manifest.operationId(), manifest.generation(), table.tableId());
      long matches = admin.listSnapshots(Pattern.compile("^" + Pattern.quote(expected) + "$"))
          .stream().filter(snapshot -> snapshot.getName().equals(expected)).count();
      assertEquals(1, matches);
    }
  }

  private static BackupManifest incompletePlan(Admin admin, M3TableGroupPlan tablePlan,
      BackupMaintenanceOperationStore.Status status,
      HBaseBackupCutReader.PersistedCut cut) throws IOException {
    BackupMaintenanceFence.Cut established = status.cut().orElseThrow();
    assertEquals(status.operationId(), cut.operationId());
    assertEquals(status.generation(), cut.generation());
    assertEquals(status.tableGroupId(), cut.tableGroupId());
    assertEquals(established.sequence(), cut.sequence());
    assertEquals(established.revision(), cut.revision());
    assertEquals(established.closureDigest(), cut.closureDigest());
    String clusterId = admin.getClusterMetrics(
        java.util.EnumSet.of(ClusterMetrics.Option.CLUSTER_ID)).getClusterId();
    List<BackupManifest.TableSummary> tables = new ArrayList<>();
    List<BackupManifest.Artifact> artifacts = new ArrayList<>();
    for (var schema : tablePlan.source().tables()) {
      TableName physical = TableName.valueOf(tablePlan.source().namespace(), schema.tableName());
      String tableId = schema.tableName();
      String artifactId = "table-" + tableId;
      String descriptorSha = HBaseSnapshotExporter.descriptorSha256(admin.getDescriptor(physical));
      tables.add(new BackupManifest.TableSummary(tableId, physical.getNameAsString(),
          schema.schemaVersion(), schema.profileVersion(), descriptorSha));
      artifacts.add(new BackupManifest.Artifact(artifactId, BackupManifest.ArtifactKind.TABLE_DATA,
          tableId, 0, null, BackupManifest.ArtifactState.PARTIAL));
    }
    artifacts.add(new BackupManifest.Artifact("auxiliary", BackupManifest.ArtifactKind.AUXILIARY_DATA,
        null, 0, null, BackupManifest.ArtifactState.PARTIAL));
    artifacts.add(new BackupManifest.Artifact("events", BackupManifest.ArtifactKind.EVENT_DATA,
        null, 0, null, BackupManifest.ArtifactState.PARTIAL));
    artifacts.add(new BackupManifest.Artifact("closure",
        BackupManifest.ArtifactKind.REFERENCE_CLOSURE, null, 0, null,
        BackupManifest.ArtifactState.PARTIAL));
    var salt = tablePlan.source().saltProfile();
    return new BackupManifest(BackupManifest.CURRENT_FORMAT_VERSION, cut.operationId(),
        new BackupManifest.SourceIdentity("j57-backup-it-trust", clusterId,
            tablePlan.source().tableGroupId()), cut.generation(),
        new BackupManifest.FormatProfile(tablePlan.source().schemaVersion(), salt.id(),
            salt.strategyId(), salt.encodingVersion(), salt.bucketCount(), salt.saltWidthBytes(),
            tablePlan.source().historyLayout().name()),
        new BackupManifest.Boundary(cut.sequence(), cut.revision(), cut.compactRevision()),
        new BackupManifest.Coverage(false, 0, false, 0, 0, 0),
        new BackupManifest.ReferenceClosure("closure", 0, false), tables, artifacts,
        BackupManifest.Completion.INCOMPLETE);
  }

  private static void writeManifest(Path path, BackupManifest manifest) throws IOException {
    try (OutputStream output = Files.newOutputStream(path)) {
      new BackupManifestJsonWriter(BackupManifestJsonReader.MAX_INPUT_BYTES,
          BackupManifestLimits.defaults()).write(manifest, output);
    }
  }

  private static void verifyCommandCompleteFastPath(Path planPath, Path outputRoot,
      Path initializationPath, Path operatorPath, M3TableGroupPlan tablePlan) throws Exception {
    ByteArrayOutputStream stdout = new ByteArrayOutputStream();
    ByteArrayOutputStream stderr = new ByteArrayOutputStream();
    int status = BackupSnapshotExportCommand.run(commandArgs(initializationPath, operatorPath,
        planPath, outputRoot, tablePlan), new java.io.PrintStream(stdout),
        new java.io.PrintStream(stderr));
    assertEquals(0, status, stderr.toString(java.nio.charset.StandardCharsets.UTF_8));
    assertTrue(stdout.toString(java.nio.charset.StandardCharsets.UTF_8)
        .contains("backup_state: COMPLETE"));
    assertFalse(stderr.size() > 0);
  }

  private static String[] commandArgs(Path initializationPath, Path operatorPath,
      Path planPath, Path outputRoot, M3TableGroupPlan tablePlan) {
    return new String[] {
        "snapshot-export",
        "--initialization", initializationPath.toString(),
        "--operator", operatorPath.toString(),
        "--manifest", planPath.toString(),
        "--output-dir", outputRoot.toString(),
        "--table-group", tablePlan.source().tableGroupId(),
        "--history-layout", tablePlan.source().historyLayout().name()
    };
  }

  private static void writeCommandInitialization(Configuration hbase,
      Path path, M3TableGroupPlan tablePlan) throws Exception {
    ObjectNode tree = readExample("j05", "history-table.json");
    ensureSystemResultCapability(tree);
    ObjectNode target = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    target.put("namespace", tablePlan.source().namespace())
        .put("quorum", "127.0.0.1")
        .put("client_port", hbase.getInt("hbase.zookeeper.property.clientPort", -1))
        .put("authentication_mode", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "env://J57_RUNTIME");
    ObjectNode registry = target.deepCopy();
    registry.put("id", "registry-hbase")
        .put("namespace", "j57registry" + UUID.randomUUID().toString().replace("-", ""))
        .put("credential_reference", "env://J57_REGISTRY_RUNTIME");
    tree.withArray("hbase_profiles").add(registry);
    writeJson(path, tree);
  }

  private static void writeCommandOperator(Configuration hbase, Path path, String trustDomain,
      M3TableGroupPlan tablePlan) throws Exception {
    String siteFile = writeHBaseSite(hbase, path.getParent());
    String targetProfile = tablePlan.source().hbaseProfile().id();
    String registryProfile = "registry-hbase";
    List<ClientProfile> clients = List.of(
        new ClientProfile("registry-client", registryProfile, siteFile, "kerberos-password", null),
        new ClientProfile("target-client", targetProfile, siteFile, "kerberos-password", null));
    Identity reader = identity("registry-reader", "registry-client", "J57_READER");
    Identity writer = identity("registry-writer", "registry-client", "J57_WRITER");
    Identity ddl = identity("target-ddl", "target-client", "J57_DDL");
    Identity management = identity(tablePlan.source().identityProviderId(), "target-client", "J57_MANAGEMENT");
    Identity authAdmin = identity("auth-admin", "target-client", "J57_AUTH_ADMIN");
    Identity authService = identity("auth-service", "target-client", "J57_AUTH_SERVICE");
    BootstrapRegistryConfiguration registry = new BootstrapRegistryConfiguration(registryProfile,
        "bootstrap_operations", writer.credentialReference(), ddl.credentialReference(),
        reader.credentialReference());
    var salt = tablePlan.source().saltProfile();
    var operator = new BootstrapOperatorConfiguration(1, null, registry, clients, reader, writer,
        ddl, management, authAdmin, authService,
        new BootstrapOperatorConfiguration.AuthControl(targetProfile, salt.id(),
            "auth_control", trustDomain));
    // The strict loader permits omitted optional fields but rejects explicit JSON nulls.
    ObjectMapper operatorJson = JSON.copy()
        .setSerializationInclusion(JsonInclude.Include.NON_NULL);
    writeJson(path, operatorJson.valueToTree(operator));
  }

  private static Identity identity(String provider, String client, String envName) {
    return new Identity(provider, client, CredentialSource.CREDENTIAL_REFERENCE,
        "env://" + envName, null);
  }

  private static String writeHBaseSite(Configuration configuration, Path directory)
      throws IOException {
    Path site = directory.resolve("hbase-site.xml");
    try (OutputStream output = Files.newOutputStream(site)) {
      configuration.writeXml(output);
    }
    return site.toAbsolutePath().toString();
  }

  private static void writeJson(Path path, JsonNode value) throws IOException {
    Files.write(path, JSON.writeValueAsBytes(value));
  }

  private static ObjectNode readExample(String directory, String file) throws IOException {
    Path source = Path.of("..", "config", "examples", directory, file);
    return (ObjectNode) JSON.readTree(Files.readAllBytes(source));
  }

  private static void ensureSystemResultCapability(ObjectNode tree) {
    ObjectNode system = (ObjectNode) tree.withArray("table_groups").get(0).get("system_table");
    var categories = system.withArray("record_categories");
    for (var category : categories) {
      if ("RESULT".equals(category.asText())) return;
    }
    categories.add("RESULT");
  }

  private static M3TableGroupPlan tablePlan(Configuration configuration) throws Exception {
    ObjectNode tree = readExample("j05", "history-table.json");
    ObjectNode backend = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    backend.put("namespace", "j57backup" + UUID.randomUUID().toString().replace("-", ""))
        .put("quorum", "127.0.0.1")
        .put("client_port", configuration.getInt("hbase.zookeeper.property.clientPort", -1))
        .put("authentication_mode", "CREDENTIAL_REFERENCE")
        .put("credential_reference", "env://J57_RUNTIME");
    ensureSystemResultCapability(tree);
    var initialization = new InitializationConfigurationLoader().load(
        new ByteArrayInputStream(JSON.writeValueAsBytes(tree)));
    return M3TableGroupPlan.from(TableGroupPlanFactory.create(initialization, "local", null));
  }

  private static M3RuntimeConfiguration activation() throws Exception {
    ObjectNode tree = readExample("m4", "activation.json");
    tree.put("member_id", "1");
    return new M3RuntimeConfigurationLoader(
        M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST)
        .load(new ByteArrayInputStream(JSON.writeValueAsBytes(tree)));
  }

  private static String operationDirectoryName(BackupManifest plan) {
    return "operation-" + plan.operationId() + "-g" + plan.generation();
  }

  private static void deleteRecursively(Path path) throws IOException {
    if (!Files.exists(path)) return;
    try (var entries = Files.walk(path)) {
      for (Path entry : entries.sorted(java.util.Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(entry);
      }
    }
  }

  private static final class LocalKvRpc implements AutoCloseable {
    private final ScheduledThreadPoolExecutor deadlines;
    private final RequestScopeInterceptor requests;
    private final Server server;
    private final ManagedChannel channel;

    private LocalKvRpc(ScheduledThreadPoolExecutor deadlines,
        RequestScopeInterceptor requests, Server server, ManagedChannel channel) {
      this.deadlines = deadlines;
      this.requests = requests;
      this.server = server;
      this.channel = channel;
    }

    private static LocalKvRpc start(io.etcdhbase.grpc.service.KvService service)
        throws IOException {
      return start(service, null);
    }

    private static LocalKvRpc start(io.etcdhbase.grpc.service.KvService service,
        io.etcdhbase.grpc.service.LeaseService leases) throws IOException {
      ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1);
      RequestScopeInterceptor requests = new RequestScopeInterceptor(deadlines,
          RESOURCES.maxConcurrentRequests(), Duration.ofMillis(RESOURCES.requestDeadlineMs()),
          RESOURCES.maxRequestBytes(), RequestCompletionRecorder.NOOP);
      Server server = null;
      ManagedChannel channel = null;
      try {
        var builder = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
            .intercept(requests).addService(service);
        if (leases != null) builder.addService(leases);
        server = builder.build().start();
        channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
            .usePlaintext().build();
        return new LocalKvRpc(deadlines, requests, server, channel);
      } catch (IOException | RuntimeException | Error failure) {
        closeAfterFailedStart(channel, server, requests, deadlines, failure);
        throw failure;
      }
    }

    private Rpc.PutResponse put(Rpc.PutRequest request) {
      return KVGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS).put(request);
    }

    private Rpc.LeaseGrantResponse grant(long id, long ttlSeconds) {
      return etcdserverpb.LeaseGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .leaseGrant(Rpc.LeaseGrantRequest.newBuilder().setID(id).setTTL(ttlSeconds).build());
    }

    private Rpc.RangeResponse range(ByteString key) {
      return KVGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
          .range(Rpc.RangeRequest.newBuilder().setKey(key).build());
    }

    @Override
    public void close() throws Exception {
      Throwable failure = null;
      failure = closeChannel(channel, failure);
      failure = closeServer(server, failure);
      failure = closeRequests(requests, failure);
      failure = closeDeadlines(deadlines, failure);
      rethrow(failure);
    }

    private static Throwable closeChannel(ManagedChannel channel, Throwable failure) {
      channel.shutdownNow();
      try {
        if (!channel.awaitTermination(10, TimeUnit.SECONDS)) {
          return appendFailure(failure, new IOException("local backup test RPC channel did not stop"));
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return appendFailure(failure, interrupted);
      }
      return failure;
    }

    private static Throwable closeServer(Server server, Throwable failure) {
      server.shutdownNow();
      try {
        if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
          return appendFailure(failure, new IOException("local backup test RPC server did not stop"));
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return appendFailure(failure, interrupted);
      }
      return failure;
    }

    private static Throwable closeRequests(RequestScopeInterceptor requests, Throwable failure) {
      try {
        requests.close();
      } catch (RuntimeException cleanupFailure) {
        return appendFailure(failure, cleanupFailure);
      }
      return failure;
    }

    private static Throwable closeDeadlines(ScheduledThreadPoolExecutor deadlines,
        Throwable failure) {
      deadlines.shutdownNow();
      try {
        if (!deadlines.awaitTermination(10, TimeUnit.SECONDS)) {
          return appendFailure(failure,
              new IOException("local backup test RPC deadline worker did not stop"));
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return appendFailure(failure, interrupted);
      }
      return failure;
    }

    private static Throwable appendFailure(Throwable original, Throwable cleanup) {
      if (cleanup == null) return original;
      if (original == null) return cleanup;
      if (original != cleanup) original.addSuppressed(cleanup);
      return original;
    }

    private static void rethrow(Throwable failure) throws Exception {
      if (failure instanceof Exception exception) throw exception;
      if (failure instanceof Error error) throw error;
    }

    private static void closeAfterFailedStart(ManagedChannel channel, Server server,
        RequestScopeInterceptor requests, ScheduledThreadPoolExecutor deadlines,
        Throwable original) {
      if (channel != null) {
        appendFailure(original, closeChannel(channel, null));
      }
      if (server != null) {
        appendFailure(original, closeServer(server, null));
      }
      appendFailure(original, closeRequests(requests, null));
      appendFailure(original, closeDeadlines(deadlines, null));
    }
  }
}
