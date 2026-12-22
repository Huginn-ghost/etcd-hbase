package io.etcdhbase.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import etcdserverpb.KVGrpc;
import etcdserverpb.Rpc;
import io.etcdhbase.admin.BootstrapPlan;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.AuxiliaryFormatUpgrade;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.LeaseBindingFormatUpgrade;
import io.etcdhbase.core.commit.LeaseExpiryFormatUpgrade;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.core.scan.BudgetManager;
import io.etcdhbase.core.scan.ScanScheduler;
import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.server.auth.AuthSessionService;
import io.etcdhbase.server.commit.TableGroupStores;
import io.etcdhbase.server.commit.M3TableGroupRuntime;
import io.etcdhbase.server.config.M3RuntimeConfiguration;
import io.etcdhbase.server.config.M3RuntimeConfigurationLoader;
import io.etcdhbase.server.config.RuntimeConfiguration;
import io.etcdhbase.server.observability.RequestMetrics;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

/** Real HBase and Java RPC coverage for one explicitly local owner runtime. */
@Timeout(300)
class M3TableGroupRuntimeIT {
  private static final SnapshotPinConfiguration PINS =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));
  private static final ByteKey SNAPSHOT_PIN_CONFIGURATION_ID = ByteKey.copyOf(
      new byte[] {0x53, 0x50, 0x49, 0x4e, 0x01, 0x00});
  private static final ByteKey SNAPSHOT_PIN_INITIALIZATION_ID = ByteKey.copyOf(
      new byte[] {0x53, 0x50, 0x49, 0x4e, 0x01, 0x01});
  private static final RuntimeConfiguration.ResourceBudgets RESOURCES =
      new RuntimeConfiguration.ResourceBudgets(65_536, 2, 30_000, 4 << 20, 4 << 20, 4, 0, RuntimeConfiguration.ResourceBudgets.DEFAULT_MAX_QUEUED_OWNER_MUTATIONS);

  @Test
  void realRuntimeRecoversAndRetainsHeaderIdentityOnBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        var plan = plan(file, cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1));
        var scope = new AuthenticationScope(plan.source().tableGroupId(), plan.source().hbaseProfile().id());
        try (var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(), scope,
                cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
                (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
                1, 1, Duration.ofSeconds(30));
             var credentials = new BackendCredentials("m3-runtime-fixture", new char[0])) {
          var identity = provider.authenticate(credentials, scope).toCompletableFuture().get(30, TimeUnit.SECONDS);
          var initialized = M3TableGroupInitializer.initializeFresh(plan,
              "sha256:" + plan.source().fingerprint(), identity, provider, PINS);
          assertInsufficientRecoveryBudgetRollsBack(plan, provider, identity);
          var limits = new BudgetManager.Limits(6, 0, 8, 4, 8, 0, 512L << 20);
          var budgets = new BudgetManager(limits, Map.of(plan.source().tableGroupId(), limits), limits);
          var first = write(plan, provider, identity, budgets, activation("9223372036854775808"), "before");
          assertEquals(initialized.clusterId(), first.getHeader().getClusterId());
          assertEquals(Long.MIN_VALUE, first.getHeader().getMemberId());
          assertEquals(2, first.getHeader().getRevision());
          waitForLeaseExpiry(plan, provider, identity);
          var second = write(plan, provider, identity, budgets, activation("2"), "after");
          assertEquals(first.getHeader().getClusterId(), second.getHeader().getClusterId());
          assertEquals(2, second.getHeader().getMemberId());
          assertEquals(3, second.getHeader().getRevision());
          assertTrue(second.hasPrevKv());
          assertEquals(ByteString.copyFromUtf8("before"), second.getPrevKv().getValue());
          assertEquals(0, budgets.snapshot().reservedBytes());
          assertEquals(0, budgets.snapshot().allocatedBytes());
        }
      }
    }
  }

  @Test
  void realRuntimeExecutesFlatTransactionsOnBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        runTransactionLayout(cluster, file);
      }
    }
  }

  @Test
  void configuredRuntimeRequiresAndReadsBackActiveMarkerForBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        M3TableGroupPlan plan = plan(
            file,
            cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1));
        AuthenticationScope authentication = new AuthenticationScope(
            plan.source().tableGroupId(), plan.source().hbaseProfile().id());
        try (var provider = new HBaseBackendIdentityProvider(
                plan.source().identityProviderId(),
                authentication,
                cluster.clientConfiguration(),
                HBaseAuthenticators.simpleDevelopment(),
                (connection, ignored) ->
                    connection.getAdmin().listNamespaces().thenApply(names -> null),
                1,
                1,
                Duration.ofSeconds(30));
             var credentials = new BackendCredentials("m5-bootstrap-runtime", new char[0])) {
          var identity = provider.authenticate(credentials, authentication)
              .toCompletableFuture().get(30, TimeUnit.SECONDS);
          var initialized = M3TableGroupInitializer.initializeFresh(
              plan,
              "sha256:" + plan.source().fingerprint(),
              identity,
              provider,
              PINS);

          assertBootstrapRuntimeAdmission(plan, cluster.clientConfiguration(), provider,
              identity, initialized.clusterId());
        }
      }
    }
  }

  @Test
  void legacyRuntimeRejectsIncompatibleWritersBeforePinRecoveryForBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        assertLegacyWriterAdmission(cluster, file);
      }
    }
  }

  @Test
  void activeV4RuntimeUpgradesEventIndexAndRegistryOnBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        assertActiveV4RuntimeUpgradeForLayout(cluster, file);
      }
    }
  }

  @Test
  void configuredMemberAdvertisementUpgradesJ54CapabilitiesBeforeAssembly() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.start()) {
      for (String file : List.of("history-table.json", "native-cell-versions.json")) {
        assertMemberDirectoryUpgradeForLayout(cluster, file);
      }
    }
  }

  private static void assertActiveV4RuntimeUpgradeForLayout(
      TemporaryHBaseClusterProcess cluster, String file) throws Exception {
    M3TableGroupPlan plan = plan(
        file, cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1));
    AuthenticationScope authentication = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(
            plan.source().identityProviderId(),
            authentication,
            cluster.clientConfiguration(),
            HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) ->
                connection.getAdmin().listNamespaces().thenApply(names -> null),
            1,
            1,
            Duration.ofSeconds(30));
         var credentials = new BackendCredentials("m5-event-index-upgrade", new char[0])) {
      var identity = provider.authenticate(credentials, authentication)
          .toCompletableFuture().get(30, TimeUnit.SECONDS);
      var initialized = M3TableGroupInitializer.initializeFresh(
          plan, "sha256:" + plan.source().fingerprint(), identity, provider, PINS);
      long v4OwnerEpoch = prepareExpiredV4RuntimeState(plan, provider, identity,
          cluster.clientConfiguration());

      // Runtime admission must receive the fingerprint published by this ACTIVE fixture.
      String authControlBindingFingerprint = assertBootstrapRuntimeAdmission(
          plan, cluster.clientConfiguration(), provider, identity, initialized.clusterId());
      assertRuntimeUpgradesEventIndexAndRegistry(plan, cluster, provider, identity,
          v4OwnerEpoch, authControlBindingFingerprint);
    }
  }

  private static void assertMemberDirectoryUpgradeForLayout(
      TemporaryHBaseClusterProcess cluster, String file) throws Exception {
    M3TableGroupPlan plan = plan(
        file, cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1));
    AuthenticationScope authentication = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(
            plan.source().identityProviderId(),
            authentication,
            cluster.clientConfiguration(),
            HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) ->
                connection.getAdmin().listNamespaces().thenApply(names -> null),
            1,
            1,
            Duration.ofSeconds(30));
         var credentials = new BackendCredentials("j54-runtime-upgrade", new char[0])) {
      var identity = provider.authenticate(credentials, authentication)
          .toCompletableFuture().get(30, TimeUnit.SECONDS);
      var initialized = M3TableGroupInitializer.initializeFresh(
          plan, "sha256:" + plan.source().fingerprint(), identity, provider, PINS);
      String authControlBindingFingerprint = assertBootstrapRuntimeAdmission(
          plan, cluster.clientConfiguration(), provider, identity, initialized.clusterId());
      try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        var legacy = HBaseSystemRecordStore.open(provider, identity, plan.system(), scope)
            .get(30, TimeUnit.SECONDS);
        assertFalse(legacy.supportsDeploymentBindings());
        assertFalse(legacy.supportsMemberDirectory());
      }

      var activation = memberDirectoryActivation(plan);
      var runtimeConfiguration = new RuntimeConfiguration(1, List.of(
          new RuntimeConfiguration.Listener(
              "m5-j54-it", "127.0.0.1", 0, plan.source().tableGroupId())),
          List.of(), List.of(), List.of(), RESOURCES);
      var budgets = M3RuntimeBudgets.create(runtimeConfiguration, activation);
      try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30));
           var startup = RequestScope.withTimeout(Duration.ofSeconds(90))) {
        M3TableGroupRuntime runtime = M3TableGroupRuntime.openDuringRuntimeStartup(
            plan, activation, RESOURCES, provider, identity, provider,
            Optional.of(ignored -> memberConfiguration(plan)),
            budgets, scans, startup, Optional.empty(), null, null, null, new RequestMetrics(),
            ignored -> {}, Optional.of(authControlBindingFingerprint));
        try {
          assertTrue(runtime.hasMemberAdvertisement());
          try (Connection connection = ConnectionFactory.createConnection(
                  cluster.clientConfiguration());
               Admin admin = connection.getAdmin()) {
            var upgraded = admin.getDescriptor(plan.system().table());
            assertTrue(plan.system().supportsDeploymentBindings(upgraded));
            assertTrue(plan.system().supportsMemberDirectory(upgraded));
          }
          try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
            var reopened = HBaseSystemRecordStore.open(provider, identity, plan.system(), scope)
                .get(30, TimeUnit.SECONDS);
            assertTrue(reopened.supportsDeploymentBindings());
            assertTrue(reopened.supportsMemberDirectory());
          }
        } finally {
          runtime.close();
          runtime.drained().get(30, TimeUnit.SECONDS);
        }
      }
    }
  }

  private static M3RuntimeConfiguration memberDirectoryActivation(M3TableGroupPlan plan)
      throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "m4", "activation.json")));
    tree.put("member_id", "1");
    ObjectNode advertisement = tree.putArray("member_advertisements").addObject();
    advertisement.put("table_group_id", plan.source().tableGroupId())
        .put("member_id", "1")
        .put("incarnation", 1)
        .put("instance_id", "j54-upgrade-owner")
        .put("binding_ttl_millis", 60_000);
    advertisement.putArray("client_urls").add("https://127.0.0.1:2379");
    advertisement.putArray("permissions").add("read").add("write");
    return new M3RuntimeConfigurationLoader(M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST)
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  private static io.etcdhbase.server.membership.DeploymentMemberConfiguration
      memberConfiguration(M3TableGroupPlan plan) {
    return new io.etcdhbase.server.membership.DeploymentMemberConfiguration(
        "etcd-hbase", plan.source().tableGroupId(), 1, 1, "target-provider", "fixture-realm",
        plan.source().hbaseProfile().id(), ByteKey.copyOf(new byte[32]),
        ByteKey.copyOf(new byte[32]), java.util.Set.of("read", "write"),
        java.util.List.of(java.net.URI.create("https://127.0.0.1:2379")), 60_000);
  }

  private static long prepareExpiredV4RuntimeState(
      M3TableGroupPlan plan, HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      org.apache.hadoop.conf.Configuration configuration) throws Exception {
    try (Connection connection = ConnectionFactory.createConnection(configuration);
         Admin admin = connection.getAdmin()) {
      var descriptor = admin.getDescriptor(plan.system().table());
      descriptor = plan.system().withAuxiliaryCapability(descriptor);
      descriptor = plan.system().withLeaseBindingCapability(descriptor);
      descriptor = plan.system().withLeaseExpiryCheckpointCapability(descriptor);
      admin.modifyTable(descriptor);
      assertFalse(plan.system().supportsEventRevisionIndex(descriptor));
    }

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var control = HBaseCommitControlStore.open(provider, identity, plan.system(), scope)
          .get(30, TimeUnit.SECONDS);
      var owner = new CommitOwnerService(control)
          .claim("expired-v4-runtime-owner", 1, 2, scope)
          .get(30, TimeUnit.SECONDS)
          .orElseThrow();
      owner = new AuxiliaryFormatUpgrade(control).upgrade(owner, 1, scope)
          .get(30, TimeUnit.SECONDS);
      owner = new LeaseBindingFormatUpgrade(control).upgrade(owner, 1, scope)
          .get(30, TimeUnit.SECONDS);
      new LeaseExpiryFormatUpgrade(control).upgrade(owner, 1, scope)
          .get(30, TimeUnit.SECONDS);

      var v4 = control.read(scope).get(30, TimeUnit.SECONDS).orElseThrow().state();
      assertEquals(CommitState.LEASE_EXPIRY_FORMAT_VERSION, v4.formatVersion());
      assertTrue(v4.ownerLeaseExpired(System.currentTimeMillis()));
      assertFalse(control.supportsEventRevisionIndex());
      return v4.ownerEpoch();
    }
  }

  private static void assertRuntimeUpgradesEventIndexAndRegistry(
      M3TableGroupPlan plan, TemporaryHBaseClusterProcess cluster,
      HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      long v4OwnerEpoch, String authControlBindingFingerprint) throws Exception {
    var activation = m4Activation("1");
    var runtimeConfiguration = new RuntimeConfiguration(1, List.of(
        new RuntimeConfiguration.Listener(
            "m5-it", "127.0.0.1", 0, plan.source().tableGroupId())),
        List.of(), List.of(), List.of(), RESOURCES);
    var budgets = M3RuntimeBudgets.create(runtimeConfiguration, activation);
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30));
         var startup = RequestScope.withTimeout(Duration.ofSeconds(90))) {
      M3TableGroupRuntime runtime = M3TableGroupRuntime.openAuthenticated(
          plan, activation, RESOURCES, provider, identity, budgets, scans, startup,
          null, null,
          (ignoredClusterId, ignoredControl) -> Mockito.mock(AuthSessionService.class),
          Optional.of(authControlBindingFingerprint));
      try {
        try (var verify = RequestScope.withTimeout(Duration.ofSeconds(30))) {
          var control = HBaseCommitControlStore.open(provider, identity, plan.system(), verify)
              .get(30, TimeUnit.SECONDS);
          var upgraded = control.read(verify).get(30, TimeUnit.SECONDS)
              .orElseThrow().state();
          assertEquals(CommitState.BACKUP_MAINTENANCE_FORMAT_VERSION, upgraded.formatVersion());
          assertTrue(upgraded.supportsEventRevisionIndex());
          assertTrue(upgraded.eventRegistryNamespace().isPresent());
          assertTrue(upgraded.ownerEpoch() > v4OwnerEpoch);
          assertTrue(control.supportsEventRevisionIndex());
        }
        try (Connection connection = ConnectionFactory.createConnection(cluster.clientConfiguration());
             Admin admin = connection.getAdmin()) {
          assertTrue(plan.system().supportsEventRevisionIndex(
              admin.getDescriptor(plan.system().table())));
        }
      } finally {
        runtime.close();
        runtime.drained().get(30, TimeUnit.SECONDS);
      }
    }
  }

  private static void assertLegacyWriterAdmission(
      TemporaryHBaseClusterProcess cluster, String file) throws Exception {
    var configuration = cluster.clientConfiguration();
    M3TableGroupPlan plan = plan(
        file, configuration.getInt("hbase.zookeeper.property.clientPort", -1));
    var authentication = new AuthenticationScope(
        plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(
            plan.source().identityProviderId(), authentication, configuration,
            HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
            1, 1, Duration.ofSeconds(30));
         var credentials = new BackendCredentials("legacy-runtime-fixture", new char[0]);
         var scope = RequestScope.withTimeout(Duration.ofSeconds(120))) {
      var identity = provider.authenticate(credentials, authentication)
          .toCompletableFuture().get(30, TimeUnit.SECONDS);
      var initialized = M3TableGroupInitializer.initializeFresh(
          plan, "sha256:" + plan.source().fingerprint(), identity, provider, PINS);
      var records = HBaseSystemRecordStore.open(provider, identity, plan.system(), scope)
          .get(30, TimeUnit.SECONDS);

      assertEquals(initialized.clusterId(), TableGroupStores.openConfigured(
          provider, identity, plan, PINS, scope).get(30, TimeUnit.SECONDS).clusterId());
      setLegacyWriterCapability(configuration, plan, OptionalInt.of(1));
      assertEquals(initialized.clusterId(), TableGroupStores.openConfigured(
          provider, identity, plan, PINS, scope).get(30, TimeUnit.SECONDS).clusterId());

      deleteSnapshotPinMarkers(configuration, plan);
      assertLegacyWriterRejected(configuration, plan, provider, identity, scope, records,
          OptionalInt.empty());
      assertLegacyWriterRejected(configuration, plan, provider, identity, scope, records,
          OptionalInt.of(2));
    }
  }

  private static void setLegacyWriterCapability(
      org.apache.hadoop.conf.Configuration configuration, M3TableGroupPlan plan,
      OptionalInt resultWriterVersion) throws IOException {
    try (Connection connection = ConnectionFactory.createConnection(configuration);
         Admin admin = connection.getAdmin()) {
      var descriptor = admin.getDescriptor(plan.system().table());
      String categories = descriptor.getValue("etcdhbase.m0.record-categories");
      assertTrue(Arrays.asList(categories.split(",", -1)).contains("RESULT"));
      List<SchemaCapability> capabilities = Arrays.stream(categories.split(",", -1))
          .map(category -> new SchemaCapability("system.record." + category, 1,
              category.equals("RESULT") ? resultWriterVersion : OptionalInt.of(1)))
          .toList();
      admin.modifyTable(TableDescriptorBuilder.newBuilder(descriptor)
          .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE,
              SchemaCapabilityManifest.of(capabilities).encode())
          .build());
    }
  }

  private static void assertLegacyWriterRejected(
      org.apache.hadoop.conf.Configuration configuration, M3TableGroupPlan plan,
      HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      RequestScope scope, HBaseSystemRecordStore records, OptionalInt writerVersion)
      throws Exception {
    setLegacyWriterCapability(configuration, plan, writerVersion);
    CompletionException rejected = assertThrows(CompletionException.class,
        () -> TableGroupStores.openConfigured(provider, identity, plan, PINS, scope).join());
    Throwable rootCause = rejected;
    while (rootCause.getCause() != null) {
      rootCause = rootCause.getCause();
    }
    assertTrue(rootCause.getMessage().contains("legacy M3 format admission failed"));
    assertTrue(rootCause.getMessage().contains("CAPABILITY_MISMATCH"));
    assertTrue(records.read(SystemRecordType.SNAPSHOT_PIN,
        SNAPSHOT_PIN_CONFIGURATION_ID, scope).get(30, TimeUnit.SECONDS).isEmpty());
    assertTrue(records.read(SystemRecordType.SNAPSHOT_PIN,
        SNAPSHOT_PIN_INITIALIZATION_ID, scope).get(30, TimeUnit.SECONDS).isEmpty());
  }

  private static String assertBootstrapRuntimeAdmission(
      M3TableGroupPlan plan,
      org.apache.hadoop.conf.Configuration configuration,
      HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      long expectedClusterId)
      throws Exception {
    BootstrapPlanInput input = new BootstrapPlanInput(
        BootstrapPlanInput.CURRENT_SCHEMA_VERSION, "runtime-admission-test", 1);
    BootstrapPlan bootstrapPlan = BootstrapPlan.create(plan, PINS, input);
    BootstrapTargetBinding target = new BootstrapTargetBinding(
        plan.source().hbaseProfile().id(),
        plan.source().namespace(),
        plan.source().tableGroupId(),
        input.generation());
    BootstrapRegistryConfiguration registryConfiguration = new BootstrapRegistryConfiguration(
        "runtime-registry",
        "bootstrap_operations",
        "secret://test/runtime-registry",
        "env://TARGET_TABLE_DDL");
    BootstrapRegistryRecord active = BootstrapRegistryRecord
        .newRegistration(registryConfiguration, target, bootstrapPlan)
        .markTablesCreated()
        .markMetadataReady("sha256:" + "ab".repeat(32))
        .markActive();

    markBootstrapDescriptors(configuration, plan, target, bootstrapPlan, active);

    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(60))) {
      HBaseSystemRecordStore records = HBaseSystemRecordStore.open(
          provider, identity, plan.system(), scope).get(30, TimeUnit.SECONDS);
      ByteKey pinConfiguration = records.read(
          SystemRecordType.SNAPSHOT_PIN, SNAPSHOT_PIN_CONFIGURATION_ID, scope)
          .get(30, TimeUnit.SECONDS).orElseThrow();
      ByteKey pinInitialization = records.read(
          SystemRecordType.SNAPSHOT_PIN, SNAPSHOT_PIN_INITIALIZATION_ID, scope)
          .get(30, TimeUnit.SECONDS).orElseThrow();
      deleteSnapshotPinMarkers(configuration, plan);

      assertMissingActiveDoesNotRestorePins(provider, identity, plan, scope, records, target);

      assertEquals(HBaseSystemRecordStore.CreateResult.CREATED,
          records.createIfAbsent(SystemRecordType.SNAPSHOT_PIN,
              SNAPSHOT_PIN_CONFIGURATION_ID, pinConfiguration, scope)
              .get(30, TimeUnit.SECONDS));
      assertEquals(HBaseSystemRecordStore.CreateResult.CREATED,
          records.createIfAbsent(SystemRecordType.SNAPSHOT_PIN,
              SNAPSHOT_PIN_INITIALIZATION_ID, pinInitialization, scope)
              .get(30, TimeUnit.SECONDS));
      assertEquals(active, BootstrapActivationStore.publish(records, active, scope)
          .get(30, TimeUnit.SECONDS));

      TableGroupStores admitted = TableGroupStores.openConfigured(
          provider, identity, plan, PINS, scope, java.util.Optional.of(
              active.authControlBindingFingerprint())).get(30, TimeUnit.SECONDS);
      assertEquals(expectedClusterId, admitted.clusterId());
    }
    return active.authControlBindingFingerprint();
  }

  private static void markBootstrapDescriptors(
      org.apache.hadoop.conf.Configuration configuration, M3TableGroupPlan plan,
      BootstrapTargetBinding target, BootstrapPlan bootstrapPlan, BootstrapRegistryRecord active)
      throws IOException {
    try (Connection connection = ConnectionFactory.createConnection(configuration);
         Admin admin = connection.getAdmin()) {
      for (var table : plan.source().tables()) {
        TableName name = TableName.valueOf(plan.source().namespace(), table.tableName());
        var descriptor = admin.getDescriptor(name);
        admin.modifyTable(TableDescriptorBuilder.newBuilder(descriptor)
            .setValue("etcdhbase.bootstrap.format-version", "1")
            .setValue("etcdhbase.bootstrap.target-profile-id", target.targetProfileId())
            .setValue("etcdhbase.bootstrap.generation", Long.toString(target.generation()))
            .setValue("etcdhbase.bootstrap.plan-digest", bootstrapPlan.digest())
            .setValue("etcdhbase.bootstrap.operation-id", active.operationId())
            .build());
      }
    }
  }

  private static void assertMissingActiveDoesNotRestorePins(
      HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      M3TableGroupPlan plan, RequestScope scope, HBaseSystemRecordStore records,
      BootstrapTargetBinding target) throws Exception {
    CompletionException missingMarker = assertThrows(CompletionException.class,
        () -> TableGroupStores.openConfigured(provider, identity, plan, PINS, scope).join());
    Throwable rootCause = missingMarker;
    while (rootCause.getCause() != null) {
      rootCause = rootCause.getCause();
    }
    assertTrue(rootCause.getMessage().contains("bootstrap ACTIVE marker is missing"));
    assertTrue(BootstrapActivationStore.read(records, target, scope)
        .get(30, TimeUnit.SECONDS).isEmpty());
    assertTrue(records.read(SystemRecordType.SNAPSHOT_PIN,
        SNAPSHOT_PIN_CONFIGURATION_ID, scope).get(30, TimeUnit.SECONDS).isEmpty());
    assertTrue(records.read(SystemRecordType.SNAPSHOT_PIN,
        SNAPSHOT_PIN_INITIALIZATION_ID, scope).get(30, TimeUnit.SECONDS).isEmpty());
  }

  private static void deleteSnapshotPinMarkers(
      org.apache.hadoop.conf.Configuration configuration, M3TableGroupPlan plan)
      throws IOException {
    try (Connection connection = ConnectionFactory.createConnection(configuration);
         Table table = connection.getTable(plan.system().table())) {
      table.delete(new ArrayList<>(List.of(
          new Delete(plan.system().row(SystemRecordType.SNAPSHOT_PIN,
              SNAPSHOT_PIN_CONFIGURATION_ID)),
          new Delete(plan.system().row(SystemRecordType.SNAPSHOT_PIN,
              SNAPSHOT_PIN_INITIALIZATION_ID)))));
    }
  }

  private static void runTransactionLayout(TemporaryHBaseClusterProcess cluster, String file) throws Exception {
    var plan = plan(file, cluster.clientConfiguration().getInt("hbase.zookeeper.property.clientPort", -1));
    var authentication = new AuthenticationScope(plan.source().tableGroupId(), plan.source().hbaseProfile().id());
    try (var provider = new HBaseBackendIdentityProvider(plan.source().identityProviderId(), authentication,
            cluster.clientConfiguration(), HBaseAuthenticators.simpleDevelopment(),
            (connection, ignored) -> connection.getAdmin().listNamespaces().thenApply(names -> null),
            1, 1, Duration.ofSeconds(30));
         var credentials = new BackendCredentials("m3-runtime-fixture", new char[0])) {
      var identity = provider.authenticate(credentials, authentication).toCompletableFuture().get(30, TimeUnit.SECONDS);
      M3TableGroupInitializer.initializeFresh(plan, "sha256:" + plan.source().fingerprint(), identity, provider, PINS);
      var limits = new BudgetManager.Limits(6, 6, 8, 4, 8, 1L << 20, 512L << 20);
      var budgets = new BudgetManager(limits, Map.of(plan.source().tableGroupId(), limits), limits);
      try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30))) {
        M3TableGroupRuntime runtime;
        try (var startup = RequestScope.withTimeout(Duration.ofSeconds(30))) {
          runtime = M3TableGroupRuntime.open(plan, activation("1"), RESOURCES, provider, identity, budgets, scans, startup);
        }
        try {
          runTransactionProbe(runtime, plan);
        } finally {
          runtime.close();
          runtime.drained().get(30, TimeUnit.SECONDS);
        }
        var metrics = runtime.metrics();
        assertEquals(2, metrics.txnStages().get(RequestMetrics.TxnStage.QUEUE).count());
        assertEquals(4, metrics.txnStages().get(RequestMetrics.TxnStage.COMPARE_AND_PREPARE).count());
        assertEquals(1, metrics.txnStages().get(RequestMetrics.TxnStage.PUBLISH_AND_FINALIZE).count());
        assertEquals(2, metrics.txnStages().get(RequestMetrics.TxnStage.RESULT_RESOLUTION).count());
        assertEquals(4, metrics.txnStages().get(RequestMetrics.TxnStage.RESPONSE).count());
        assertTrue(metrics.txnOutputBytes() > 0);
        assertEquals(1, metrics.putStages().get(RequestMetrics.PutStage.QUEUE).count());
      }
      assertEquals(0, budgets.snapshot().reservedBytes());
      assertEquals(0, budgets.snapshot().allocatedBytes());
    }
  }

  private static void runTransactionProbe(M3TableGroupRuntime runtime, M3TableGroupPlan plan) throws Exception {
    try (Bootstrap server = Bootstrap.startConfigured(new RuntimeConfiguration.Listener(
        "m3-txn", "127.0.0.1", 0, plan.source().tableGroupId()), RESOURCES, runtime.kvService())) {
      var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.boundListener().port())
          .usePlaintext().build();
      try {
        assertFlatTransactionScenarios(channel);
      } finally {
        channel.shutdownNow();
        assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
      }
    }
  }

  private static void assertFlatTransactionScenarios(io.grpc.ManagedChannel channel) {
    var stub = KVGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS);
    var key = ByteString.copyFromUtf8("txn-key");
    var range = Rpc.RequestOp.newBuilder().setRequestRange(Rpc.RangeRequest.newBuilder().setKey(key)).build();
    var put = Rpc.RequestOp.newBuilder().setRequestPut(Rpc.PutRequest.newBuilder().setKey(key)
        .setValue(ByteString.copyFromUtf8("value"))).build();
    var absent = Rpc.Compare.newBuilder().setKey(key).setTarget(Rpc.Compare.CompareTarget.VERSION)
        .setResult(Rpc.Compare.CompareResult.EQUAL).setVersion(0).build();
    var first = stub.txn(Rpc.TxnRequest.newBuilder().addCompare(absent)
        .addSuccess(range).addSuccess(put).addSuccess(range).build());
    assertTrue(first.getSucceeded());
    assertEquals(2, first.getHeader().getRevision());
    assertEquals(0, first.getResponses(0).getResponseRange().getKvsCount());
    assertEquals(ByteString.copyFromUtf8("value"),
        first.getResponses(2).getResponseRange().getKvs(0).getValue());
    var unchanged = stub.txn(Rpc.TxnRequest.newBuilder().addCompare(absent)
        .addSuccess(put).addFailure(range).build());
    assertFalse(unchanged.getSucceeded());
    assertEquals(2, unchanged.getHeader().getRevision());
    assertEquals(ByteString.copyFromUtf8("value"),
        unchanged.getResponses(0).getResponseRange().getKvs(0).getValue());
    var readOnly = stub.txn(Rpc.TxnRequest.newBuilder().addSuccess(range).build());
    assertEquals(2, readOnly.getHeader().getRevision());
    assertEquals(ByteString.copyFromUtf8("value"),
        readOnly.getResponses(0).getResponseRange().getKvs(0).getValue());
    var rangeCompare = Rpc.Compare.newBuilder().setKey(ByteString.copyFromUtf8("txn"))
        .setRangeEnd(ByteString.copyFromUtf8("txo")).setTarget(Rpc.Compare.CompareTarget.VERSION)
        .setResult(Rpc.Compare.CompareResult.GREATER).setVersion(0).build();
    assertTrue(stub.txn(Rpc.TxnRequest.newBuilder().addCompare(rangeCompare)
        .addSuccess(range).build()).getSucceeded());
    assertEquals(3, stub.put(Rpc.PutRequest.newBuilder().setKey(key)
        .setValue(ByteString.copyFromUtf8("next")).build()).getHeader().getRevision());
  }

  private static void assertInsufficientRecoveryBudgetRollsBack(M3TableGroupPlan plan,
      HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity) throws Exception {
    var tooSmall = new BudgetManager.Limits(6, 0, 8, 4, 8, 0, 16L << 20);
    var budgets = new BudgetManager(tooSmall, Map.of(plan.source().tableGroupId(), tooSmall), tooSmall);
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30));
         var startup = RequestScope.withTimeout(Duration.ofSeconds(30))) {
      var failure = assertThrows(M3TableGroupRuntime.StartupException.class, () ->
          M3TableGroupRuntime.open(plan, activation("1"), RESOURCES, provider, identity, budgets, scans, startup));
      failure.cleanup().toCompletableFuture().get(30, TimeUnit.SECONDS);
      var diagnostic = RuntimeServer.failureDiagnostic(
          new IOException("M3 table-group activation failed: private path, address and credential", failure));
      assertTrue(diagnostic.startsWith("runtime server failed classes=[java.io.IOException,"
          + "io.etcdhbase.server.commit.M3TableGroupRuntime$StartupException"), diagnostic);
      assertTrue(diagnostic.endsWith("category=startup"), diagnostic);
      assertFalse(diagnostic.contains("private path"), diagnostic);
      assertTrue(RuntimeServer.failureDiagnostic(new CompletionException(failure))
          .endsWith("category=startup"));
      assertEquals(0, budgets.snapshot().reservedBytes());
      assertEquals(0, budgets.snapshot().allocatedBytes());
      try (var check = RequestScope.withTimeout(Duration.ofSeconds(10))) {
        var control = HBaseCommitControlStore.open(provider, identity, plan.system(), check).join();
        assertEquals(0, control.read(check).join().orElseThrow().state().ownerEpoch());
      }
    }
  }

  private static Rpc.PutResponse write(M3TableGroupPlan plan, HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity, BudgetManager budgets,
      M3RuntimeConfiguration activation, String value) throws Exception {
    try (var scans = new ScanScheduler(budgets, Duration.ofSeconds(30))) {
      M3TableGroupRuntime runtime;
      try (var startup = RequestScope.withTimeout(Duration.ofSeconds(30))) {
        runtime = M3TableGroupRuntime.open(plan, activation, RESOURCES, provider, identity, budgets, scans, startup);
      }
      try {
        try (Bootstrap server = Bootstrap.startConfigured(new RuntimeConfiguration.Listener(
            "m3-local", "127.0.0.1", 0, plan.source().tableGroupId()), RESOURCES, runtime.kvService())) {
          var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.boundListener().port())
              .usePlaintext().build();
          try {
            return KVGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS).put(
                Rpc.PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("m3-runtime-key"))
                    .setValue(ByteString.copyFromUtf8(value)).setPrevKv(true).build());
          } finally {
            channel.shutdownNow();
            assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
          }
        }
      } finally {
        runtime.close();
        runtime.drained().get(30, TimeUnit.SECONDS);
      }
    }
  }

  static void waitForLeaseExpiry(M3TableGroupPlan plan, HBaseBackendIdentityProvider provider,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity) throws Exception {
    try (var scope = RequestScope.withTimeout(Duration.ofSeconds(10))) {
      var control = HBaseCommitControlStore.open(provider, identity, plan.system(), scope).join();
      long deadline = control.read(scope).join().orElseThrow().state().ownerLeaseDeadlineEpochMillis();
      long remaining;
      while ((remaining = deadline - System.currentTimeMillis()) > 0) {
        Thread.sleep(Math.min(remaining, 100));
      }
    }
  }

  private static M3RuntimeConfiguration m4Activation(String memberId) throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "m4", "activation.json")));
    tree.put("member_id", memberId);
    return new M3RuntimeConfigurationLoader(M3RuntimeConfiguration.ActivationProfile.PUBLIC_TEST)
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
  }

  static M3RuntimeConfiguration activation(String memberId) {
    return new M3RuntimeConfiguration(memberId, 1500, 200, 30_000, 30_000,
        512L << 20, 1_572_864, 2, 16, 60_000);
  }

  static M3TableGroupPlan plan(String file, int port) throws Exception {
    return plan(file, port, 16);
  }

  static M3TableGroupPlan plan(String file, int port, int buckets) throws Exception {
    return plan(file, port, "m3_runtime_" + UUID.randomUUID().toString().replace("-", ""), buckets);
  }

  static M3TableGroupPlan plan(String file, int port, String namespace) throws Exception {
    return plan(file, port, namespace, 16);
  }

  static M3TableGroupPlan plan(String file, int port, String namespace, int buckets) throws Exception {
    return planWithNativeVersions(file, port, namespace, buckets, 0);
  }

  static M3TableGroupPlan planWithNativeVersions(
      String file, int port, String namespace, int buckets, int nativeVersions) throws Exception {
    var mapper = new ObjectMapper();
    ObjectNode tree = (ObjectNode) mapper.readTree(Files.readAllBytes(
        Path.of("..", "config", "examples", "j05", file)));
    ObjectNode backend = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    backend.put("namespace", namespace).put("quorum", "127.0.0.1").put("client_port", port);
    ObjectNode salt = (ObjectNode) tree.withArray("salt_profiles").get(0);
    String saltId = buckets == 16 ? "crc32-sixteen-buckets" : "crc32-" + buckets + "-buckets";
    salt.put("id", saltId).put("bucket_count", buckets);
    var splits = salt.putArray("split_keys_hex");
    for (int bucket = 1; bucket < buckets; bucket++) splits.add(String.format("%04x", bucket));
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("salt_profile_id", saltId);
    ((ObjectNode) group.get("system_table")).set("split_keys_hex", splits.deepCopy());
    for (var candidate : group.withArray("history_candidates")) {
      for (var table : candidate.withArray("tables")) {
        ((ObjectNode) table).set("split_keys_hex", splits.deepCopy());
        if (nativeVersions > 0
            && "NATIVE_CELL_VERSIONS".equals(candidate.path("history_layout").asText())) {
          ((ObjectNode) table.withArray("column_families").get(0))
              .put("max_versions", nativeVersions);
        }
      }
    }
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    var config = new InitializationConfigurationLoader()
        .load(new ByteArrayInputStream(mapper.writeValueAsBytes(tree)));
    return M3TableGroupPlan.from(TableGroupPlanFactory.create(config, "local", null));
  }
}
