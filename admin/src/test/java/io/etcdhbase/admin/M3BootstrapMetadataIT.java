package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.bootstrap.BootstrapAuthControlContext;
import io.etcdhbase.admin.bootstrap.BootstrapActivationStore;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecordCodec;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryTableContract;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryStore;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfiguration.AuthenticationMode;
import io.etcdhbase.core.bytes.ByteKey;
import io.etcdhbase.core.commit.CommitOwnerService;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.EventHistoryPinManager;
import io.etcdhbase.core.commit.EventHistoryRegistryUpgrade;
import io.etcdhbase.core.commit.SnapshotGcBoundary;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.commit.SnapshotPinManager;
import io.etcdhbase.core.commit.SystemRecordStore;
import io.etcdhbase.core.commit.SystemRecordType;
import io.etcdhbase.core.commit.TableGroupIdentityService;
import io.etcdhbase.core.lease.LeaseIdentity;
import io.etcdhbase.core.lease.LeaseRecordIdentity;
import io.etcdhbase.core.lease.LeaseState;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseConnectionFactory;
import io.etcdhbase.hbase.codec.LeaseStateMessages;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.storage.AuthControlBinding;
import io.etcdhbase.hbase.storage.HBaseAuthControlInitializer;
import io.etcdhbase.hbase.storage.HBaseAuthSessionStore;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.hbase.storage.HBaseSystemRecordStore;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.salt.HashSaltStrategy;
import io.etcdhbase.spi.salt.SaltProfile;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Verifies resumable J55 metadata installation against a disposable secure MiniCluster. */
@Timeout(300)
class M3BootstrapMetadataIT {
  private static final Duration TIMEOUT = Duration.ofMinutes(2);
  private static final SnapshotPinConfiguration PINS =
      new SnapshotPinConfiguration(2, 16, Duration.ofMinutes(4));
  private static final String REGISTRY_WRITER_CREDENTIAL = "secret://test/registry-writer";
  private static final String TARGET_DDL_CREDENTIAL = "env://TARGET_DDL_ADMIN";
  private static final String RUNTIME_DATA_CREDENTIAL = "env://RUNTIME_DATA";
  private static final String AUTH_CONTROL_PROVIDER_ID = "m5-auth-control";
  private static final String AUTH_CONTROL_ADMIN_PROVIDER_ID = "m5-auth-control-admin";
  private static final AuthenticationScope AUTH_CONTROL_SCOPE =
      new AuthenticationScope("m5-auth-control", "auth-control");

  @Test
  void resumesPartialMetadataAndPreservesExistingStateForBothLayouts() throws Exception {
    try (var cluster = TemporaryHBaseClusterProcess.startSecure()) {
      Configuration backend = cluster.clientConfiguration();
      backend.setInt("hbase.client.retries.number", 1);
      backend.setInt("hbase.rpc.timeout", 5000);
      backend.setInt("hbase.client.operation.timeout", 15_000);
      backend.setInt("hbase.client.meta.operation.timeout", 15_000);
      String realm = backend.get("etcdhbase.test.security.realm");
      try (var descriptorUser = KerberosUserContext.fromKeytab(
               "admin@" + realm,
               Path.of(backend.get("etcdhbase.test.security.admin.keytab")));
           var registryWriterUser = KerberosUserContext.fromKeytab(
               "keytab-user@" + realm,
               Path.of(backend.get("etcdhbase.test.security.user.keytab")));
           Connection descriptorConnection =
               ConnectionFactory.createConnection(backend, descriptorUser.user());
           Connection registryWriterConnection =
               ConnectionFactory.createConnection(backend, registryWriterUser.user())) {
        TableName registryTable = TableName.valueOf("m3_bootstrap_registry_" + token());
        provisionRegistryTable(descriptorConnection, registryWriterConnection, registryTable);
        BootstrapRegistryConfiguration registryConfiguration = new BootstrapRegistryConfiguration(
            "bootstrap-registry",
            registryTable.getNameAsString(),
            REGISTRY_WRITER_CREDENTIAL,
            TARGET_DDL_CREDENTIAL);

        for (String layout : List.of("history-table.json", "native-cell-versions.json")) {
          assertMetadataRecoveryForLayout(
              layout, backend, realm, descriptorConnection, registryWriterConnection,
              descriptorUser.user(), registryConfiguration);
        }
      }
    }
  }

  private static void assertMetadataRecoveryForLayout(
      String layout, Configuration backend, String realm, Connection descriptorConnection,
      Connection registryWriterConnection, User descriptorUser,
      BootstrapRegistryConfiguration registryConfiguration) throws Exception {
    PlanContext context = planContext(layout, backend);
    HBaseBootstrapRegistryStore registry = openRegistryStore(
        descriptorConnection, registryWriterConnection, registryConfiguration, context);
    BootstrapRegistryRecord requested = BootstrapRegistryRecord.newRegistration(
        registryConfiguration, context.target(), context.plan());
    String persistedOperationId = requested.operationId() + ":registry";
    BootstrapRegistryRecord registryClaim = new BootstrapRegistryRecord(
        requested.recordVersion(),
        requested.targetBinding(),
        requested.plan(),
        persistedOperationId,
        requested.phase(),
        requested.registryTableContract());
    BootstrapRegistryRecord claimed = registry.claim(registryClaim).storedRecord();
    assertEquals(persistedOperationId, claimed.operationId());
    assertEquals(BootstrapRegistryPhase.NEW, claimed.phase());

    try (var dataProvider = dataIdentityProvider(backend, context.source());
         var scope = RequestScope.withTimeout(TIMEOUT)) {
      var identity = activateAdminIdentity(dataProvider, backend, realm);
      assertThrows(IllegalStateException.class, () -> initializeMetadata(
          context, registryConfiguration, registry, identity, dataProvider));
      assertEquals(BootstrapRegistryPhase.NEW,
          registry.read(claimed.key()).orElseThrow().phase());

      M3TableGroupInitializer.BootstrapTablesResult tables = createTables(
          context, registryConfiguration, registry, backend, descriptorUser);
      assertEquals(BootstrapRegistryPhase.TABLES_CREATED, tables.phase());
      enableDeclaredCapabilities(descriptorConnection, context.physicalPlan());

      PartialMetadata partial = preparePartialMetadata(context, dataProvider, identity, scope);
      var initialized = initializeAndVerifyPartialMetadata(
          context, registryConfiguration, registry, dataProvider, identity, scope, tables, partial);
      var environment = new RecoveryEnvironment(
          backend, realm, context, registryConfiguration, registry, descriptorConnection);
      advanceMetadataAndVerifyRestart(environment, partial, initialized, claimed, tables, scope);
    }
  }

  private static void advanceMetadataAndVerifyRestart(
      RecoveryEnvironment environment, PartialMetadata partial, InitializedMetadata initialized,
      BootstrapRegistryRecord claimed, M3TableGroupInitializer.BootstrapTablesResult tables,
      RequestScope scope) throws Exception {
    PlanContext context = environment.context();
    HBaseSystemRecordStore records = partial.records();
    HBaseCommitControlStore control = partial.control();

    ControlSnapshot advancedControl = installAdvancedControlState(control, scope);
    var eventSelection = await(new EventHistoryRegistryUpgrade(
        records, control, context.pins(), Clock.systemUTC()).upgrade(
            new CommitOwnerService.OwnerToken(
                advancedControl.state().ownerInstance().orElseThrow(),
                advancedControl.state().ownerEpoch()),
            scope));
    EventHistoryPinManager selectedEventPins = eventSelection.registry();
    await(selectedEventPins.advanceRegistrationFloors(4, 2, scope));
    EventHistoryPinManager.Pin eventPin = await(selectedEventPins.register(
        new EventHistoryPinManager.Requirement(
            6, 3, ByteKey.copyOf(new byte[32]), Optional.empty(), Optional.empty()),
        scope));
    try {
      RecoverySnapshot snapshot = captureAdvancedSnapshot(
          context, partial, initialized, claimed, tables, selectedEventPins, scope);
      assertMetadataAfterRestart(
          environment, snapshot, initialized.conflictingPins(),
          initialized.conflictingPlan(), selectedEventPins);
    } finally {
      eventPin.close();
      await(eventPin.releaseCompletion().toCompletableFuture());
    }
  }

  private static RecoverySnapshot captureAdvancedSnapshot(
      PlanContext context, PartialMetadata partial, InitializedMetadata initialized,
      BootstrapRegistryRecord claimed, M3TableGroupInitializer.BootstrapTablesResult tables,
      EventHistoryPinManager selectedEventPins, RequestScope scope) throws Exception {
    HBaseSystemRecordStore records = partial.records();
    HBaseCommitControlStore control = partial.control();
    ByteKey leaseIdentity = LeaseRecordIdentity.stateVersion(73, 3);
    ByteKey leaseValue = LeaseStateMessages.encode(LeaseState.grant(
        new LeaseIdentity(73, 1),
        60,
        System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(10),
        3));
    assertEquals(SystemRecordStore.CreateResult.CREATED,
        await(records.createIfAbsent(
            SystemRecordType.LEASE_STATE, leaseIdentity, leaseValue, scope)));

    ControlSnapshot beforeRestart = await(control.read(scope)).orElseThrow();
    SnapshotGcBoundary kvBoundaryBeforeRestart = await(
        SnapshotPinManager.open(records, context.pins(), scope)
            .thenCompose(manager -> manager.readBoundary(scope)));
    SnapshotGcBoundary eventBoundaryBeforeRestart =
        await(selectedEventPins.readBoundary(scope));
    ByteKey selectedNamespace = beforeRestart.state().eventRegistryNamespace()
        .orElseThrow();
    assertEquals(CommitState.EVENT_REGISTRY_FORMAT_VERSION,
        beforeRestart.state().formatVersion());
    assertEquals(9, beforeRestart.state().publishedRevision());
    assertEquals(3, beforeRestart.state().publishedSequence());
    assertEquals(4, beforeRestart.state().compactRevision());
    assertTrue(beforeRestart.state().ownerLeaseDeadlineEpochMillis()
        > System.currentTimeMillis());
    assertEquals(1, eventBoundaryBeforeRestart.protections().size());

    return new RecoverySnapshot(
        claimed, tables, initialized.result(), beforeRestart, kvBoundaryBeforeRestart,
        eventBoundaryBeforeRestart, selectedNamespace, leaseIdentity, leaseValue);
  }

  private static PartialMetadata preparePartialMetadata(
      PlanContext context, HBaseBackendIdentityProvider dataProvider,
      AuthorizedBackendIdentity identity, RequestScope scope) throws Exception {
    HBaseSystemRecordStore records = await(HBaseSystemRecordStore.open(
        dataProvider, identity, context.physicalPlan().system(), scope));
    SnapshotPinManager kvPins = await(SnapshotPinManager.initializeFresh(
        records, context.pins(), scope));
    SnapshotGcBoundary initialKvBoundary =
        await(kvPins.advanceRegistrationFloors(4, 2, scope));
    EventHistoryPinManager baseEventPins = await(EventHistoryPinManager.initializeFresh(
        records, context.pins(), Clock.systemUTC(), scope));
    SnapshotGcBoundary initialEventBoundary =
        await(baseEventPins.advanceRegistrationFloors(3, 2, scope));
    long partialClusterId = await(
        new TableGroupIdentityService(records).initialize(scope));
    HBaseCommitControlStore control = await(HBaseCommitControlStore.open(
        dataProvider, identity, context.physicalPlan().system(), scope));
    assertTrue(await(control.read(scope)).isEmpty(),
        "the partial bootstrap intentionally has no control row yet");
    return new PartialMetadata(records, control, partialClusterId,
        initialKvBoundary, initialEventBoundary);
  }

  private static InitializedMetadata initializeAndVerifyPartialMetadata(
      PlanContext context, BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry, HBaseBackendIdentityProvider dataProvider,
      AuthorizedBackendIdentity identity, RequestScope scope,
      M3TableGroupInitializer.BootstrapTablesResult tables, PartialMetadata partial)
      throws Exception {
    HBaseSystemRecordStore records = partial.records();
    HBaseCommitControlStore control = partial.control();
    M3TableGroupInitializer.BootstrapMetadataResult initialized = initializeMetadata(
        context, registryConfiguration, registry, identity, dataProvider);
    assertEquals(tables.tables(), initialized.tables());
    assertEquals(tables.operationId(), initialized.operationId());
    assertEquals(tables.planDigest(), initialized.planDigest());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, initialized.phase());
    assertEquals(partial.clusterId(), initialized.clusterId());
    assertNotEquals(0, initialized.clusterId());
    assertTableRetryDoesNotOpenTarget(
        context, registryConfiguration, registry, tables, BootstrapRegistryPhase.TABLES_CREATED);

    ControlSnapshot initialControl = await(control.read(scope)).orElseThrow();
    assertEquals(CommitState.EVENT_INDEX_FORMAT_VERSION,
        initialControl.state().formatVersion());
    assertTrue(initialControl.state().supportsAuxiliaryRecords());
    assertTrue(initialControl.state().supportsLeaseBindings());
    assertTrue(initialControl.state().supportsLeaseExpiryCheckpoints());
    assertTrue(initialControl.state().supportsEventRevisionIndex());
    assertTrue(initialControl.state().eventRegistryNamespace().isEmpty(),
        "J55.2a leaves event-registry selection to the owner-fenced runtime upgrade");
    assertTrue(initialControl.state().ownerInstance().isEmpty());
    assertEquals(partial.kvBoundary(),
        await(SnapshotPinManager.open(records, context.pins(), scope)
            .thenCompose(manager -> manager.readBoundary(scope))));
    assertEquals(partial.eventBoundary(),
        await(EventHistoryPinManager.open(records, context.pins(), Clock.systemUTC(), scope)
            .thenCompose(manager -> manager.readBoundary(scope))));

    SnapshotPinConfiguration conflictingPins = new SnapshotPinConfiguration(
        PINS.shardCount() + 1, PINS.slotsPerShard(), PINS.leaseDuration());
    BootstrapPlan conflictingPlan = BootstrapPlan.create(
        context.physicalPlan(), conflictingPins, context.input());
    assertConflictingPlanPreservesControl(context, registryConfiguration, registry,
        dataProvider, identity, scope, control, initialControl, conflictingPins, conflictingPlan);
    return new InitializedMetadata(initialized, conflictingPins, conflictingPlan);
  }

  private static void assertConflictingPlanPreservesControl(
      PlanContext context, BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry, HBaseBackendIdentityProvider dataProvider,
      AuthorizedBackendIdentity identity, RequestScope scope, HBaseCommitControlStore control,
      ControlSnapshot initialControl,
      SnapshotPinConfiguration conflictingPins, BootstrapPlan conflictingPlan) throws Exception {
    assertThrows(IllegalStateException.class, () -> M3TableGroupInitializer
        .initializeBootstrapMetadata(
            context.physicalPlan(),
            conflictingPins,
            context.input(),
            conflictingPlan.digest(),
            registryConfiguration,
            registry,
            identity,
            dataProvider));
    assertArrayEquals(initialControl.comparisonToken(),
        await(control.read(scope)).orElseThrow().comparisonToken(),
        "a conflicting plan must fail before changing the control row");

  }

  private static void assertMetadataAfterRestart(
      RecoveryEnvironment environment, RecoverySnapshot snapshot,
      SnapshotPinConfiguration conflictingPins, BootstrapPlan conflictingPlan,
      EventHistoryPinManager selectedEventPins) throws Exception {
    Configuration backend = environment.backend();
    String realm = environment.realm();
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    M3TableGroupInitializer.BootstrapMetadataResult initialized = snapshot.initialized();
    ControlSnapshot beforeRestart = snapshot.beforeRestart();
    // A fresh provider models a restarted process with no initializer or store cache.
    try (var restartedProvider = dataIdentityProvider(backend, context.source());
         var restartedScope = RequestScope.withTimeout(TIMEOUT)) {
      var restartedIdentity = activateAdminIdentity(restartedProvider, backend, realm);
      M3TableGroupInitializer.BootstrapMetadataResult resumed = initializeMetadata(
          context,
          registryConfiguration,
          registry,
          restartedIdentity,
          restartedProvider);
      assertEquals(initialized.clusterId(), resumed.clusterId());
      assertEquals(initialized.operationId(), resumed.operationId());
      assertEquals(BootstrapRegistryPhase.TABLES_CREATED, resumed.phase());

      HBaseSystemRecordStore restartedRecords = await(HBaseSystemRecordStore.open(
          restartedProvider, restartedIdentity, context.physicalPlan().system(), restartedScope));
      HBaseCommitControlStore restartedControl = await(HBaseCommitControlStore.open(
          restartedProvider, restartedIdentity, context.physicalPlan().system(), restartedScope));
      var access = new RestartAccess(restartedProvider, restartedIdentity, restartedRecords,
          restartedControl, restartedScope);
      assertRestartedMetadataPreserved(environment, snapshot, access, selectedEventPins);

      assertThrows(IllegalStateException.class, () -> M3TableGroupInitializer
          .initializeBootstrapMetadata(
              context.physicalPlan(),
              conflictingPins,
              context.input(),
              conflictingPlan.digest(),
              registryConfiguration,
              registry,
              restartedIdentity,
              restartedProvider));
      assertArrayEquals(beforeRestart.comparisonToken(),
          await(restartedControl.read(restartedScope)).orElseThrow().comparisonToken());

      assertAuthControlAndActivation(environment, snapshot, access);
    }
  }

  private static void assertRestartedMetadataPreserved(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, RestartAccess access,
      EventHistoryPinManager selectedEventPins) throws Exception {
    PlanContext context = environment.context();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    M3TableGroupInitializer.BootstrapMetadataResult initialized = snapshot.initialized();
    ControlSnapshot beforeRestart = snapshot.beforeRestart();
    SnapshotGcBoundary kvBoundaryBeforeRestart = snapshot.kvBoundary();
    SnapshotGcBoundary eventBoundaryBeforeRestart = snapshot.eventBoundary();
    ByteKey selectedNamespace = snapshot.selectedNamespace();
    ByteKey leaseIdentity = snapshot.leaseIdentity();
    ByteKey leaseValue = snapshot.leaseValue();
    HBaseSystemRecordStore restartedRecords = access.records();
    HBaseCommitControlStore restartedControl = access.control();
    RequestScope restartedScope = access.scope();
    ControlSnapshot afterRestart = await(restartedControl.read(restartedScope)).orElseThrow();
    assertArrayEquals(beforeRestart.comparisonToken(), afterRestart.comparisonToken());
    assertEquals(selectedNamespace,
        afterRestart.state().eventRegistryNamespace().orElseThrow());
    assertEquals(initialized.clusterId(), await(new TableGroupIdentityService(
        restartedRecords).readExisting(restartedScope)));
    assertEquals(kvBoundaryBeforeRestart,
        await(SnapshotPinManager.open(
            restartedRecords, context.pins(), restartedScope)
            .thenCompose(manager -> manager.readBoundary(restartedScope))));
    EventHistoryPinManager reopenedEventPins = await(EventHistoryPinManager.openSelected(
        restartedRecords,
        restartedControl,
        context.pins(),
        Clock.systemUTC(),
        restartedScope));
    assertEquals(selectedEventPins.registryIdentity(), reopenedEventPins.registryIdentity());
    assertEquals(eventBoundaryBeforeRestart,
        await(reopenedEventPins.readBoundary(restartedScope)));
    assertEquals(leaseValue, await(restartedRecords.read(
        SystemRecordType.LEASE_STATE, leaseIdentity, restartedScope)).orElseThrow());
    BootstrapRegistryRecord persisted = registry.read(claimed.key()).orElseThrow();
    assertEquals(claimed.operationId(), persisted.operationId());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, persisted.phase());

  }

  private static void assertAuthControlAndActivation(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, RestartAccess access)
      throws Exception {
    Configuration backend = environment.backend();
    String realm = environment.realm();
    PlanContext context = environment.context();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    HBaseBackendIdentityProvider restartedProvider = access.provider();
    AuthorizedBackendIdentity restartedIdentity = access.identity();
    RequestScope restartedScope = access.scope();
    AuthControlBinding authBinding = new AuthControlBinding(
        TableName.valueOf("default", "m5_auth_" + token()),
        "milvus",
        new HashSaltStrategy(
            new SaltProfile(HashSaltStrategy.STRATEGY_ID, 1, 4, 2)));

    try (var authControlAdministratorProvider =
             authControlAdministratorIdentityProvider(backend);
         var authControlProvider = authControlIdentityProvider(backend)) {
      var authControlAdministratorIdentity = activateAuthControlIdentity(
          authControlAdministratorProvider, backend, realm);
      var authControlIdentity =
          activateAuthControlIdentity(authControlProvider, backend, realm);

      // Simulate an interruption after auth-table creation but before registry
      // progress. The auth-control profile administrator owns this DDL path.
      await(HBaseAuthControlInitializer.initializeOrVerify(
          authControlAdministratorProvider,
          authControlAdministratorIdentity,
          authBinding,
          restartedScope));
      assertEquals(BootstrapRegistryPhase.TABLES_CREATED,
          registry.read(claimed.key()).orElseThrow().phase());

      HBaseAuthSessionStore authStore = await(HBaseAuthSessionStore.open(
          authControlProvider, authControlIdentity, authBinding, restartedScope));
      assertTrue(await(authStore.readRegistry(restartedScope).toCompletableFuture()).isEmpty());

      var managementConnections = new ObservedConnectionFactory(restartedProvider);
      var authControlAdministratorConnections =
          new ObservedConnectionFactory(authControlAdministratorProvider);
      var authControlConnections = new ObservedConnectionFactory(authControlProvider);
      var authContext = bootstrapAuthControlContext(
          context,
          managementConnections,
          restartedIdentity,
          authControlAdministratorConnections,
          authControlAdministratorIdentity,
          authControlConnections,
          authControlIdentity,
          authBinding);
      assertAuthControlRecoveryAndActivation(environment, snapshot, access, authContext,
          managementConnections, authControlAdministratorConnections, authControlConnections);
    }
  }

  private static void assertAuthControlRecoveryAndActivation(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, RestartAccess access,
      BootstrapAuthControlContext authContext, ObservedConnectionFactory managementConnections,
      ObservedConnectionFactory authControlAdministratorConnections,
      ObservedConnectionFactory authControlConnections) throws Exception {
    BootstrapRegistryRecord claimed = snapshot.claimed();
    AuthorizedBackendIdentity authControlAdministratorIdentity =
        authContext.authControlAdministratorIdentity();
    AuthorizedBackendIdentity authControlIdentity = authContext.authControlIdentity();
    AuthControlBinding authBinding = authContext.binding();
    RequestScope restartedScope = access.scope();
    assertRejectsUntrustedIdentities(
        environment, claimed, authContext, managementConnections,
        authControlAdministratorConnections, authControlConnections);
    byte[] readyBytes = initializeAndVerifyAuthMetadata(
        environment, snapshot, authContext, managementConnections,
        authControlAdministratorConnections, authControlConnections);
    BootstrapRegistryRecordCodec recordCodec = new BootstrapRegistryRecordCodec();

    assertMismatchedAndMissingAuthControlRejected(
        environment, snapshot, access, authContext, recordCodec, readyBytes);

    await(HBaseAuthControlInitializer.initializeOrVerify(
        authControlAdministratorConnections,
        authControlAdministratorIdentity,
        authBinding,
        restartedScope));
    HBaseAuthSessionStore restoredAuthStore = await(HBaseAuthSessionStore.open(
        authControlConnections,
        authControlIdentity,
        authBinding,
        restartedScope));
    assertTrue(await(restoredAuthStore.readRegistry(restartedScope)
        .toCompletableFuture()).isEmpty());

    ActiveEvidence active = assertActivation(
        environment, snapshot, access, authContext, recordCodec, readyBytes);
    assertActiveAfterProcessRestart(
        environment, snapshot, authBinding, active.record(), active.bytes());
  }

  private static byte[] initializeAndVerifyAuthMetadata(
      RecoveryEnvironment environment, RecoverySnapshot snapshot,
      BootstrapAuthControlContext authContext, ObservedConnectionFactory managementConnections,
      ObservedConnectionFactory authControlAdministratorConnections,
      ObservedConnectionFactory authControlConnections) throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    M3TableGroupInitializer.BootstrapTablesResult tables = snapshot.tables();
    M3TableGroupInitializer.BootstrapMetadataResult initialized = snapshot.initialized();
    M3TableGroupInitializer.BootstrapMetadataReadyResult ready =
        M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            context.plan().digest(),
            registryConfiguration,
            registry,
            authContext);
    assertEquals(BootstrapRegistryPhase.METADATA_READY, ready.phase());
    assertTableRetryDoesNotOpenTarget(
        context, registryConfiguration, registry, tables, BootstrapRegistryPhase.METADATA_READY);
    assertEquals(initialized.operationId(), ready.operationId());
    assertEquals(initialized.clusterId(), ready.clusterId());
    assertEquals(authContext.authControlBindingFingerprint(),
        ready.authControlBindingFingerprint());
    assertTrue(managementConnections.connectionRequests() > 0,
        "business metadata must use the target management profile");
    assertTrue(authControlAdministratorConnections.connectionRequests() > 0,
        "auth-control descriptor checks must use the auth-control administrator");
    assertTrue(authControlConnections.connectionRequests() > 0,
        "auth-control records must use the auth-control service identity");

    BootstrapRegistryRecord persistedReady =
        registry.read(claimed.key()).orElseThrow();
    assertEquals(BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION,
        persistedReady.recordVersion());
    assertEquals(BootstrapRegistryPhase.METADATA_READY, persistedReady.phase());
    assertEquals(ready.authControlBindingFingerprint(),
        persistedReady.authControlBindingFingerprint());
    BootstrapRegistryRecordCodec recordCodec = new BootstrapRegistryRecordCodec();
    byte[] readyBytes = recordCodec.encode(persistedReady);

    M3TableGroupInitializer.BootstrapMetadataReadyResult repeated =
        M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            context.plan().digest(),
            registryConfiguration,
            registry,
            authContext);
    assertEquals(ready, repeated);
    assertArrayEquals(readyBytes, recordCodec.encode(
        registry.read(claimed.key()).orElseThrow()));

    return readyBytes;
  }

  private static ActiveEvidence assertActivation(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, RestartAccess access,
      BootstrapAuthControlContext authContext, BootstrapRegistryRecordCodec recordCodec,
      byte[] readyBytes) throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    M3TableGroupInitializer.BootstrapTablesResult tables = snapshot.tables();
    M3TableGroupInitializer.BootstrapMetadataResult initialized = snapshot.initialized();
    ControlSnapshot beforeRestart = snapshot.beforeRestart();
    SnapshotGcBoundary kvBoundaryBeforeRestart = snapshot.kvBoundary();
    SnapshotGcBoundary eventBoundaryBeforeRestart = snapshot.eventBoundary();
    ByteKey leaseIdentity = snapshot.leaseIdentity();
    ByteKey leaseValue = snapshot.leaseValue();
    HBaseSystemRecordStore restartedRecords = access.records();
    HBaseCommitControlStore restartedControl = access.control();
    RequestScope restartedScope = access.scope();
    assertReadyBeforeActivation(environment, snapshot, access, authContext, recordCodec, readyBytes);

    M3TableGroupInitializer.BootstrapActivationResult activated =
        M3TableGroupInitializer.resumeBootstrap(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            context.plan().digest(),
            registryConfiguration,
            registry,
            authContext);
    assertEquals(BootstrapRegistryPhase.ACTIVE, activated.phase());
    assertTableRetryDoesNotOpenTarget(
        context, registryConfiguration, registry, tables, BootstrapRegistryPhase.ACTIVE);
    assertEquals(initialized.clusterId(), activated.clusterId());
    BootstrapRegistryRecord persistedActive =
        registry.read(claimed.key()).orElseThrow();
    assertEquals(BootstrapRegistryRecord.ACTIVE_RECORD_VERSION,
        persistedActive.recordVersion());
    assertEquals(BootstrapRegistryPhase.ACTIVE, persistedActive.phase());
    assertEquals(activated.operationId(), persistedActive.operationId());
    assertEquals(Optional.of(persistedActive), await(BootstrapActivationStore.read(
        restartedRecords, context.target(), restartedScope)));
    byte[] activeBytes = recordCodec.encode(persistedActive);
    assertEquals(M3TableGroupInitializer.BootstrapActivationStatus.ACTIVE,
        M3TableGroupInitializer.statusBootstrap(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            registryConfiguration,
            registry,
            authContext).status());
    assertArrayEquals(beforeRestart.comparisonToken(),
        await(restartedControl.read(restartedScope)).orElseThrow().comparisonToken());
    assertEquals(kvBoundaryBeforeRestart, await(SnapshotPinManager.open(
        restartedRecords, context.pins(), restartedScope)
        .thenCompose(manager -> manager.readBoundary(restartedScope))));
    assertEquals(eventBoundaryBeforeRestart, await(EventHistoryPinManager.openSelected(
        restartedRecords,
        restartedControl,
        context.pins(),
        Clock.systemUTC(),
        restartedScope).thenCompose(manager -> manager.readBoundary(restartedScope))));
    assertEquals(leaseValue, await(restartedRecords.read(
        SystemRecordType.LEASE_STATE, leaseIdentity, restartedScope)).orElseThrow());

    return new ActiveEvidence(persistedActive, activeBytes);
  }

  private static void assertReadyBeforeActivation(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, RestartAccess access,
      BootstrapAuthControlContext authContext, BootstrapRegistryRecordCodec recordCodec,
      byte[] readyBytes) throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    HBaseSystemRecordStore restartedRecords = access.records();
    RequestScope restartedScope = access.scope();
    M3TableGroupInitializer.BootstrapStatusResult beforeActivation =
        M3TableGroupInitializer.statusBootstrap(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            registryConfiguration,
            registry,
            authContext);
    assertEquals(M3TableGroupInitializer.BootstrapActivationStatus.METADATA_READY,
        beforeActivation.status());
    assertEquals(BootstrapRegistryPhase.METADATA_READY,
        beforeActivation.registryPhase());
    assertTrue(await(BootstrapActivationStore.read(
        restartedRecords, context.target(), restartedScope)).isEmpty());
    assertArrayEquals(readyBytes, recordCodec.encode(
        registry.read(claimed.key()).orElseThrow()),
        "status must leave the external operation unchanged");

  }

  private static void assertRejectsUntrustedIdentities(
      RecoveryEnvironment environment, BootstrapRegistryRecord claimed,
      BootstrapAuthControlContext authContext, ObservedConnectionFactory managementConnections,
      ObservedConnectionFactory authControlAdministratorConnections,
      ObservedConnectionFactory authControlConnections) throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    AuthorizedBackendIdentity restartedIdentity = authContext.managementIdentity();
    AuthorizedBackendIdentity authControlAdministratorIdentity =
        authContext.authControlAdministratorIdentity();
    AuthorizedBackendIdentity authControlIdentity = authContext.authControlIdentity();
    AuthControlBinding authBinding = authContext.binding();
    AuthenticationScope managementScope = new AuthenticationScope(
        context.source().tableGroupId(), context.source().hbaseProfile().id());
    var wrongManagementContext = new BootstrapAuthControlContext(
        managementConnections,
        restartedIdentity,
        "wrong-management-provider",
        managementScope,
        authControlAdministratorConnections,
        authControlAdministratorIdentity,
        AUTH_CONTROL_ADMIN_PROVIDER_ID,
        authControlConnections,
        authControlIdentity,
        AUTH_CONTROL_PROVIDER_ID,
        AUTH_CONTROL_SCOPE,
        authBinding);
    assertThrows(io.etcdhbase.spi.identity.BackendIdentityException.class,
        () -> M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(), context.pins(), context.input(),
            context.plan().digest(), registryConfiguration, registry,
            wrongManagementContext));
    var wrongAuthScopeContext = new BootstrapAuthControlContext(
        managementConnections,
        restartedIdentity,
        context.source().identityProviderId(),
        managementScope,
        authControlAdministratorConnections,
        authControlAdministratorIdentity,
        AUTH_CONTROL_ADMIN_PROVIDER_ID,
        authControlConnections,
        authControlIdentity,
        AUTH_CONTROL_PROVIDER_ID,
        new AuthenticationScope("wrong-auth-control", "auth-control"),
        authBinding);
    assertThrows(io.etcdhbase.spi.identity.BackendIdentityException.class,
        () -> M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(), context.pins(), context.input(),
            context.plan().digest(), registryConfiguration, registry,
            wrongAuthScopeContext));
    var wrongAuthControlAdministratorContext = new BootstrapAuthControlContext(
        managementConnections,
        restartedIdentity,
        context.source().identityProviderId(),
        managementScope,
        authControlAdministratorConnections,
        authControlAdministratorIdentity,
        "wrong-auth-control-admin-provider",
        authControlConnections,
        authControlIdentity,
        AUTH_CONTROL_PROVIDER_ID,
        AUTH_CONTROL_SCOPE,
        authBinding);
    assertThrows(io.etcdhbase.spi.identity.BackendIdentityException.class,
        () -> M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(), context.pins(), context.input(),
            context.plan().digest(), registryConfiguration, registry,
            wrongAuthControlAdministratorContext));
    assertEquals(0, managementConnections.connectionRequests());
    assertEquals(0, authControlAdministratorConnections.connectionRequests());
    assertEquals(0, authControlConnections.connectionRequests());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED,
        registry.read(claimed.key()).orElseThrow().phase());
  }

  private static void assertMismatchedAndMissingAuthControlRejected(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, RestartAccess access,
      BootstrapAuthControlContext authContext, BootstrapRegistryRecordCodec recordCodec,
      byte[] readyBytes) throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    ControlSnapshot beforeRestart = snapshot.beforeRestart();
    SnapshotGcBoundary kvBoundaryBeforeRestart = snapshot.kvBoundary();
    SnapshotGcBoundary eventBoundaryBeforeRestart = snapshot.eventBoundary();
    ByteKey leaseIdentity = snapshot.leaseIdentity();
    ByteKey leaseValue = snapshot.leaseValue();
    AuthorizedBackendIdentity restartedIdentity = access.identity();
    HBaseSystemRecordStore restartedRecords = access.records();
    HBaseCommitControlStore restartedControl = access.control();
    RequestScope restartedScope = access.scope();
    HBaseConnectionFactory managementConnections = authContext.managementConnections();
    HBaseConnectionFactory authControlAdministratorConnections =
        authContext.authControlAdministratorConnections();
    AuthorizedBackendIdentity authControlAdministratorIdentity =
        authContext.authControlAdministratorIdentity();
    HBaseConnectionFactory authControlConnections = authContext.authControlConnections();
    AuthorizedBackendIdentity authControlIdentity = authContext.authControlIdentity();
    AuthControlBinding authBinding = authContext.binding();
    AuthControlBinding wrongBinding = new AuthControlBinding(
        authBinding.table(), "other-domain",
        new HashSaltStrategy(
            new SaltProfile(HashSaltStrategy.STRATEGY_ID, 1, 4, 2)));
    var wrongAuthContext = bootstrapAuthControlContext(
        context,
        managementConnections,
        restartedIdentity,
        authControlAdministratorConnections,
        authControlAdministratorIdentity,
        authControlConnections,
        authControlIdentity,
        wrongBinding);
    assertNotEquals(authContext.authControlBindingFingerprint(),
        wrongAuthContext.authControlBindingFingerprint());
    assertThrows(IllegalStateException.class,
        () -> M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            context.plan().digest(),
            registryConfiguration,
            registry,
            wrongAuthContext));
    assertArrayEquals(readyBytes, recordCodec.encode(
        registry.read(claimed.key()).orElseThrow()));
    assertArrayEquals(beforeRestart.comparisonToken(),
        await(restartedControl.read(restartedScope)).orElseThrow().comparisonToken());
    assertEquals(kvBoundaryBeforeRestart, await(SnapshotPinManager.open(
        restartedRecords, context.pins(), restartedScope)
        .thenCompose(manager -> manager.readBoundary(restartedScope))));
    assertEquals(eventBoundaryBeforeRestart, await(EventHistoryPinManager.openSelected(
        restartedRecords,
        restartedControl,
        context.pins(),
        Clock.systemUTC(),
        restartedScope).thenCompose(manager -> manager.readBoundary(restartedScope))));
    assertEquals(leaseValue, await(restartedRecords.read(
        SystemRecordType.LEASE_STATE, leaseIdentity, restartedScope)).orElseThrow());
    assertMissingAuthControlNotRecreated(environment, snapshot, authContext, recordCodec, readyBytes);
  }

  private static void assertMissingAuthControlNotRecreated(
      RecoveryEnvironment environment, RecoverySnapshot snapshot,
      BootstrapAuthControlContext authContext, BootstrapRegistryRecordCodec recordCodec,
      byte[] readyBytes) throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    BootstrapRegistryRecord claimed = snapshot.claimed();
    AuthControlBinding authBinding = authContext.binding();
    Connection descriptorConnection = environment.descriptorConnection();
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.disableTable(authBinding.table());
      admin.deleteTable(authBinding.table());
      assertFalse(admin.tableExists(authBinding.table()));
    }
    assertThrows(
        M3TableGroupInitializer.BootstrapMetadataReadyInitializationException.class,
        () -> M3TableGroupInitializer.initializeBootstrapMetadataAndAuthControl(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            context.plan().digest(),
            registryConfiguration,
            registry,
            authContext));
    try (Admin admin = descriptorConnection.getAdmin()) {
      assertFalse(admin.tableExists(authBinding.table()),
          "a METADATA_READY retry must not recreate missing auth-control storage");
    }
    assertArrayEquals(readyBytes, recordCodec.encode(
        registry.read(claimed.key()).orElseThrow()));
  }

  private static M3TableGroupInitializer.BootstrapMetadataResult initializeMetadata(
      PlanContext context,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      io.etcdhbase.spi.identity.AuthorizedBackendIdentity identity,
      HBaseBackendIdentityProvider connections)
      throws Exception {
    return M3TableGroupInitializer.initializeBootstrapMetadata(
        context.physicalPlan(),
        context.pins(),
        context.input(),
        context.plan().digest(),
        registryConfiguration,
        registry,
        identity,
        connections);
  }

  private static void assertActiveAfterProcessRestart(
      RecoveryEnvironment environment, RecoverySnapshot snapshot, AuthControlBinding authBinding,
      BootstrapRegistryRecord expectedActive, byte[] expectedActiveBytes) throws Exception {
    Configuration backend = environment.backend();
    String realm = environment.realm();
    PlanContext context = environment.context();
    try (var connections = dataIdentityProvider(backend, context.source());
         var scope = RequestScope.withTimeout(TIMEOUT);
         var authControlAdministratorProvider = authControlAdministratorIdentityProvider(backend);
         var authControlProvider = authControlIdentityProvider(backend)) {
      var identity = activateAdminIdentity(connections, backend, realm);
      var authControlAdministratorIdentity =
          activateAuthControlIdentity(authControlAdministratorProvider, backend, realm);
      var authControlIdentity = activateAuthControlIdentity(authControlProvider, backend, realm);
      var managementConnections = new ObservedConnectionFactory(connections);
      var authControlAdministratorConnections =
          new ObservedConnectionFactory(authControlAdministratorProvider);
      var authControlConnections = new ObservedConnectionFactory(authControlProvider);
      BootstrapAuthControlContext authContext = bootstrapAuthControlContext(
          context,
          managementConnections,
          identity,
          authControlAdministratorConnections,
          authControlAdministratorIdentity,
          authControlConnections,
          authControlIdentity,
          authBinding);

      assertActiveStatusAndResume(
          environment, authContext, expectedActive, expectedActiveBytes,
          snapshot.initialized().clusterId());
      assertPersistedStateAfterRestart(context, snapshot, expectedActive, connections, identity, scope);
    }
  }

  private static void assertActiveStatusAndResume(
      RecoveryEnvironment environment, BootstrapAuthControlContext authContext,
      BootstrapRegistryRecord expectedActive, byte[] expectedActiveBytes, long expectedClusterId)
      throws Exception {
    PlanContext context = environment.context();
    BootstrapRegistryConfiguration registryConfiguration = environment.registryConfiguration();
    HBaseBootstrapRegistryStore registry = environment.registry();
    M3TableGroupInitializer.BootstrapStatusResult status =
        M3TableGroupInitializer.statusBootstrap(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            registryConfiguration,
            registry,
            authContext);
    assertEquals(M3TableGroupInitializer.BootstrapActivationStatus.ACTIVE, status.status());
    assertEquals(BootstrapRegistryPhase.ACTIVE, status.registryPhase());
    assertEquals(expectedActive.operationId(), status.operationId());

    assertArrayEquals(
        expectedActiveBytes,
        new BootstrapRegistryRecordCodec().encode(
            registry.read(expectedActive.key()).orElseThrow()));
    M3TableGroupInitializer.BootstrapActivationResult resumed =
        M3TableGroupInitializer.resumeBootstrap(
            context.physicalPlan(),
            context.pins(),
            context.input(),
            context.plan().digest(),
            registryConfiguration,
            registry,
            authContext);
    assertEquals(expectedActive.operationId(), resumed.operationId());
    assertEquals(expectedActive.plan().digest(), resumed.planDigest());
    assertEquals(expectedClusterId, resumed.clusterId());
    assertArrayEquals(
        expectedActiveBytes,
        new BootstrapRegistryRecordCodec().encode(
            registry.read(expectedActive.key()).orElseThrow()));

  }

  private static void assertPersistedStateAfterRestart(
      PlanContext context, RecoverySnapshot snapshot, BootstrapRegistryRecord expectedActive,
      HBaseBackendIdentityProvider connections, AuthorizedBackendIdentity identity,
      RequestScope scope) throws Exception {
    HBaseSystemRecordStore records = await(HBaseSystemRecordStore.open(
        connections, identity, context.physicalPlan().system(), scope));
    assertEquals(Optional.of(expectedActive), await(BootstrapActivationStore.read(
        records, context.target(), scope)));
    HBaseCommitControlStore control = await(HBaseCommitControlStore.open(
        connections, identity, context.physicalPlan().system(), scope));
    ControlSnapshot afterRestart = await(control.read(scope)).orElseThrow();
    assertArrayEquals(snapshot.beforeRestart().comparisonToken(), afterRestart.comparisonToken());
    assertEquals(snapshot.selectedNamespace(),
        afterRestart.state().eventRegistryNamespace().orElseThrow());
    assertEquals(snapshot.initialized().clusterId(),
        await(new TableGroupIdentityService(records).readExisting(scope)));
    assertEquals(snapshot.kvBoundary(), await(SnapshotPinManager.open(
        records, context.pins(), scope).thenCompose(manager -> manager.readBoundary(scope))));
    EventHistoryPinManager eventPins = await(EventHistoryPinManager.openSelected(
        records, control, context.pins(), Clock.systemUTC(), scope));
    assertEquals(snapshot.eventBoundary(), await(eventPins.readBoundary(scope)));
    assertEquals(snapshot.leaseValue(), await(records.read(
        SystemRecordType.LEASE_STATE, snapshot.leaseIdentity(), scope)).orElseThrow());
  }

  private static ControlSnapshot installAdvancedControlState(
      HBaseCommitControlStore control, RequestScope scope) throws Exception {
    ControlSnapshot observed = await(control.read(scope)).orElseThrow();
    CommitState previous = observed.state();
    CommitState advanced = CommitState.restore(
        previous.formatVersion(),
        previous.profileFingerprint(),
        Optional.of("bootstrap-owner"),
        7,
        System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(30),
        previous.stateVersion() + 1,
        3,
        9,
        3,
        9,
        Optional.empty(),
        4,
        previous.eventRegistryNamespace(),
        previous.pendingEventRegistryNamespace(),
        previous.eventRegistryAttempts());
    assertTrue(await(control.compareAndSet(observed, advanced, scope)));
    return await(control.read(scope)).orElseThrow();
  }

  private static void enableDeclaredCapabilities(
      Connection descriptorConnection, M3TableGroupPlan plan) throws Exception {
    var binding = plan.system();
    try (Admin admin = descriptorConnection.getAdmin()) {
      TableDescriptor descriptor = binding.withAuxiliaryCapability(
          admin.getDescriptor(binding.table()));
      descriptor = binding.withLeaseBindingCapability(descriptor);
      descriptor = binding.withLeaseExpiryCheckpointCapability(descriptor);
      descriptor = binding.withEventRevisionIndexCapability(descriptor);
      descriptor = binding.withCompactionCapability(descriptor);
      admin.modifyTable(descriptor);
      TableDescriptor installed = admin.getDescriptor(binding.table());
      assertTrue(binding.supportsEventRevisionIndex(installed));
      assertTrue(binding.supportsCompaction(installed));
    }
  }

  private static HBaseBootstrapRegistryStore openRegistryStore(
      Connection descriptorConnection,
      Connection registryWriterConnection,
      BootstrapRegistryConfiguration configuration,
      PlanContext context)
      throws IOException {
    try (Admin descriptorReader = descriptorConnection.getAdmin()) {
      return HBaseBootstrapRegistryStore.open(
          descriptorReader,
          registryWriterConnection,
          configuration,
          context.target());
    }
  }

  private static M3TableGroupInitializer.BootstrapTablesResult createTables(
      PlanContext context,
      BootstrapRegistryConfiguration registryConfiguration,
      HBaseBootstrapRegistryStore registry,
      Configuration backend,
      User targetDdlUser)
      throws Exception {
    return M3TableGroupInitializer.bootstrapTables(
        context.physicalPlan(),
        context.pins(),
        context.input(),
        context.plan().digest(),
        registryConfiguration,
        registry,
        (credentialReference, profile) -> {
          assertEquals(TARGET_DDL_CREDENTIAL, credentialReference);
          assertEquals(context.source().hbaseProfile().id(), profile.id());
          return ConnectionFactory.createAsyncConnection(backend, targetDdlUser);
        });
  }

  private static void assertTableRetryDoesNotOpenTarget(
      PlanContext context,
      BootstrapRegistryConfiguration configuration,
      HBaseBootstrapRegistryStore registry,
      M3TableGroupInitializer.BootstrapTablesResult original,
      BootstrapRegistryPhase phase) throws Exception {
    var retried = M3TableGroupInitializer.bootstrapTables(
        context.physicalPlan(), context.pins(), context.input(), context.plan().digest(),
        configuration, registry,
        (credentialReference, profile) -> {
          throw new AssertionError("an advanced bootstrap must not open the target DDL connection");
        });
    assertEquals(original.tables(), retried.tables());
    assertEquals(original.operationId(), retried.operationId());
    assertEquals(original.planDigest(), retried.planDigest());
    assertEquals(phase, retried.phase());
  }

  private static void provisionRegistryTable(
      Connection descriptorConnection,
      Connection registryWriterConnection,
      TableName tableName)
      throws Exception {
    BootstrapRegistryTableContract contract = BootstrapRegistryTableContract.required();
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(tableName)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(contract.family()))
            .setMaxVersions(contract.maxVersions())
            .setTimeToLive(HConstants.FOREVER)
            .build())
        .setDurability(Durability.valueOf(contract.durability()))
        .build();
    Permission cellPermission = Permission.newBuilder(tableName)
        .withFamily(Bytes.toBytes(contract.family()))
        .withQualifier(Bytes.toBytes(contract.qualifier()))
        .withActions(Permission.Action.READ, Permission.Action.WRITE)
        .build();
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.createTable(descriptor);
      admin.grant(new UserPermission("keytab-user", cellPermission), false);
    }
    awaitPermission(registryWriterConnection, cellPermission);
  }

  private static void awaitPermission(Connection connection, Permission permission)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    try (Admin admin = connection.getAdmin()) {
      while (System.nanoTime() < deadline) {
        if (List.of(true).equals(admin.hasUserPermissions(List.of(permission)))) return;
        Thread.sleep(50);
      }
    }
    throw new IllegalStateException("MiniCluster registry ACL did not become visible");
  }

  private static HBaseBackendIdentityProvider dataIdentityProvider(
      Configuration backend, TableGroupInitializationPlan source) {
    AuthenticationScope authScope = new AuthenticationScope(
        source.tableGroupId(), source.hbaseProfile().id());
    return new HBaseBackendIdentityProvider(
        source.identityProviderId(),
        authScope,
        backend,
        HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().getClusterMetrics()
            .thenApply(metrics -> {
              assertNotNull(metrics.getHBaseVersion());
              return null;
            }),
        1,
        1,
        Duration.ofSeconds(30));
  }

  private static io.etcdhbase.spi.identity.AuthorizedBackendIdentity activateAdminIdentity(
      HBaseBackendIdentityProvider provider, Configuration backend, String realm)
      throws Exception {
    return await(provider.activateTrusted(() -> KerberosUserContext.fromKeytab(
        "admin@" + realm,
        Path.of(backend.get("etcdhbase.test.security.admin.keytab")))).toCompletableFuture());
  }

  private static HBaseBackendIdentityProvider authControlAdministratorIdentityProvider(
      Configuration backend) {
    return authControlIdentityProvider(AUTH_CONTROL_ADMIN_PROVIDER_ID, backend);
  }

  private static HBaseBackendIdentityProvider authControlIdentityProvider(
      Configuration backend) {
    return authControlIdentityProvider(AUTH_CONTROL_PROVIDER_ID, backend);
  }

  private static HBaseBackendIdentityProvider authControlIdentityProvider(
      String providerId, Configuration backend) {
    return new HBaseBackendIdentityProvider(
        providerId,
        AUTH_CONTROL_SCOPE,
        backend,
        HBaseAuthenticators.kerberosPassword(),
        (connection, ignored) -> connection.getAdmin().getClusterMetrics().thenApply(metrics -> {
          assertNotNull(metrics.getHBaseVersion());
          return null;
        }),
        1,
        1,
        Duration.ofSeconds(30));
  }

  private static io.etcdhbase.spi.identity.AuthorizedBackendIdentity activateAuthControlIdentity(
      HBaseBackendIdentityProvider provider, Configuration backend, String realm)
      throws Exception {
    // Bootstrap activates a trusted service identity; no client Authenticate/login is involved.
    return await(provider.activateTrusted(() -> KerberosUserContext.fromKeytab(
        "admin@" + realm,
        Path.of(backend.get("etcdhbase.test.security.admin.keytab")))).toCompletableFuture());
  }

  private static BootstrapAuthControlContext bootstrapAuthControlContext(
      PlanContext context,
      HBaseConnectionFactory managementConnections,
      AuthorizedBackendIdentity managementIdentity,
      HBaseConnectionFactory authControlAdministratorConnections,
      AuthorizedBackendIdentity authControlAdministratorIdentity,
      HBaseConnectionFactory authControlConnections,
      AuthorizedBackendIdentity authControlIdentity,
      AuthControlBinding binding) {
    return new BootstrapAuthControlContext(
        managementConnections,
        managementIdentity,
        context.source().identityProviderId(),
        new AuthenticationScope(
            context.source().tableGroupId(), context.source().hbaseProfile().id()),
        authControlAdministratorConnections,
        authControlAdministratorIdentity,
        AUTH_CONTROL_ADMIN_PROVIDER_ID,
        authControlConnections,
        authControlIdentity,
        AUTH_CONTROL_PROVIDER_ID,
        AUTH_CONTROL_SCOPE,
        binding);
  }

  private static PlanContext planContext(String layout, Configuration backend) throws Exception {
    String namespace = "m3_boot_" + token();
    ObjectNode tree = InitializationFixtures.example(layout, namespace);
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("hbase_profile_id", "target-data");
    group.put("identity_provider_id", "runtime-data");
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("id", "target-data");
    profile.put("authentication_mode", AuthenticationMode.CREDENTIAL_REFERENCE.name());
    profile.put("credential_reference", RUNTIME_DATA_CREDENTIAL);
    profile.put("quorum", backend.get("hbase.zookeeper.quorum"));
    profile.put("client_port", backend.getInt("hbase.zookeeper.property.clientPort", -1));
    TableGroupInitializationPlan source = TableGroupPlanFactory.create(
        InitializationFixtures.load(tree), "local", null);
    M3TableGroupPlan physicalPlan = M3TableGroupPlan.from(source);
    SnapshotPinConfiguration pins = new SnapshotPinConfiguration(
        PINS.shardCount(), PINS.slotsPerShard(), PINS.leaseDuration());
    BootstrapPlanInput input = new BootstrapPlanInput(
        BootstrapPlanInput.CURRENT_SCHEMA_VERSION, "metadata-" + token(), 7);
    BootstrapPlan plan = BootstrapPlan.create(physicalPlan, pins, input);
    var target = new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), input.generation());
    return new PlanContext(source, physicalPlan, pins, input, plan, target);
  }

  private static <T> T await(CompletableFuture<T> future) throws Exception {
    return future.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
  }

  private static String token() {
    return UUID.randomUUID().toString().replace("-", "");
  }

  private static final class ObservedConnectionFactory implements HBaseConnectionFactory {
    private final HBaseConnectionFactory delegate;
    private final AtomicInteger connectionRequests = new AtomicInteger();

    private ObservedConnectionFactory(HBaseConnectionFactory delegate) {
      this.delegate = delegate;
    }

    @Override
    public CompletionStage<AsyncConnection> connectionFor(AuthorizedBackendIdentity identity) {
      connectionRequests.incrementAndGet();
      return delegate.connectionFor(identity);
    }

    int connectionRequests() {
      return connectionRequests.get();
    }

    @Override
    public void close() {
      delegate.close();
    }
  }

  private record PartialMetadata(
      HBaseSystemRecordStore records, HBaseCommitControlStore control, long clusterId,
      SnapshotGcBoundary kvBoundary, SnapshotGcBoundary eventBoundary) {}

  private record InitializedMetadata(
      M3TableGroupInitializer.BootstrapMetadataResult result,
      SnapshotPinConfiguration conflictingPins, BootstrapPlan conflictingPlan) {}

  private record RecoveryEnvironment(
      Configuration backend, String realm, PlanContext context,
      BootstrapRegistryConfiguration registryConfiguration, HBaseBootstrapRegistryStore registry,
      Connection descriptorConnection) {}

  private record RecoverySnapshot(
      BootstrapRegistryRecord claimed, M3TableGroupInitializer.BootstrapTablesResult tables,
      M3TableGroupInitializer.BootstrapMetadataResult initialized, ControlSnapshot beforeRestart,
      SnapshotGcBoundary kvBoundary, SnapshotGcBoundary eventBoundary, ByteKey selectedNamespace,
      ByteKey leaseIdentity, ByteKey leaseValue) {}

  private record ActiveEvidence(BootstrapRegistryRecord record, byte[] bytes) {}

  private record RestartAccess(
      HBaseBackendIdentityProvider provider, AuthorizedBackendIdentity identity,
      HBaseSystemRecordStore records, HBaseCommitControlStore control, RequestScope scope) {}

  private record PlanContext(
      TableGroupInitializationPlan source,
      M3TableGroupPlan physicalPlan,
      SnapshotPinConfiguration pins,
      BootstrapPlanInput input,
      BootstrapPlan plan,
      io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding target) {}
}
