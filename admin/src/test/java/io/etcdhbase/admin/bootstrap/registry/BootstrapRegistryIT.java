package io.etcdhbase.admin.bootstrap.registry;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.BootstrapPlan;
import io.etcdhbase.admin.M3TableGroupInitializer;
import io.etcdhbase.admin.M3TableGroupPlan;
import io.etcdhbase.admin.TableGroupPlanFactory;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.admin.config.InitializationConfigurationLoader;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

/** Exercises registry CAS, exact recovery, descriptor validation and ACLs on real HBase servers. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(300)
class BootstrapRegistryIT {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final byte[] FAMILY = Bytes.toBytes("b");
  private static final byte[] QUALIFIER = Bytes.toBytes("r");
  private static final byte[] DATA_FAMILY = Bytes.toBytes("d");
  private static final byte[] DATA_QUALIFIER = Bytes.toBytes("value");
  private static final byte[] DATA_ROW = Bytes.toBytes("registry-scope-probe");
  private static final byte[] DATA_VALUE = Bytes.toBytes("runtime-data-only");

  private final Set<TableName> ownedTables = new LinkedHashSet<>();
  private TemporaryHBaseClusterProcess cluster;
  private Configuration clusterConfiguration;
  private String realm;
  private KerberosUserContext descriptorUser;
  private KerberosUserContext registryWriterUser;
  private KerberosUserContext dataUser;
  private Connection descriptorConnection;
  private Connection registryWriterConnection;
  private Connection dataConnection;

  @BeforeAll
  void startSecureMiniClusterAndAuthenticateSeparatedIdentities() throws Exception {
    cluster = TemporaryHBaseClusterProcess.startSecure();
    clusterConfiguration = cluster.clientConfiguration();
    clusterConfiguration.setInt("hbase.client.retries.number", 1);
    clusterConfiguration.setInt("hbase.rpc.timeout", 5000);
    clusterConfiguration.setInt("hbase.client.operation.timeout", 15_000);
    clusterConfiguration.setInt("hbase.client.meta.operation.timeout", 15_000);
    realm = clusterConfiguration.get("etcdhbase.test.security.realm");

    descriptorUser =
        KerberosUserContext.fromKeytab(
            "admin@" + realm,
            Path.of(clusterConfiguration.get("etcdhbase.test.security.admin.keytab")));
    registryWriterUser =
        KerberosUserContext.fromKeytab(
            "keytab-user@" + realm,
            Path.of(clusterConfiguration.get("etcdhbase.test.security.user.keytab")));
    dataUser =
        KerberosUserContext.fromTicketCache(
            "alice@" + realm,
            Path.of(clusterConfiguration.get("etcdhbase.test.security.ticket.cache")));

    descriptorConnection =
        ConnectionFactory.createConnection(clusterConfiguration, descriptorUser.user());
    registryWriterConnection =
        ConnectionFactory.createConnection(clusterConfiguration, registryWriterUser.user());
    dataConnection = ConnectionFactory.createConnection(clusterConfiguration, dataUser.user());
    try (Admin admin = descriptorConnection.getAdmin()) {
      assertEquals("kerberos", clusterConfiguration.get("hbase.security.authentication"));
      assertTrue(clusterConfiguration.getBoolean("hbase.security.authorization", false));
      assertTrue(admin.getClusterMetrics().getHBaseVersion() != null);
    }
  }

  @AfterEach
  void removeOnlyTablesCreatedByThisTest() throws Exception {
    try (Admin admin = descriptorConnection.getAdmin()) {
      for (TableName table : ownedTables) {
        removeTableIfPresent(admin, table);
      }
    }
    ownedTables.clear();
  }

  private static void removeTableIfPresent(Admin admin, TableName table) throws IOException {
    if (!admin.tableExists(table)) {
      return;
    }
    if (admin.isTableEnabled(table)) {
      admin.disableTable(table);
    }
    admin.deleteTable(table);
  }

  @AfterAll
  void closeIdentitiesAndStopMiniCluster() throws Exception {
    Exception failure = null;
    for (AutoCloseable resource :
        new AutoCloseable[] {
          dataConnection,
          registryWriterConnection,
          descriptorConnection,
          dataUser,
          registryWriterUser,
          descriptorUser
        }) {
      if (resource == null) {
        continue;
      }
      try {
        resource.close();
      } catch (Exception closeFailure) {
        if (failure == null) {
          failure = closeFailure;
        } else {
          failure.addSuppressed(closeFailure);
        }
      }
    }
    try {
      if (cluster != null) {
        cluster.close();
      }
    } catch (Exception closeFailure) {
      if (failure == null) {
        failure = closeFailure;
      } else {
        failure.addSuppressed(closeFailure);
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  @Test
  void missingPreProvisionedTableFailsClosedWithoutCreatingIt() throws Exception {
    TableName table = registryTableName();
    PlanContext context = planContext(uniqueNamespace(), 2);
    Set<TableName> before = tableNames();

    HBaseBootstrapRegistryStore.RegistryException failure =
        assertThrows(
            HBaseBootstrapRegistryStore.RegistryException.class,
            () -> openStore(table, context, registryWriterConnection));

    assertEquals(
        HBaseBootstrapRegistryStore.RegistryException.Reason.TABLE_MISSING, failure.reason());
    assertFalse(tableExists(table));
    assertEquals(before, tableNames());
    System.out.println(
        "j55-mini-cluster registry=missing fail-closed=true ddl-side-effects=none status=passed");
  }

  @Test
  void everyRequiredDescriptorPropertyIsCheckedWithoutChangingTheTable() throws Exception {
    List<DescriptorCase> invalidDescriptors =
        List.of(
            new DescriptorCase("family", "x", 1, HConstants.FOREVER, Durability.SYNC_WAL, false),
            new DescriptorCase(
                "max-versions", "b", 2, HConstants.FOREVER, Durability.SYNC_WAL, false),
            new DescriptorCase("ttl", "b", 1, 3600, Durability.SYNC_WAL, false),
            new DescriptorCase(
                "durability", "b", 1, HConstants.FOREVER, Durability.ASYNC_WAL, false),
            new DescriptorCase(
                "extra-family", "b", 1, HConstants.FOREVER, Durability.SYNC_WAL, true));

    for (DescriptorCase invalid : invalidDescriptors) {
      TableName table = registryTableName();
      createTable(
          table,
          descriptor(
              table,
              invalid.family(),
              invalid.maxVersions(),
              invalid.ttlSeconds(),
              invalid.durability(),
              invalid.extraFamily()));
      TableDescriptor beforeDescriptor = descriptor(table);
      Set<TableName> beforeTables = tableNames();
      PlanContext context = planContext(uniqueNamespace(), 2);

      HBaseBootstrapRegistryStore.RegistryException failure =
          assertThrows(
              HBaseBootstrapRegistryStore.RegistryException.class,
              () -> openStore(table, context, registryWriterConnection),
              invalid.label());

      assertEquals(
          HBaseBootstrapRegistryStore.RegistryException.Reason.DESCRIPTOR_MISMATCH,
          failure.reason());
      assertEquals(beforeDescriptor, descriptor(table), invalid.label());
      assertEquals(beforeTables, tableNames(), invalid.label());
    }
    System.out.println(
        "j55-mini-cluster descriptor=family,maxVersions,ttl,durability exact=true "
            + "ddl-side-effects=none status=passed");
  }

  @Test
  void registryWriterMustHaveBothCellPermissions() throws Exception {
    List<List<Permission.Action>> insufficientGrants =
        List.of(
            List.of(),
            List.of(Permission.Action.READ),
            List.of(Permission.Action.WRITE));

    for (List<Permission.Action> actions : insufficientGrants) {
      TableName table = registryTableName();
      createTable(
          table, descriptor(table, "b", 1, HConstants.FOREVER, Durability.SYNC_WAL, false));
      if (!actions.isEmpty()) {
        grantAndAwait("keytab-user", registryPermission(table, actions));
      }
      PlanContext context = planContext(uniqueNamespace(), 2);
      BootstrapRegistryRecord requested = record(table, context);
      TableDescriptor beforeDescriptor = descriptor(table);
      Set<TableName> beforeTables = tableNames();

      HBaseBootstrapRegistryStore.RegistryException failure =
          assertThrows(
              HBaseBootstrapRegistryStore.RegistryException.class,
              () -> openStore(table, context, registryWriterConnection));

      assertEquals(
          HBaseBootstrapRegistryStore.RegistryException.Reason.INSUFFICIENT_WRITER_PERMISSION,
          failure.reason());
      assertEquals(Optional.empty(), registryRow(table, requested.key()));
      assertEquals(beforeDescriptor, descriptor(table));
      assertEquals(beforeTables, tableNames());
    }
    System.out.println(
        "j55-mini-cluster writer-permission=missing-cell-read-or-write "
            + "fail-closed=true ddl-side-effects=none status=passed");
  }

  @Test
  void registryWriterCannotHaveBroaderCellScopeOrTablePrivileges() throws Exception {
    List<PermissionGrant> broaderGrants =
        List.of(
            new PermissionGrant(
                "table-read", table -> tablePermission(table, Permission.Action.READ)),
            new PermissionGrant(
                "table-write", table -> tablePermission(table, Permission.Action.WRITE)),
            new PermissionGrant(
                "family-read", table -> familyPermission(table, Permission.Action.READ)),
            new PermissionGrant(
                "family-write", table -> familyPermission(table, Permission.Action.WRITE)),
            new PermissionGrant(
                "other-cell-read",
                table -> cellPermission(table, Bytes.toBytes("other"), Permission.Action.READ)),
            new PermissionGrant(
                "other-cell-write",
                table -> cellPermission(table, Bytes.toBytes("other"), Permission.Action.WRITE)),
            new PermissionGrant(
                "table-admin", table -> tablePermission(table, Permission.Action.ADMIN)),
            new PermissionGrant(
                "table-create", table -> tablePermission(table, Permission.Action.CREATE)),
            new PermissionGrant(
                "table-exec", table -> tablePermission(table, Permission.Action.EXEC)));

    for (PermissionGrant broaderGrant : broaderGrants) {
      TableName table = registryTableName();
      createTable(
          table, descriptor(table, "b", 1, HConstants.FOREVER, Durability.SYNC_WAL, false));
      grantAndAwait("keytab-user", registryPermission(table));
      grantAndAwait("keytab-user", broaderGrant.permission().apply(table));
      PlanContext context = planContext(uniqueNamespace(), 2);
      BootstrapRegistryRecord requested = record(table, context);
      TableDescriptor beforeDescriptor = descriptor(table);
      Set<TableName> beforeTables = tableNames();

      HBaseBootstrapRegistryStore.RegistryException failure =
          assertThrows(
              HBaseBootstrapRegistryStore.RegistryException.class,
              () -> openStore(table, context, registryWriterConnection),
              broaderGrant.name());

      assertEquals(
          HBaseBootstrapRegistryStore.RegistryException.Reason.INVALID_WRITER_SCOPE,
          failure.reason(),
          broaderGrant.name());
      assertEquals(Optional.empty(), registryRow(table, requested.key()), broaderGrant.name());
      assertEquals(beforeDescriptor, descriptor(table), broaderGrant.name());
      assertEquals(beforeTables, tableNames(), broaderGrant.name());
    }
    System.out.println(
        "j55-mini-cluster writer-scope=cell-b:r-only "
            + "broader-cell-or-table-privilege=rejected ddl-side-effects=none status=passed");
  }

  @Test
  void retryReturnsTheOperationIdPersistedByTheWinningClaim() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryRecord requested = record(table, context);
    String persistedId = "bootstrap-authority-v1-" + UUID.randomUUID();
    BootstrapRegistryRecord persisted =
        new BootstrapRegistryRecord(
            requested.recordVersion(),
            requested.targetBinding(),
            requested.plan(),
            persistedId,
            requested.phase(),
            requested.registryTableContract());
    writeRegistryRecord(table, persisted);

    HBaseBootstrapRegistryStore store = openStore(table, context, registryWriterConnection);
    TableDescriptor beforeDescriptor = descriptor(table);
    Set<TableName> beforeTables = tableNames();
    HBaseBootstrapRegistryStore.Claim claim = store.claim(requested);

    assertNotEquals(requested.operationId(), persistedId);
    assertEquals(BootstrapRegistryDecision.REUSE_EXISTING, claim.decision());
    assertEquals(persisted, claim.storedRecord());
    assertEquals(persistedId, claim.storedRecord().operationId());
    assertEquals(Optional.of(persisted), store.read(requested.key()));
    assertEquals(beforeDescriptor, descriptor(table));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster retry=same-plan operationId=read-from-persisted-row "
            + "ddl-side-effects=none status=passed");
  }

  @Test
  void concurrentSamePlanClaimsPersistOneOperationAndReuseIt() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryRecord requested = record(table, context);
    HBaseBootstrapRegistryStore store = openStore(table, context, registryWriterConnection);
    TableDescriptor beforeDescriptor = descriptor(table);
    Set<TableName> beforeTables = tableNames();
    int contenders = 8;
    CountDownLatch ready = new CountDownLatch(contenders);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<HBaseBootstrapRegistryStore.Claim>> claims = new ArrayList<>();

    try (ExecutorService executor = Executors.newFixedThreadPool(contenders)) {
      for (int contender = 0; contender < contenders; contender++) {
        claims.add(executor.submit(() -> samePlanAttempt(store, requested, ready, start)));
      }
      boolean allReady = ready.await(10, TimeUnit.SECONDS);
      start.countDown();
      assertTrue(allReady);

      List<HBaseBootstrapRegistryStore.Claim> results = new ArrayList<>();
      for (Future<HBaseBootstrapRegistryStore.Claim> claim : claims) {
        results.add(claim.get(30, TimeUnit.SECONDS));
      }
      assertEquals(
          1,
          results.stream()
              .filter(result -> result.decision() == BootstrapRegistryDecision.NEW)
              .count());
      assertEquals(
          contenders - 1,
          results.stream()
              .filter(result -> result.decision() == BootstrapRegistryDecision.REUSE_EXISTING)
              .count());
      for (HBaseBootstrapRegistryStore.Claim result : results) {
        assertEquals(requested, result.storedRecord());
        assertEquals(requested.operationId(), result.storedRecord().operationId());
      }
    }

    assertEquals(Optional.of(requested), store.read(requested.key()));
    assertEquals(beforeDescriptor, descriptor(table));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster concurrency=same-plan contenders="
            + contenders
            + " single-claim=true operationId-reused=true ddl-side-effects=none status=passed");
  }

  private static HBaseBootstrapRegistryStore.Claim samePlanAttempt(
      HBaseBootstrapRegistryStore store,
      BootstrapRegistryRecord requested,
      CountDownLatch ready,
      CountDownLatch start)
      throws Exception {
    ready.countDown();
    if (!start.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("same-plan claim barrier timed out");
    }
    return store.claim(requested);
  }

  @Test
  void concurrentDifferentPlansCannotStealTheSameTargetKey() throws Exception {
    TableName table = provisionRegistryTable();
    String namespace = uniqueNamespace();
    PlanContext firstContext = planContext(namespace, 2);
    PlanContext secondContext = planContext(namespace, 3);
    assertEquals(firstContext.target(), secondContext.target());
    assertNotEquals(firstContext.plan().digest(), secondContext.plan().digest());
    BootstrapRegistryRecord first = record(table, firstContext);
    BootstrapRegistryRecord second = record(table, secondContext);
    HBaseBootstrapRegistryStore store = openStore(table, firstContext, registryWriterConnection);
    TableDescriptor beforeDescriptor = descriptor(table);
    Set<TableName> beforeTables = tableNames();
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);
    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
      Future<Attempt> firstAttempt =
          executor.submit(() -> simultaneousAttempt(store, first, ready, start));
      Future<Attempt> secondAttempt =
          executor.submit(() -> simultaneousAttempt(store, second, ready, start));
      boolean allReady = ready.await(10, TimeUnit.SECONDS);
      start.countDown();
      assertTrue(allReady);
      Attempt firstResult = firstAttempt.get(30, TimeUnit.SECONDS);
      Attempt secondResult = secondAttempt.get(30, TimeUnit.SECONDS);

      assertEquals(
          1,
          List.of(firstResult, secondResult).stream().filter(Attempt::conflict).count());
      assertEquals(
          1,
          List.of(firstResult, secondResult).stream().filter(Attempt::accepted).count());
      BootstrapRegistryRecord persisted = store.read(first.key()).orElseThrow();
      assertTrue(persisted.equals(first) || persisted.equals(second));
      assertEquals(BootstrapRegistryPhase.NEW, persisted.phase());
    }

    assertEquals(beforeDescriptor, descriptor(table));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster concurrency=different-plans one-winner=true "
            + "conflicting-plan-rejected=true ddl-side-effects=none status=passed");
  }

  @Test
  void acceptedCasWithClientVisibleUnknownRecoversByStrongReadOfSameRow() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryRecord requested = record(table, context);
    AtomicBoolean injectedAfterAcceptedMutation = new AtomicBoolean();
    AtomicReference<byte[]> readRow = new AtomicReference<>();
    AtomicReference<org.apache.hadoop.hbase.client.Consistency> readConsistency =
        new AtomicReference<>();
    HBaseBootstrapRegistryStore.TableProvider tableProvider =
        name ->
            injectClientVisibleUnknown(
                registryWriterConnection.getTable(name),
                injectedAfterAcceptedMutation,
                readRow,
                readConsistency);
    HBaseBootstrapRegistryStore store =
        openStore(table, context, registryWriterConnection, tableProvider);
    TableDescriptor beforeDescriptor = descriptor(table);
    Set<TableName> beforeTables = tableNames();

    HBaseBootstrapRegistryStore.Claim result = store.claim(requested);

    assertTrue(injectedAfterAcceptedMutation.get());
    assertEquals(BootstrapRegistryDecision.REUSE_EXISTING, result.decision());
    assertEquals(requested, result.storedRecord());
    assertEquals(requested.operationId(), result.storedRecord().operationId());
    assertEquals(BootstrapRegistryPhase.NEW, result.storedRecord().phase());
    assertArrayEquals(requested.key().rowKeyBytes(), readRow.get());
    assertEquals(org.apache.hadoop.hbase.client.Consistency.STRONG, readConsistency.get());
    assertEquals(Optional.of(requested), store.read(requested.key()));
    assertEquals(beforeDescriptor, descriptor(table));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster unknown-result=injected-client-visible-after-accepted-CAS"
            + " recovery=strong-read-same-row real-server-ack-loss=not-simulated "
            + "ddl-side-effects=none status=passed");
  }

  @Test
  void claimCannotPersistTablesCreatedWithoutVerifiedTableCreation() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    HBaseBootstrapRegistryStore store = openStore(table, context, registryWriterConnection);
    BootstrapRegistryRecord forged = record(table, context).markTablesCreated();
    Set<TableName> beforeTables = tableNames();

    assertThrows(IllegalArgumentException.class, () -> store.claim(forged));

    assertTrue(store.read(forged.key()).isEmpty());
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster forged-initial-phase=TABLES_CREATED rejected=true "
            + "registry-write=false ddl-side-effects=none status=passed");
  }

  @Test
  void tablesCreatedPhaseUsesExactCasAndRecoversUnknownAcknowledgement() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryRecord requested = record(table, context);
    HBaseBootstrapRegistryStore store = openStore(table, context, registryWriterConnection);
    BootstrapRegistryRecord claimed = store.claim(requested).storedRecord();
    AtomicBoolean injectedAfterAcceptedMutation = new AtomicBoolean();
    AtomicReference<byte[]> readRow = new AtomicReference<>();
    AtomicReference<org.apache.hadoop.hbase.client.Consistency> readConsistency =
        new AtomicReference<>();
    HBaseBootstrapRegistryStore.TableProvider tableProvider =
        name ->
            injectClientVisibleUnknown(
                registryWriterConnection.getTable(name),
                injectedAfterAcceptedMutation,
                readRow,
                readConsistency);
    HBaseBootstrapRegistryStore transitionStore =
        openStore(table, context, registryWriterConnection, tableProvider);
    TableDescriptor beforeDescriptor = descriptor(table);
    Set<TableName> beforeTables = tableNames();

    BootstrapRegistryRecord advanced = transitionStore.markTablesCreated(claimed);

    assertTrue(injectedAfterAcceptedMutation.get());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, advanced.phase());
    assertEquals(claimed.operationId(), advanced.operationId());
    assertArrayEquals(requested.key().rowKeyBytes(), readRow.get());
    assertEquals(org.apache.hadoop.hbase.client.Consistency.STRONG, readConsistency.get());
    assertEquals(Optional.of(advanced), store.read(requested.key()));
    assertEquals(BootstrapRegistryDecision.REUSE_EXISTING, store.claim(requested).decision());
    assertEquals(advanced, store.markTablesCreated(advanced));

    String authControlFingerprint = "sha256:" + "12".repeat(32);
    BootstrapRegistryRecord metadataReady = assertMetadataReadyAfterUnknownAcknowledgement(
        table, context, requested, store, advanced, authControlFingerprint);
    assertActiveAfterUnknownAcknowledgement(
        table, context, requested, store, metadataReady, authControlFingerprint);
    assertEquals(beforeDescriptor, descriptor(table));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster phase-transition=NEW-to-TABLES_CREATED-to-METADATA_READY-to-ACTIVE "
            + "exact-CAS=true unknown-ack=strong-read-same-row ddl-side-effects=none status=passed");
  }

  private BootstrapRegistryRecord assertMetadataReadyAfterUnknownAcknowledgement(
      TableName table, PlanContext context, BootstrapRegistryRecord requested,
      HBaseBootstrapRegistryStore store, BootstrapRegistryRecord advanced,
      String authControlFingerprint) throws Exception {
    AtomicBoolean injectedMetadataReadyUnknown = new AtomicBoolean();
    AtomicReference<byte[]> metadataReadyReadRow = new AtomicReference<>();
    AtomicReference<org.apache.hadoop.hbase.client.Consistency> metadataReadyReadConsistency =
        new AtomicReference<>();
    HBaseBootstrapRegistryStore metadataReadyStore =
        openStore(
            table,
            context,
            registryWriterConnection,
            name ->
                injectClientVisibleUnknown(
                    registryWriterConnection.getTable(name),
                    injectedMetadataReadyUnknown,
                    metadataReadyReadRow,
                    metadataReadyReadConsistency));
    BootstrapRegistryRecord metadataReady = metadataReadyStore.markMetadataReady(
        advanced, authControlFingerprint);

    assertTrue(injectedMetadataReadyUnknown.get());
    assertEquals(BootstrapRegistryRecord.METADATA_READY_RECORD_VERSION, metadataReady.recordVersion());
    assertEquals(BootstrapRegistryPhase.METADATA_READY, metadataReady.phase());
    assertEquals(authControlFingerprint, metadataReady.authControlBindingFingerprint());
    assertArrayEquals(requested.key().rowKeyBytes(), metadataReadyReadRow.get());
    assertEquals(
        org.apache.hadoop.hbase.client.Consistency.STRONG,
        metadataReadyReadConsistency.get());
    assertEquals(Optional.of(metadataReady), store.read(requested.key()));
    assertEquals(BootstrapRegistryDecision.REUSE_EXISTING, store.claim(requested).decision());
    assertEquals(metadataReady, store.markMetadataReady(metadataReady, authControlFingerprint));
    assertThrows(
        IllegalStateException.class,
        () -> store.markMetadataReady(metadataReady, "sha256:" + "34".repeat(32)));

    return metadataReady;
  }

  private void assertActiveAfterUnknownAcknowledgement(
      TableName table, PlanContext context, BootstrapRegistryRecord requested,
      HBaseBootstrapRegistryStore store, BootstrapRegistryRecord metadataReady,
      String authControlFingerprint) throws Exception {
    AtomicBoolean injectedActiveUnknown = new AtomicBoolean();
    AtomicReference<byte[]> activeReadRow = new AtomicReference<>();
    AtomicReference<org.apache.hadoop.hbase.client.Consistency> activeReadConsistency =
        new AtomicReference<>();
    HBaseBootstrapRegistryStore activeStore =
        openStore(
            table,
            context,
            registryWriterConnection,
            name ->
                injectClientVisibleUnknown(
                    registryWriterConnection.getTable(name),
                    injectedActiveUnknown,
                    activeReadRow,
                    activeReadConsistency));
    BootstrapRegistryRecord active = activeStore.markActive(metadataReady);

    assertTrue(injectedActiveUnknown.get());
    assertEquals(BootstrapRegistryRecord.ACTIVE_RECORD_VERSION, active.recordVersion());
    assertEquals(BootstrapRegistryPhase.ACTIVE, active.phase());
    assertEquals(metadataReady.operationId(), active.operationId());
    assertEquals(authControlFingerprint, active.authControlBindingFingerprint());
    assertArrayEquals(requested.key().rowKeyBytes(), activeReadRow.get());
    assertEquals(
        org.apache.hadoop.hbase.client.Consistency.STRONG,
        activeReadConsistency.get());
    assertEquals(Optional.of(active), store.read(requested.key()));
    assertEquals(active, activeStore.markActive(active));
  }

  @Test
  void bootstrapUsesTheDedicatedDdlReferenceAndStopsAtTablesCreated() throws Exception {
    BootstrapSetup setup = bootstrapSetup(2);
    M3TableGroupInitializer.BootstrapTablesResult created =
        createRegisteredBootstrapTables(setup, setup.context());
    BootstrapRegistryRecord persisted =
        assertInitialBootstrapStoppedAtTablesCreated(setup, created);
    assertSameOperationResumesIdempotently(setup, created);
    assertDifferentPlanIsRejectedBeforeTargetDdl(setup, persisted);
    System.out.println(
        "j55-mini-cluster bootstrap=separate-target-ddl-ref tables=exact-empty "
            + "resume=same-operation different-plan=no-ddl terminal=TABLES_CREATED status=passed");
  }

  private BootstrapSetup bootstrapSetup(int pinShards) throws Exception {
    TableName registryTable = provisionRegistryTable();
    String namespace = uniqueNamespace();
    PlanContext context = planContext(namespace, pinShards);
    List<TableName> plannedTables =
        context.tableGroupPlan().source().tables().stream()
            .map(candidate -> TableName.valueOf(namespace, candidate.tableName()))
            .toList();
    ownedTables.addAll(plannedTables);
    BootstrapRegistryConfiguration configuration = registryConfiguration(registryTable);
    HBaseBootstrapRegistryStore store =
        openStore(registryTable, context, registryWriterConnection);
    AtomicReference<String> credentialReference = new AtomicReference<>();
    AtomicReference<M3TableGroupInitializer.BootstrapTargetProfile> targetProfile =
        new AtomicReference<>();
    AtomicInteger targetDdlConnectionOpens = new AtomicInteger();
    M3TableGroupInitializer.TargetTableDdlConnectionProvider targetConnections =
        (reference, profile) -> {
          credentialReference.set(reference);
          targetProfile.set(profile);
          targetDdlConnectionOpens.incrementAndGet();
          return CompletableFuture.completedFuture(
              ConnectionFactory.createAsyncConnection(clusterConfiguration, descriptorUser.user())
                  .get(30, TimeUnit.SECONDS));
        };
    return new BootstrapSetup(
        context,
        configuration,
        store,
        credentialReference,
        targetProfile,
        targetDdlConnectionOpens,
        targetConnections,
        plannedTables);
  }

  private BootstrapSetup withTargetConnections(
      BootstrapSetup setup,
      M3TableGroupInitializer.TargetTableDdlConnectionProvider targetConnections) {
    return new BootstrapSetup(
        setup.context(),
        setup.configuration(),
        setup.store(),
        setup.credentialReference(),
        setup.targetProfile(),
        setup.targetDdlConnectionOpens(),
        targetConnections,
        setup.plannedTables());
  }

  private M3TableGroupInitializer.BootstrapTablesResult createRegisteredBootstrapTables(
      BootstrapSetup setup, PlanContext context) throws Exception {
    return M3TableGroupInitializer.bootstrapTables(
        context.tableGroupPlan(),
        context.pinConfiguration(),
        context.input(),
        context.plan().digest(),
        setup.configuration(),
        setup.store(),
        setup.targetConnections());
  }

  private BootstrapRegistryRecord assertInitialBootstrapStoppedAtTablesCreated(
      BootstrapSetup setup, M3TableGroupInitializer.BootstrapTablesResult created)
      throws Exception {
    PlanContext context = setup.context();
    BootstrapRegistryRecord persisted =
        setup.store().read(BootstrapRegistryKey.forTarget(context.target())).orElseThrow();
    assertEquals(
        setup.configuration().targetTableDdlCredentialReference(),
        setup.credentialReference().get());
    assertEquals("target-data", setup.targetProfile().get().id());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, created.phase());
    assertEquals(persisted.operationId(), created.operationId());
    assertEquals(context.plan().digest(), created.planDigest());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, persisted.phase());
    assertEquals(setup.plannedTables().size(), created.tables().size());

    try (Admin admin = descriptorConnection.getAdmin()) {
      for (TableName target : created.tables()) {
        TableDescriptor descriptor = admin.getDescriptor(target);
        assertEquals(created.operationId(), descriptor.getValue("etcdhbase.bootstrap.operation-id"));
        assertEquals(created.planDigest(), descriptor.getValue("etcdhbase.bootstrap.plan-digest"));
        assertEquals("7", descriptor.getValue("etcdhbase.bootstrap.generation"));
      }
    }
    try (Table system = descriptorConnection.getTable(context.tableGroupPlan().system().table())) {
      assertTrue(system.get(new Get(context.tableGroupPlan().system().controlRow())).isEmpty());
    }
    return persisted;
  }

  private void assertSameOperationResumesIdempotently(
      BootstrapSetup setup, M3TableGroupInitializer.BootstrapTablesResult created)
      throws Exception {
    M3TableGroupInitializer.BootstrapTablesResult resumed =
        createRegisteredBootstrapTables(setup, setup.context());
    assertEquals(created.operationId(), resumed.operationId());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, resumed.phase());
    assertEquals(1, setup.targetDdlConnectionOpens().get());
  }

  private void assertDifferentPlanIsRejectedBeforeTargetDdl(
      BootstrapSetup setup, BootstrapRegistryRecord persisted) throws Exception {
    PlanContext context = setup.context();
    PlanContext changedPlan = planContext(context.tableGroupPlan().source().namespace(), 3);
    assertThrows(
        HBaseBootstrapRegistryStore.RegistryException.class,
        () -> createRegisteredBootstrapTables(setup, changedPlan));
    assertEquals(
        1,
        setup.targetDdlConnectionOpens().get(),
        "a conflicting plan must fail before target DDL access");
    assertEquals(
        BootstrapRegistryPhase.TABLES_CREATED,
        setup.store().read(persisted.key()).orElseThrow().phase());
  }

  @Test
  void bootstrapRecoversWhenMiniClusterCreatesTableButClientSeesUnknownResult() throws Exception {
    UnknownCreateResultScenario scenario = prepareUnknownCreateResultScenario();
    M3TableGroupInitializer.BootstrapTablesResult created =
        createRegisteredBootstrapTables(scenario.setup(), scenario.setup().context());

    assertUnknownCreateResultWasRecovered(scenario, created);
    System.out.println(
        "j55-mini-cluster table-create=accepted-client-visible-unknown "
            + "recovery=descriptor-and-emptiness-readback terminal=TABLES_CREATED "
            + "real-server-ack-loss=not-simulated status=passed");
  }

  private UnknownCreateResultScenario prepareUnknownCreateResultScenario() throws Exception {
    BootstrapSetup setup = bootstrapSetup(2);
    AtomicBoolean unknownCreateResultInjected = new AtomicBoolean();
    AtomicBoolean tableListReadBackAfterUnknown = new AtomicBoolean();
    M3TableGroupInitializer.TargetTableDdlConnectionProvider targetConnections =
        (reference, profile) -> {
          assertEquals(setup.configuration().targetTableDdlCredentialReference(), reference);
          assertEquals("target-data", profile.id());
          setup.credentialReference().set(reference);
          setup.targetProfile().set(profile);
          setup.targetDdlConnectionOpens().incrementAndGet();
          AsyncConnection connection = openTargetDdlConnection();
          return CompletableFuture.completedFuture(
              injectCreateTableUnknownResult(
                  connection, unknownCreateResultInjected, tableListReadBackAfterUnknown));
        };

    return new UnknownCreateResultScenario(
        withTargetConnections(setup, targetConnections),
        unknownCreateResultInjected,
        tableListReadBackAfterUnknown);
  }

  private void assertUnknownCreateResultWasRecovered(
      UnknownCreateResultScenario scenario,
      M3TableGroupInitializer.BootstrapTablesResult created)
      throws Exception {
    BootstrapSetup setup = scenario.setup();
    assertBootstrapTablesCreated(setup, created);
    assertTrue(
        scenario.unknownCreateResultInjected().get(),
        "MiniCluster must accept the create first");
    assertTrue(
        scenario.tableListReadBackAfterUnknown().get(),
        "the ambiguous result must be read back");
    assertEquals(1, setup.targetDdlConnectionOpens().get());
    for (TableName target : created.tables()) {
      assertEquals("7", descriptor(target).getValue("etcdhbase.bootstrap.generation"));
    }
  }

  @Test
  void bootstrapResumesAfterMiniClusterHasOnlyTheFirstTable() throws Exception {
    PartialCreateScenario scenario = preparePartialCreateScenario();
    M3TableGroupInitializer.BootstrapTableCreationException partial =
        failAfterFirstTableCreation(scenario);
    BootstrapRegistryRecord claimed =
        assertPartialGroupWasLeftRecoverable(scenario, partial);
    M3TableGroupInitializer.BootstrapTablesResult resumed =
        resumePartialTableGroup(scenario);

    assertPartialGroupWasResumed(scenario, claimed, resumed);
    System.out.println(
        "j55-mini-cluster partial-create=first-table-only registry=NEW "
            + "resume=same-operation terminal=TABLES_CREATED status=passed");
  }

  private PartialCreateScenario preparePartialCreateScenario() throws Exception {
    BootstrapSetup setup = bootstrapSetup(2);
    assertTrue(
        setup.plannedTables().size() > 1, "the fixture must exercise a partial table group");
    AtomicInteger tableCreateAttempts = new AtomicInteger();
    M3TableGroupInitializer.TargetTableDdlConnectionProvider targetConnections =
        (reference, profile) -> {
          assertEquals(setup.configuration().targetTableDdlCredentialReference(), reference);
          setup.credentialReference().set(reference);
          setup.targetProfile().set(profile);
          AsyncConnection connection = openTargetDdlConnection();
          if (setup.targetDdlConnectionOpens().incrementAndGet() == 1) {
            connection = failOnSecondTableCreate(connection, tableCreateAttempts);
          }
          return CompletableFuture.completedFuture(connection);
        };
    return new PartialCreateScenario(
        withTargetConnections(setup, targetConnections), tableCreateAttempts);
  }

  private M3TableGroupInitializer.BootstrapTableCreationException failAfterFirstTableCreation(
      PartialCreateScenario scenario) throws Exception {
    BootstrapSetup setup = scenario.setup();
    return assertThrows(
        M3TableGroupInitializer.BootstrapTableCreationException.class,
        () -> createRegisteredBootstrapTables(setup, setup.context()));
  }

  private BootstrapRegistryRecord assertPartialGroupWasLeftRecoverable(
      PartialCreateScenario scenario,
      M3TableGroupInitializer.BootstrapTableCreationException partial)
      throws Exception {
    BootstrapSetup setup = scenario.setup();
    List<TableName> plannedTables = setup.plannedTables();
    BootstrapRegistryRecord claimed =
        setup.store().read(BootstrapRegistryKey.forTarget(setup.context().target())).orElseThrow();
    assertEquals(List.of(plannedTables.get(0)), partial.verifiedTables());
    assertEquals(2, scenario.tableCreateAttempts().get());
    assertEquals(BootstrapRegistryPhase.NEW, claimed.phase());
    assertEquals(setup.context().plan().digest(), partial.planDigest());
    assertTrue(tableExists(plannedTables.get(0)));
    for (TableName notYetCreated : plannedTables.subList(1, plannedTables.size())) {
      assertFalse(tableExists(notYetCreated));
    }
    return claimed;
  }

  private M3TableGroupInitializer.BootstrapTablesResult resumePartialTableGroup(
      PartialCreateScenario scenario) throws Exception {
    BootstrapSetup setup = scenario.setup();
    return createRegisteredBootstrapTables(setup, setup.context());
  }

  private void assertPartialGroupWasResumed(
      PartialCreateScenario scenario,
      BootstrapRegistryRecord claimed,
      M3TableGroupInitializer.BootstrapTablesResult resumed)
      throws Exception {
    BootstrapSetup setup = scenario.setup();
    assertEquals(2, setup.targetDdlConnectionOpens().get());
    assertEquals(claimed.operationId(), resumed.operationId());
    assertBootstrapTablesCreated(setup, resumed);
  }

  private void assertBootstrapTablesCreated(
      BootstrapSetup setup, M3TableGroupInitializer.BootstrapTablesResult created)
      throws Exception {
    PlanContext context = setup.context();
    BootstrapRegistryRecord persisted =
        setup.store().read(BootstrapRegistryKey.forTarget(context.target())).orElseThrow();
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, created.phase());
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, persisted.phase());
    assertEquals(persisted.operationId(), created.operationId());
    assertEquals(context.plan().digest(), created.planDigest());
    assertEquals(setup.plannedTables().size(), created.tables().size());
    for (TableName target : created.tables()) {
      assertTrue(tableExists(target));
      TableDescriptor descriptor = descriptor(target);
      assertEquals(created.operationId(), descriptor.getValue("etcdhbase.bootstrap.operation-id"));
      assertEquals(created.planDigest(), descriptor.getValue("etcdhbase.bootstrap.plan-digest"));
    }
    try (Table system = descriptorConnection.getTable(context.tableGroupPlan().system().table())) {
      assertTrue(system.get(new Get(context.tableGroupPlan().system().controlRow())).isEmpty());
    }
  }

  private AsyncConnection openTargetDdlConnection() throws Exception {
    return ConnectionFactory.createAsyncConnection(clusterConfiguration, descriptorUser.user())
        .get(30, TimeUnit.SECONDS);
  }

  @Test
  void runtimeDataIdentityCannotCreateBootstrapTables() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryConfiguration configuration = registryConfiguration(table);
    HBaseBootstrapRegistryStore store = openStore(table, context, registryWriterConnection);
    Set<TableName> beforeTables = tableNames();
    M3TableGroupInitializer.TargetTableDdlConnectionProvider dataIdentity =
        (reference, profile) -> {
          assertEquals(configuration.targetTableDdlCredentialReference(), reference);
          return CompletableFuture.completedFuture(
              ConnectionFactory.createAsyncConnection(clusterConfiguration, dataUser.user())
                  .get(30, TimeUnit.SECONDS));
        };

    Exception failure =
        assertThrows(
            Exception.class,
            () ->
                M3TableGroupInitializer.bootstrapTables(
                    context.tableGroupPlan(),
                    context.pinConfiguration(),
                    context.input(),
                    context.plan().digest(),
                    configuration,
                    store,
                    dataIdentity));

    assertTrue(containsAccessDenied(failure), failure.toString());
    assertEquals(beforeTables, tableNames());
    assertEquals(
        BootstrapRegistryPhase.NEW,
        store.read(BootstrapRegistryKey.forTarget(context.target())).orElseThrow().phase());
    System.out.println(
        "j55-mini-cluster runtime-data-identity=ddl-denied target-tables=unchanged "
            + "registry-phase=NEW status=passed");
  }

  @Test
  void unknownCasWithDifferentPersistedOperationIdFailsClosed() throws Exception {
    TableName table = provisionRegistryTable();
    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryRecord requested = record(table, context);
    String persistedId = "bootstrap-authority-v1-" + UUID.randomUUID();
    BootstrapRegistryRecord persisted =
        new BootstrapRegistryRecord(
            requested.recordVersion(),
            requested.targetBinding(),
            requested.plan(),
            persistedId,
            requested.phase(),
            requested.registryTableContract());
    AtomicBoolean injectedUnknown = new AtomicBoolean();
    AtomicReference<byte[]> readRow = new AtomicReference<>();
    AtomicReference<org.apache.hadoop.hbase.client.Consistency> readConsistency =
        new AtomicReference<>();
    HBaseBootstrapRegistryStore.TableProvider tableProvider =
        name ->
            injectUnknownWithPersistedRecord(
                registryWriterConnection.getTable(name),
                persisted,
                injectedUnknown,
                readRow,
                readConsistency);
    HBaseBootstrapRegistryStore store =
        openStore(table, context, registryWriterConnection, tableProvider);
    TableDescriptor beforeDescriptor = descriptor(table);
    Set<TableName> beforeTables = tableNames();

    HBaseBootstrapRegistryStore.RegistryException failure =
        assertThrows(
            HBaseBootstrapRegistryStore.RegistryException.class,
            () -> store.claim(requested));

    assertTrue(injectedUnknown.get());
    assertEquals(HBaseBootstrapRegistryStore.RegistryException.Reason.CONFLICT, failure.reason());
    assertArrayEquals(requested.key().rowKeyBytes(), readRow.get());
    assertEquals(org.apache.hadoop.hbase.client.Consistency.STRONG, readConsistency.get());
    assertEquals(Optional.of(persisted), store.read(requested.key()));
    assertEquals(beforeDescriptor, descriptor(table));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster unknown-result=mismatched-persisted-id recovery=fail-closed "
            + "strong-read=same-row real-server-ack-loss=not-simulated status=passed");
  }

  @Test
  void dataIdentityCanWriteItsTargetButCannotReadWriteOrEscalateOnRegistry() throws Exception {
    TableName registryTable = provisionRegistryTable();
    TableName targetTable = provisionDataTarget();
    assertDataIdentityCanReadAndWriteTarget(targetTable);
    assertRegistryWriterCannotReadOrWriteTarget(targetTable);

    PlanContext context = planContext(uniqueNamespace(), 2);
    BootstrapRegistryRecord requested = record(registryTable, context);
    TableDescriptor registryDescriptor = descriptor(registryTable);
    TableDescriptor targetDescriptor = descriptor(targetTable);
    Set<TableName> beforeTables = tableNames();
    assertDataIdentityCannotOpenRegistry(registryTable, context);
    assertDataIdentityCannotReadOrWriteRegistry(registryTable, requested);
    assertRegistryWriterCannotDisableRegistry(registryTable);

    assertTrue(tableExists(registryTable));
    assertTrue(registryRow(registryTable, requested.key()).isEmpty());
    assertTrue(tableExists(targetTable));
    assertEquals(registryDescriptor, descriptor(registryTable));
    assertEquals(targetDescriptor, descriptor(targetTable));
    assertEquals(beforeTables, tableNames());
    System.out.println(
        "j55-mini-cluster acl=cell-scoped-registry-writer data-identity-target-write=true"
            + " registry-write-denied=true writer-ddl-denied=true status=passed");
  }

  private TableName provisionDataTarget() throws Exception {
    TableName targetTable = TableName.valueOf("j55_target_" + token());
    createTable(
        targetTable,
        TableDescriptorBuilder.newBuilder(targetTable)
            .setColumnFamily(ColumnFamilyDescriptorBuilder.of(DATA_FAMILY))
            .setDurability(Durability.SYNC_WAL)
            .build());
    grantAndAwait(
        "alice",
        Permission.newBuilder(targetTable)
            .withFamily(DATA_FAMILY)
            .withQualifier(DATA_QUALIFIER)
            .withActions(Permission.Action.READ, Permission.Action.WRITE)
            .build());
    return targetTable;
  }

  private void assertDataIdentityCanReadAndWriteTarget(TableName targetTable) throws IOException {
    try (Table target = dataConnection.getTable(targetTable)) {
      target.put(new Put(DATA_ROW).addColumn(DATA_FAMILY, DATA_QUALIFIER, DATA_VALUE));
      assertArrayEquals(
          DATA_VALUE,
          target
              .get(new Get(DATA_ROW).addColumn(DATA_FAMILY, DATA_QUALIFIER))
              .getValue(DATA_FAMILY, DATA_QUALIFIER));
    }
  }

  private void assertRegistryWriterCannotReadOrWriteTarget(TableName targetTable)
      throws IOException {
    IOException writerDeniedTargetRead;
    IOException writerDeniedTargetWrite;
    try (Table target = registryWriterConnection.getTable(targetTable)) {
      writerDeniedTargetRead =
          assertThrows(
              IOException.class,
              () -> target.get(new Get(DATA_ROW).addColumn(DATA_FAMILY, DATA_QUALIFIER)));
      writerDeniedTargetWrite =
          assertThrows(
              IOException.class,
              () ->
                  target.put(
                      new Put(DATA_ROW)
                          .addColumn(
                              DATA_FAMILY,
                              DATA_QUALIFIER,
                              Bytes.toBytes("registry-writer-must-not-write"))));
    }
    assertTrue(containsAccessDenied(writerDeniedTargetRead));
    assertTrue(containsAccessDenied(writerDeniedTargetWrite));
  }

  private void assertDataIdentityCannotOpenRegistry(TableName registryTable, PlanContext context) {
    HBaseBootstrapRegistryStore.RegistryException failure =
        assertThrows(
            HBaseBootstrapRegistryStore.RegistryException.class,
            () -> openStore(registryTable, context, dataConnection));
    assertEquals(
        HBaseBootstrapRegistryStore.RegistryException.Reason.INSUFFICIENT_WRITER_PERMISSION,
        failure.reason());
  }

  private void assertDataIdentityCannotReadOrWriteRegistry(
      TableName registryTable, BootstrapRegistryRecord requested) throws IOException {
    IOException deniedRead;
    IOException deniedWrite;
    try (Table registry = dataConnection.getTable(registryTable)) {
      deniedRead =
          assertThrows(
              IOException.class,
              () ->
                  registry.get(
                      new Get(requested.key().rowKeyBytes()).addColumn(FAMILY, QUALIFIER)));
      deniedWrite =
          assertThrows(
              IOException.class,
              () ->
                  registry.put(
                      new Put(requested.key().rowKeyBytes())
                          .addColumn(
                              FAMILY,
                              QUALIFIER,
                              new BootstrapRegistryRecordCodec().encode(requested))));
    }
    assertTrue(containsAccessDenied(deniedRead));
    assertTrue(containsAccessDenied(deniedWrite));
  }

  private void assertRegistryWriterCannotDisableRegistry(TableName registryTable)
      throws IOException {
    try (Admin writerAdmin = registryWriterConnection.getAdmin()) {
      IOException deniedDdl =
          assertThrows(IOException.class, () -> writerAdmin.disableTable(registryTable));
      assertTrue(containsAccessDenied(deniedDdl));
    }
  }

  private Attempt simultaneousAttempt(
      HBaseBootstrapRegistryStore store,
      BootstrapRegistryRecord requested,
      CountDownLatch ready,
      CountDownLatch start)
      throws Exception {
    ready.countDown();
    if (!start.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("different-plan claim barrier timed out");
    }
    try {
      return new Attempt(store.claim(requested), false);
    } catch (HBaseBootstrapRegistryStore.RegistryException conflict) {
      if (conflict.reason() != HBaseBootstrapRegistryStore.RegistryException.Reason.CONFLICT) {
        throw conflict;
      }
      return new Attempt(null, true);
    }
  }

  private HBaseBootstrapRegistryStore openStore(
      TableName table, PlanContext context, Connection writer) throws IOException {
    return openStore(table, context, writer, writer::getTable);
  }

  private HBaseBootstrapRegistryStore openStore(
      TableName table,
      PlanContext context,
      Connection writer,
      HBaseBootstrapRegistryStore.TableProvider tableProvider)
      throws IOException {
    try (Admin descriptorReader = descriptorConnection.getAdmin()) {
      return HBaseBootstrapRegistryStore.open(
          descriptorReader,
          writer,
          registryConfiguration(table),
          context.target(),
          tableProvider);
    }
  }

  private TableName provisionRegistryTable() throws Exception {
    TableName table = registryTableName();
    createTable(
        table, descriptor(table, "b", 1, HConstants.FOREVER, Durability.SYNC_WAL, false));
    grantAndAwait("keytab-user", registryPermission(table));
    return table;
  }

  private void createTable(TableName table, TableDescriptor descriptor) throws IOException {
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.createTable(descriptor);
    }
    ownedTables.add(table);
  }

  private void grantAndAwait(String user, Permission permission) throws Exception {
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.grant(new UserPermission(user, permission), false);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline) {
        if (List.of(true).equals(admin.hasUserPermissions(user, List.of(permission)))) {
          return;
        }
        Thread.sleep(50);
      }
    }
    throw new IllegalStateException("MiniCluster ACL grant did not become visible");
  }

  private void writeRegistryRecord(TableName table, BootstrapRegistryRecord record)
      throws IOException {
    try (Table registry = descriptorConnection.getTable(table)) {
      registry.put(
          new Put(record.key().rowKeyBytes())
              .addColumn(FAMILY, QUALIFIER, new BootstrapRegistryRecordCodec().encode(record))
              .setDurability(Durability.SYNC_WAL));
    }
  }

  private Optional<BootstrapRegistryRecord> registryRow(
      TableName table, BootstrapRegistryKey key) throws IOException {
    try (Table registry = descriptorConnection.getTable(table)) {
      byte[] encoded =
          registry
              .get(
                  new Get(key.rowKeyBytes())
                      .addColumn(FAMILY, QUALIFIER)
                      .setConsistency(org.apache.hadoop.hbase.client.Consistency.STRONG))
              .getValue(FAMILY, QUALIFIER);
      return encoded == null
          ? Optional.empty()
          : Optional.of(new BootstrapRegistryRecordCodec().decode(encoded));
    }
  }

  private Set<TableName> tableNames() throws IOException {
    try (Admin admin = descriptorConnection.getAdmin()) {
      return Set.copyOf(Arrays.asList(admin.listTableNames()));
    }
  }

  private boolean tableExists(TableName table) throws IOException {
    try (Admin admin = descriptorConnection.getAdmin()) {
      return admin.tableExists(table);
    }
  }

  private TableDescriptor descriptor(TableName table) throws IOException {
    try (Admin admin = descriptorConnection.getAdmin()) {
      return admin.getDescriptor(table);
    }
  }

  private Permission registryPermission(TableName table) {
    return registryPermission(table, Permission.Action.READ, Permission.Action.WRITE);
  }

  private Permission registryPermission(TableName table, List<Permission.Action> actions) {
    return registryPermission(table, actions.toArray(Permission.Action[]::new));
  }

  private Permission registryPermission(TableName table, Permission.Action... actions) {
    return cellPermission(table, QUALIFIER, actions);
  }

  private static Permission cellPermission(
      TableName table, byte[] qualifier, Permission.Action... actions) {
    return Permission.newBuilder(table)
        .withFamily(FAMILY)
        .withQualifier(qualifier)
        .withActions(actions)
        .build();
  }

  private static Permission tablePermission(TableName table, Permission.Action... actions) {
    return Permission.newBuilder(table).withActions(actions).build();
  }

  private static Permission familyPermission(TableName table, Permission.Action... actions) {
    return Permission.newBuilder(table).withFamily(FAMILY).withActions(actions).build();
  }

  private BootstrapRegistryConfiguration registryConfiguration(TableName table) {
    return new BootstrapRegistryConfiguration(
        "registry-admin",
        table.getNameAsString(),
        "secret://test/registry-writer",
        "env://TARGET_DDL_ADMIN");
  }

  private PlanContext planContext(String namespace, int pinShards) throws Exception {
    Path example = Path.of("..", "config", "examples", "j05", "native-cell-versions.json");
    ObjectNode tree = (ObjectNode) JSON.readTree(Files.readAllBytes(example));
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("id", "target-data");
    profile.put("namespace", namespace);
    ObjectNode tableGroup = (ObjectNode) tree.withArray("table_groups").get(0);
    tableGroup.put("hbase_profile_id", "target-data");
    ((ObjectNode) tableGroup.get("system_table"))
        .withArray("record_categories")
        .add("RESULT");
    profile.put("quorum", clusterConfiguration.get("hbase.zookeeper.quorum"));
    profile.put(
        "client_port",
        clusterConfiguration.getInt("hbase.zookeeper.property.clientPort", -1));
    var configuration =
        new InitializationConfigurationLoader()
            .load(new ByteArrayInputStream(JSON.writeValueAsBytes(tree)));
    var source = TableGroupPlanFactory.create(configuration, "local", null);
    M3TableGroupPlan tableGroupPlan = M3TableGroupPlan.from(source);
    SnapshotPinConfiguration pins =
        new SnapshotPinConfiguration(pinShards, 16, Duration.ofMillis(60_000));
    BootstrapPlanInput input = new BootstrapPlanInput(1, UUID.randomUUID().toString(), 7);
    long generation = 7;
    BootstrapPlan plan = BootstrapPlan.create(tableGroupPlan, pins, input);
    BootstrapTargetBinding target =
        new BootstrapTargetBinding(
            source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), generation);
    return new PlanContext(plan, target, tableGroupPlan, pins, input);
  }

  private BootstrapRegistryRecord record(TableName table, PlanContext context) {
    return BootstrapRegistryRecord.newRegistration(
        registryConfiguration(table), context.target(), context.plan());
  }

  private TableDescriptor descriptor(
      TableName table,
      String family,
      int maxVersions,
      int ttlSeconds,
      Durability durability,
      boolean extraFamily) {
    TableDescriptorBuilder builder =
        TableDescriptorBuilder.newBuilder(table)
            .setColumnFamily(columnFamily(family, maxVersions, ttlSeconds))
            .setDurability(durability);
    if (extraFamily) {
      builder.setColumnFamily(ColumnFamilyDescriptorBuilder.of("extra"));
    }
    return builder.build();
  }

  private static org.apache.hadoop.hbase.client.ColumnFamilyDescriptor columnFamily(
      String family, int maxVersions, int ttlSeconds) {
    return ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(family))
        .setMaxVersions(maxVersions)
        .setTimeToLive(ttlSeconds)
        .build();
  }

  private TableName registryTableName() {
    return TableName.valueOf("j55_registry_" + token());
  }

  private static String uniqueNamespace() {
    return "j55_data_" + token();
  }

  private static String token() {
    return UUID.randomUUID().toString().replace("-", "");
  }

  private static Table injectUnknownWithPersistedRecord(
      Table delegate,
      BootstrapRegistryRecord persisted,
      AtomicBoolean injectedUnknown,
      AtomicReference<byte[]> readRow,
      AtomicReference<org.apache.hadoop.hbase.client.Consistency> readConsistency) {
    return (Table)
        Proxy.newProxyInstance(
            Table.class.getClassLoader(),
            new Class<?>[] {Table.class},
            (proxy, method, arguments) -> {
              if (method.getName().equals("get")
                  && arguments != null
                  && arguments.length == 1
                  && arguments[0] instanceof Get get) {
                readRow.set(get.getRow().clone());
                readConsistency.set(get.getConsistency());
              }
              if (method.getName().equals("checkAndMutate")
                  && arguments != null
                  && arguments.length == 1
                  && arguments[0] instanceof CheckAndMutate
                  && !injectedUnknown.get()) {
                delegate.put(
                    new Put(persisted.key().rowKeyBytes())
                        .addColumn(
                            FAMILY,
                            QUALIFIER,
                            new BootstrapRegistryRecordCodec().encode(persisted))
                        .setDurability(Durability.SYNC_WAL));
                injectedUnknown.set(true);
                throw new IOException(
                    "injected unknown outcome with a different persisted operation ID");
              }
              return invoke(delegate, method, arguments);
            });
  }

  private static AsyncConnection injectCreateTableUnknownResult(
      AsyncConnection delegate,
      AtomicBoolean unknownResultInjected,
      AtomicBoolean tableListReadBackAfterUnknown) {
    var delegateAdmin = delegate.getAdmin();
    AsyncAdmin admin =
        (AsyncAdmin)
            Proxy.newProxyInstance(
                AsyncAdmin.class.getClassLoader(),
                new Class<?>[] {AsyncAdmin.class},
                (proxy, method, arguments) -> {
                  Object result = invoke(delegateAdmin, method, arguments);
                  if (method.getName().equals("createTable")
                      && arguments != null
                      && arguments.length == 2
                      && arguments[0] instanceof TableDescriptor
                      && arguments[1] instanceof byte[][]
                      && !unknownResultInjected.get()) {
                    if (!(result instanceof CompletableFuture<?> createResult)) {
                      throw new IllegalStateException(
                          "AsyncAdmin.createTable did not return a future");
                    }
                    return createResult.thenCompose(
                        ignored -> {
                          unknownResultInjected.set(true);
                          return CompletableFuture.failedFuture(
                              new IOException(
                                  "injected UNKNOWN after MiniCluster accepted createTable"));
                        });
                  }
                  if (method.getName().equals("listTableNamesByNamespace")
                      && unknownResultInjected.get()) {
                    tableListReadBackAfterUnknown.set(true);
                  }
                  return result;
                });
    return withAdmin(delegate, admin);
  }

  private static AsyncConnection failOnSecondTableCreate(
      AsyncConnection delegate, AtomicInteger tableCreateAttempts) {
    var delegateAdmin = delegate.getAdmin();
    AsyncAdmin admin =
        (AsyncAdmin)
            Proxy.newProxyInstance(
                AsyncAdmin.class.getClassLoader(),
                new Class<?>[] {AsyncAdmin.class},
                (proxy, method, arguments) -> {
                  if (method.getName().equals("createTable")
                      && arguments != null
                      && arguments.length == 2
                      && arguments[0] instanceof TableDescriptor
                      && arguments[1] instanceof byte[][]
                      && tableCreateAttempts.incrementAndGet() == 2) {
                    return CompletableFuture.failedFuture(
                        new IOException("injected failure before the second table create"));
                  }
                  return invoke(delegateAdmin, method, arguments);
                });
    return withAdmin(delegate, admin);
  }

  private static AsyncConnection withAdmin(AsyncConnection delegate, AsyncAdmin admin) {
    return (AsyncConnection)
        Proxy.newProxyInstance(
            AsyncConnection.class.getClassLoader(),
            new Class<?>[] {AsyncConnection.class},
            (proxy, method, arguments) -> {
              if (method.getName().equals("getAdmin")
                  && (arguments == null || arguments.length == 0)) {
                return admin;
              }
              return invoke(delegate, method, arguments);
            });
  }

  private static Table injectClientVisibleUnknown(
      Table delegate,
      AtomicBoolean injectedAfterAcceptedMutation,
      AtomicReference<byte[]> readRow,
      AtomicReference<org.apache.hadoop.hbase.client.Consistency> readConsistency) {
    return (Table)
        Proxy.newProxyInstance(
            Table.class.getClassLoader(),
            new Class<?>[] {Table.class},
            (proxy, method, arguments) -> {
              if (method.getName().equals("get")
                  && arguments != null
                  && arguments.length == 1
                  && arguments[0] instanceof Get get) {
                readRow.set(get.getRow().clone());
                readConsistency.set(get.getConsistency());
              }
              Object result = invoke(delegate, method, arguments);
              if (method.getName().equals("checkAndMutate")
                  && arguments != null
                  && arguments.length == 1
                  && arguments[0] instanceof CheckAndMutate
                  && result instanceof CheckAndMutateResult mutation
                  && mutation.isSuccess()
                  && injectedAfterAcceptedMutation.compareAndSet(false, true)) {
                throw new IOException(
                    "injected client-visible UNKNOWN after MiniCluster accepted the CAS");
              }
              return result;
            });
  }

  private static Object invoke(Object delegate, java.lang.reflect.Method method, Object[] arguments)
      throws Throwable {
    try {
      return method.invoke(delegate, arguments);
    } catch (InvocationTargetException failure) {
      throw failure.getCause();
    }
  }

  private static boolean containsAccessDenied(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof AccessDeniedException) {
        return true;
      }
    }
    return false;
  }

  private record BootstrapSetup(
      PlanContext context,
      BootstrapRegistryConfiguration configuration,
      HBaseBootstrapRegistryStore store,
      AtomicReference<String> credentialReference,
      AtomicReference<M3TableGroupInitializer.BootstrapTargetProfile> targetProfile,
      AtomicInteger targetDdlConnectionOpens,
      M3TableGroupInitializer.TargetTableDdlConnectionProvider targetConnections,
      List<TableName> plannedTables) {}

  private record UnknownCreateResultScenario(
      BootstrapSetup setup,
      AtomicBoolean unknownCreateResultInjected,
      AtomicBoolean tableListReadBackAfterUnknown) {}

  private record PartialCreateScenario(BootstrapSetup setup, AtomicInteger tableCreateAttempts) {}

  private record PlanContext(
      BootstrapPlan plan,
      BootstrapTargetBinding target,
      M3TableGroupPlan tableGroupPlan,
      SnapshotPinConfiguration pinConfiguration,
      BootstrapPlanInput input) {}

  private record DescriptorCase(
      String label,
      String family,
      int maxVersions,
      int ttlSeconds,
      Durability durability,
      boolean extraFamily) {}

  private record Attempt(HBaseBootstrapRegistryStore.Claim claim, boolean conflict) {
    private boolean accepted() {
      return claim != null;
    }
  }

  private record PermissionGrant(String name, Function<TableName, Permission> permission) {}
}
