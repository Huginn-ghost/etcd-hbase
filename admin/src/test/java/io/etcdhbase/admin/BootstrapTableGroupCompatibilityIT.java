package io.etcdhbase.admin;

import static io.etcdhbase.admin.HBaseOperationAwaiter.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryKey;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryReadOnlyReader;
import io.etcdhbase.admin.bootstrap.registry.HBaseBootstrapRegistryStore;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.request.RequestScope;
import io.etcdhbase.hbase.api.HBaseAccessVerifier;
import io.etcdhbase.hbase.codec.CommitControlMessages;
import io.etcdhbase.hbase.identity.HBaseAuthenticators;
import io.etcdhbase.hbase.identity.HBaseBackendIdentityProvider;
import io.etcdhbase.hbase.identity.KerberosUserContext;
import io.etcdhbase.hbase.probe.TemporaryHBaseClusterProcess;
import io.etcdhbase.hbase.probe.auth.PasswordDigestSaslServerFixture;
import io.etcdhbase.hbase.storage.HBaseCommitControlStore;
import io.etcdhbase.spi.identity.AuthenticationScope;
import io.etcdhbase.spi.identity.AuthorizedBackendIdentity;
import io.etcdhbase.spi.identity.BackendCredentials;
import io.etcdhbase.spi.identity.BackendIdentityException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.client.security.SecurityCapability;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.access.AccessControlConstants;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.access.UserPermission;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies persisted bootstrap evaluation and fail-closed cell-ACL handling against real HBase. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(600)
class BootstrapTableGroupCompatibilityIT {
  private static final byte[] REGISTRY_FAMILY = Bytes.toBytes("b");
  private static final byte[] REGISTRY_QUALIFIER = Bytes.toBytes("r");
  private static final byte[] CONTROL_STATE_QUALIFIER = Bytes.toBytes("s");
  private static final byte[] CELL_ACL_PROBE_ROW = Bytes.toBytes("j55-cell-acl-probe");
  private static final String RECORD_CATEGORIES = "etcdhbase.m0.record-categories";
  private static final List<FormatMarker> CAPABILITY_FORMATS =
      List.of(
          new FormatMarker("etcdhbase.m4.auxiliary-format"),
          new FormatMarker("etcdhbase.m4.event-index-format"),
          new FormatMarker("etcdhbase.m5.compaction-format"));
  private static final Duration OPERATION_TIMEOUT = Duration.ofSeconds(45);
  private static final SnapshotPinConfiguration PIN_CONFIGURATION =
      new SnapshotPinConfiguration(2, 16, Duration.ofSeconds(60));

  private final Set<TableName> ownedTables = new LinkedHashSet<>();
  private TemporaryHBaseClusterProcess cluster;
  private Configuration clusterConfiguration;
  private String realm;
  private KerberosUserContext descriptorUser;
  private KerberosUserContext registryWriterUser;
  private KerberosUserContext readOnlyUser;
  private Connection descriptorConnection;
  private Connection registryWriterConnection;
  private Connection readOnlyConnection;
  private Connection registryReadOnlyConnection;
  private TableName registryTable;
  private TableName cellAclProbeTable;
  private BootstrapRegistryConfiguration registryConfiguration;

  @BeforeAll
  void startSecureMiniClusterAndProvisionSeparatedIdentities() throws Exception {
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
    try (var credentials =
        new BackendCredentials(
            "reader@" + realm,
            PasswordDigestSaslServerFixture.FIXTURE_PASSWORD.toCharArray())) {
      readOnlyUser = KerberosUserContext.fromPassword(credentials);
    }

    descriptorConnection =
        ConnectionFactory.createConnection(clusterConfiguration, descriptorUser.user());
    registryWriterConnection =
        ConnectionFactory.createConnection(clusterConfiguration, registryWriterUser.user());
    readOnlyConnection = ConnectionFactory.createConnection(clusterConfiguration, readOnlyUser.user());
    registryReadOnlyConnection =
        ConnectionFactory.createConnection(clusterConfiguration, readOnlyUser.user());
    try (Admin admin = descriptorConnection.getAdmin()) {
      assertEquals("kerberos", clusterConfiguration.get("hbase.security.authentication"));
      assertTrue(clusterConfiguration.getBoolean("hbase.security.authorization", false));
      assertTrue(
          admin.getSecurityCapabilities().contains(SecurityCapability.AUTHORIZATION),
          "secure MiniCluster must expose authorization support");
      assertTrue(
          admin.getSecurityCapabilities().contains(SecurityCapability.CELL_AUTHORIZATION),
          "secure MiniCluster with HFile format 3 must expose cell authorization");
      assertNotNull(admin.getClusterMetrics().getClusterId());
    }

    registryTable = TableName.valueOf("j55_admission_registry_" + token());
    TableDescriptor registryDescriptor =
        TableDescriptorBuilder.newBuilder(registryTable)
            .setColumnFamily(
                ColumnFamilyDescriptorBuilder.newBuilder(REGISTRY_FAMILY)
                    .setMaxVersions(1)
                    .setTimeToLive(HConstants.FOREVER)
                    .build())
            .setDurability(Durability.SYNC_WAL)
            .build();
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.createTable(registryDescriptor);
    }
    registryConfiguration =
        new BootstrapRegistryConfiguration(
            "registry-admin",
            registryTable.getNameAsString(),
            "secret://test/registry-writer",
            "env://TARGET_TABLE_DDL");
    grantAndAwait(
        "keytab-user",
        registryPermission(Permission.Action.READ, Permission.Action.WRITE));
    grantAndAwait("reader", registryPermission(Permission.Action.READ));
  }

  @AfterEach
  void removeOnlyTablesCreatedByThisTest() throws Exception {
    if (descriptorConnection == null) {
      return;
    }
    try (Admin admin = descriptorConnection.getAdmin()) {
      for (TableName table : ownedTables) {
        if (admin.tableExists(table)) {
          if (admin.isTableEnabled(table)) {
            admin.disableTable(table);
          }
          admin.deleteTable(table);
        }
      }
    }
    ownedTables.clear();
    cellAclProbeTable = null;
  }

  @AfterAll
  void closeIdentitiesAndStopMiniCluster() throws Exception {
    Exception failure = null;
    if (registryTable != null && descriptorConnection != null) {
      try (Admin admin = descriptorConnection.getAdmin()) {
        if (admin.tableExists(registryTable)) {
          if (admin.isTableEnabled(registryTable)) {
            admin.disableTable(registryTable);
          }
          admin.deleteTable(registryTable);
        }
      } catch (Exception cleanupFailure) {
        failure = cleanupFailure;
      }
    }
    for (AutoCloseable resource :
        new AutoCloseable[] {
          readOnlyConnection,
          registryReadOnlyConnection,
          registryWriterConnection,
          descriptorConnection,
          readOnlyUser,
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

  @ParameterizedTest
  @ValueSource(strings = {"history-table.json", "native-cell-versions.json"})
  void evaluatesPersistedEvidenceAndRejectsCellAuthorizedAdmission(String fixture)
      throws Exception {
    PlanContext context = planContext(fixture);
    initializeFreshTableGroup(context);
    grantControlStateReadPermission(context);

    byte[] originalControlState = readControlValue(context);
    assertNotNull(originalControlState, "M3 initialization must create a real control row");
    assertLegacyAdmissionIsReadOnly(context, fixture);

    BootstrapRegistryRecord operation = registerBootstrapFormat(context);
    assertEquals(BootstrapRegistryPhase.TABLES_CREATED, operation.phase());
    Map<TableName, TableDescriptor> bootstrapDescriptors = readTargetDescriptors(context);
    assertCellPermissionsCannotAuthorizeAdmission(context);

    var registryEvidence =
        BootstrapTableGroupCompatibilityEvaluator.Evidence.present(operation);
    var controlEvidence = readControlEvidence(context);
    assertRegisteredAdmissionIsCompatible(context, fixture, registryEvidence, controlEvidence);
    assertGcFenceDescriptorIsCompatible(
        context, fixture, bootstrapDescriptors, registryEvidence, controlEvidence);
    assertDifferentGenerationAndPlanAreRejected(context, registryEvidence, controlEvidence);
    assertCapabilityDescriptorChangesAreRejected(
        context, fixture, bootstrapDescriptors, registryEvidence, controlEvidence);
    assertMissingControlStateIsRejected(context, registryEvidence, originalControlState);
    assertMissingRegistryOperationIsRejected(context);
  }

  private void grantControlStateReadPermission(PlanContext context) throws Exception {
    var system = context.tableGroupPlan().system();
    grantAndAwait(
        "reader",
        Permission.newBuilder(system.table())
            .withFamily(system.family())
            .withQualifier(CONTROL_STATE_QUALIFIER)
            .withActions(Permission.Action.READ)
            .build());
  }

  private void assertLegacyAdmissionIsReadOnly(PlanContext context, String fixture)
      throws IOException {
    var legacyRegistry =
        BootstrapTableGroupCompatibilityEvaluator.Evidence.<BootstrapRegistryRecord>notRead();
    var legacyControl = readControlEvidence(context);
    var legacy =
        evaluatePersistedEvidence(
            context, context.bootstrapPlan(), context.target(), legacyRegistry, legacyControl);
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
        legacy.readCompatibility(),
        fixture);
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        legacy.writeCompatibility(),
        fixture);
    assertTrue(
        legacy.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.LEGACY_FORMAT_READ_ONLY));
    assertEquals(
        BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.NOT_READ,
        legacyRegistry.status());
    assertEquals(
        BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.PRESENT,
        legacyControl.status());
  }

  private void assertCellPermissionsCannotAuthorizeAdmission(PlanContext context)
      throws Exception {
    assertReadOnlyIdentityCannotWrite(context);
    assertCellWriteAclIsEffective(context);
    assertCellScopedPermissionsCannotBeVerified(context);

    var admissionFailure =
        assertThrows(
            BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.class,
            () -> readWithoutSideEffects(context, context.bootstrapPlan(), context.target()));
    assertEquals(
        BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
        admissionFailure.reason());
    assertTrue(admissionFailure.getMessage().contains("cell-level"), admissionFailure.getMessage());
  }

  private void assertRegisteredAdmissionIsCompatible(
      PlanContext context,
      String fixture,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    var compatible =
        evaluatePersistedEvidence(
            context, context.bootstrapPlan(), context.target(), registry, control);
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
        compatible.readCompatibility(),
        fixture);
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.COMPATIBLE,
        compatible.writeCompatibility(),
        fixture);
    assertTrue(compatible.reasons().isEmpty(), fixture);
    assertEquals(
        BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.PRESENT,
        registry.status());
    assertEquals(
        BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.PRESENT,
        control.status());
  }

  private void assertDifferentGenerationAndPlanAreRejected(
      PlanContext context,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    BootstrapPlan nextGeneration =
        bootstrapPlan(context, context.target().generation() + 1, "next-generation-" + token());
    BootstrapTargetBinding nextTarget = target(context, context.target().generation() + 1);
    var wrongGeneration =
        evaluatePersistedEvidence(context, nextGeneration, nextTarget, registry, control);
    assertBothIncompatible(wrongGeneration);
    assertTrue(
        wrongGeneration.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_GENERATION_MISMATCH));

    BootstrapPlan wrongPlan =
        BootstrapPlan.create(
            context.tableGroupPlan(),
            new SnapshotPinConfiguration(
                PIN_CONFIGURATION.shardCount() + 1,
                PIN_CONFIGURATION.slotsPerShard(),
                PIN_CONFIGURATION.leaseDuration()),
            context.input());
    assertNotEquals(context.bootstrapPlan().digest(), wrongPlan.digest());
    var mismatchedPlan =
        evaluatePersistedEvidence(context, wrongPlan, context.target(), registry, control);
    assertBothIncompatible(mismatchedPlan);
    assertTrue(
        mismatchedPlan.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.BOOTSTRAP_PLAN_MISMATCH));
    assertTrue(
        mismatchedPlan.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISMATCH));
  }

  private void assertGcFenceDescriptorIsCompatible(
      PlanContext context,
      String fixture,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    var binding = context.tableGroupPlan().system();
    try {
      updateDescriptor(
          binding.table(),
          descriptor -> binding.withGcFencingCapability(binding.withCompactionCapability(descriptor)));
      assertRegisteredAdmissionIsCompatible(context, fixture, registry, control);
    } finally {
      restoreDescriptors(bootstrapDescriptors);
    }
  }

  private void assertCapabilityDescriptorChangesAreRejected(
      PlanContext context,
      String fixture,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    TableName systemTable = context.tableGroupPlan().system().table();
    String categories = bootstrapDescriptors.get(systemTable).getValue(RECORD_CATEGORIES);
    assertTrue(Arrays.asList(categories.split(",")).contains("RESULT"));

    assertRemovingARequiredCategoryIsRejected(
        context, bootstrapDescriptors, systemTable, categories, registry, control);
    assertUnknownRecordCategoryIsNotAdmitted(
        context, fixture, bootstrapDescriptors, systemTable, categories, registry, control);
    assertUnknownCapabilityFormatsRemainUnknown(
        context, fixture, bootstrapDescriptors, systemTable, registry, control);
    assertMissingCapabilityFormatMarkerIsRejected(
        context, bootstrapDescriptors, systemTable, categories, registry, control);
    assertMisplacedCapabilityFormatMarkerIsRejected(
        context,
        bootstrapDescriptors,
        context.tableGroupPlan().primary().table(),
        registry,
        control);
  }

  private void assertRemovingARequiredCategoryIsRejected(
      PlanContext context,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      TableName systemTable,
      String categories,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    try {
      updateDescriptor(
          systemTable,
          descriptor ->
              TableDescriptorBuilder.newBuilder(descriptor)
                  .setValue(RECORD_CATEGORIES, withoutCategory(categories, "RESULT"))
                  .build());
      var missingCapability =
          evaluatePersistedEvidence(
              context, context.bootstrapPlan(), context.target(), registry, control);
      assertBothIncompatible(missingCapability);
      assertTrue(
          missingCapability.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISSING));
    } finally {
      restoreDescriptors(bootstrapDescriptors);
    }
  }

  private void assertUnknownRecordCategoryIsNotAdmitted(
      PlanContext context,
      String fixture,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      TableName systemTable,
      String categories,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    try {
      updateDescriptor(
          systemTable,
          descriptor ->
              TableDescriptorBuilder.newBuilder(descriptor)
                  .setValue(RECORD_CATEGORIES, categories + ",FUTURE_CAPABILITY")
                  .build());
      var unknownCapability =
          evaluatePersistedEvidence(
              context, context.bootstrapPlan(), context.target(), registry, control);
      assertEquals(
          BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
          unknownCapability.readCompatibility(),
          fixture);
      assertEquals(
          BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
          unknownCapability.writeCompatibility(),
          fixture);
      assertTrue(
          unknownCapability.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN));
    } finally {
      restoreDescriptors(bootstrapDescriptors);
    }
  }

  private void assertUnknownCapabilityFormatsRemainUnknown(
      PlanContext context,
      String fixture,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      TableName systemTable,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    for (FormatMarker marker : CAPABILITY_FORMATS) {
      try {
        updateDescriptor(
            systemTable,
            descriptor ->
                TableDescriptorBuilder.newBuilder(descriptor)
                    .setValue(marker.key(), "future-format")
                    .build());
        var unknownFormat =
            evaluatePersistedEvidence(
                context, context.bootstrapPlan(), context.target(), registry, control);
        assertUnknownCapabilityFormat(unknownFormat, fixture + " " + marker.key());
      } finally {
        restoreDescriptors(bootstrapDescriptors);
      }
    }
  }

  private void assertMissingCapabilityFormatMarkerIsRejected(
      PlanContext context,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      TableName systemTable,
      String categories,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    try {
      updateDescriptor(
          systemTable,
          descriptor ->
              TableDescriptorBuilder.newBuilder(descriptor)
                  .setValue(RECORD_CATEGORIES, categories + ",COMPACTION")
                  .removeValue("etcdhbase.m5.compaction-format")
                  .build());
      var missingFormatMarker =
          evaluatePersistedEvidence(
              context, context.bootstrapPlan(), context.target(), registry, control);
      assertBothIncompatible(missingFormatMarker);
      assertTrue(
          missingFormatMarker.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH));
    } finally {
      restoreDescriptors(bootstrapDescriptors);
    }
  }

  private void assertMisplacedCapabilityFormatMarkerIsRejected(
      PlanContext context,
      Map<TableName, TableDescriptor> bootstrapDescriptors,
      TableName dataTable,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    try {
      updateDescriptor(
          dataTable,
          descriptor ->
              TableDescriptorBuilder.newBuilder(descriptor)
                  .setValue("etcdhbase.m4.auxiliary-format", "1")
                  .build());
      var misplacedFormatMarker =
          evaluatePersistedEvidence(
              context, context.bootstrapPlan(), context.target(), registry, control);
      assertBothIncompatible(misplacedFormatMarker);
      assertTrue(
          misplacedFormatMarker.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_MISMATCH));
    } finally {
      restoreDescriptors(bootstrapDescriptors);
    }
  }

  private void assertMissingControlStateIsRejected(
      PlanContext context,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      byte[] originalControlState)
      throws Exception {
    try {
      deleteControlRow(context);
      var missingControlEvidence = readControlEvidence(context);
      var missingControl =
          evaluatePersistedEvidence(
              context, context.bootstrapPlan(), context.target(), registry, missingControlEvidence);
      assertBothIncompatible(missingControl);
      assertEquals(
          BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.ABSENT,
          missingControlEvidence.status());
      assertTrue(
          missingControl.reasons().contains(
              BootstrapFormatDescriptorEvaluator.Reason.CONTROL_STATE_MISSING));
    } finally {
      initializeControlRow(context);
      assertArrayEquals(originalControlState, readControlValue(context));
    }
  }

  private void assertMissingRegistryOperationIsRejected(PlanContext context) throws IOException {
    deleteRegistryOperation(context);
    var missingRegistryEvidence =
        BootstrapTableGroupCompatibilityEvaluator.Evidence.<BootstrapRegistryRecord>absent();
    var skippedControlEvidence =
        BootstrapTableGroupCompatibilityEvaluator.Evidence.<ControlSnapshot>notRead();
    var missingRegistry =
        evaluatePersistedEvidence(
            context,
            context.bootstrapPlan(),
            context.target(),
            missingRegistryEvidence,
            skippedControlEvidence);
    assertBothIncompatible(missingRegistry);
    assertTrue(
        missingRegistry.reasons().contains(
            BootstrapFormatDescriptorEvaluator.Reason.REGISTRY_OPERATION_MISSING));
    assertEquals(
        BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.ABSENT,
        missingRegistryEvidence.status());
    assertEquals(
        BootstrapTableGroupCompatibilityEvaluator.EvidenceStatus.NOT_READ,
        skippedControlEvidence.status());
  }

  private PlanContext planContext(String fixture) throws Exception {
    String namespace = "j55_admission_" + token();
    ObjectNode tree = InitializationFixtures.example(fixture, namespace);
    ObjectNode profile = (ObjectNode) tree.withArray("hbase_profiles").get(0);
    profile.put("quorum", clusterConfiguration.get("hbase.zookeeper.quorum"));
    profile.put(
        "client_port",
        clusterConfiguration.getInt("hbase.zookeeper.property.clientPort", -1));
    profile.put("authentication_mode", "CREDENTIAL_REFERENCE");
    profile.put("credential_reference", "secret://test/runtime-data");
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    group.put("identity_provider_id", "j55-admission-operator");
    ((ObjectNode) group.get("system_table")).withArray("record_categories").add("RESULT");

    var source = TableGroupPlanFactory.create(InitializationFixtures.load(tree), "local", null);
    M3TableGroupPlan tableGroupPlan = M3TableGroupPlan.from(source);
    BootstrapPlanInput input =
        new BootstrapPlanInput(
            BootstrapPlanInput.CURRENT_SCHEMA_VERSION, "admission-" + token(), 7);
    BootstrapPlan bootstrapPlan =
        BootstrapPlan.create(tableGroupPlan, PIN_CONFIGURATION, input);
    BootstrapTargetBinding target =
        new BootstrapTargetBinding(
            source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), input.generation());
    return new PlanContext(tableGroupPlan, input, bootstrapPlan, target);
  }

  private void initializeFreshTableGroup(PlanContext context) throws Exception {
    var source = context.tableGroupPlan().source();
    try (HBaseBackendIdentityProvider provider = trustedAdminProvider(context)) {
      AuthorizedBackendIdentity identity =
          await(
              provider
                  .activateTrusted(
                      () ->
                          KerberosUserContext.fromKeytab(
                              "admin@" + realm,
                              Path.of(
                                  clusterConfiguration.get(
                                      "etcdhbase.test.security.admin.keytab"))))
                  .toCompletableFuture(), OPERATION_TIMEOUT);
      var initialized =
          M3TableGroupInitializer.initializeFresh(
              context.tableGroupPlan(),
              "sha256:" + source.fingerprint(),
              identity,
              provider,
              PIN_CONFIGURATION);
      assertEquals(source.tables().size(), initialized.tables().size());
      ownedTables.addAll(initialized.tables());
    }
  }

  private HBaseBackendIdentityProvider trustedAdminProvider(PlanContext context) {
    var source = context.tableGroupPlan().source();
    Permission namespacePermission =
        Permission.newBuilder(source.hbaseProfile().namespace())
            .withActions(
                Permission.Action.CREATE,
                Permission.Action.ADMIN,
                Permission.Action.READ,
                Permission.Action.WRITE)
            .build();
    HBaseAccessVerifier verifier =
        (connection, ignored) ->
            connection
                .getAdmin()
                .hasUserPermissions(List.of(namespacePermission))
                .thenCompose(
                    allowed ->
                        List.of(true).equals(allowed)
                            ? CompletableFuture.completedFuture(null)
                            : CompletableFuture.failedFuture(
                                new BackendIdentityException(
                                    BackendIdentityException.Reason.INSUFFICIENT_PERMISSION)));
    return new HBaseBackendIdentityProvider(
        source.identityProviderId(),
        new AuthenticationScope(source.tableGroupId(), source.hbaseProfile().id()),
        clusterConfiguration,
        HBaseAuthenticators.kerberosPassword(),
        verifier,
        1,
        1,
        OPERATION_TIMEOUT);
  }

  private BootstrapRegistryRecord registerBootstrapFormat(PlanContext context) throws Exception {
    BootstrapRegistryRecord requested =
        BootstrapRegistryRecord.newRegistration(
            registryConfiguration, context.target(), context.bootstrapPlan());
    try (Admin admin = descriptorConnection.getAdmin()) {
      HBaseBootstrapRegistryStore store =
          HBaseBootstrapRegistryStore.open(
              admin, registryWriterConnection, registryConfiguration, context.target());
      var claim = store.claim(requested);
      assertEquals(BootstrapRegistryPhase.NEW, claim.storedRecord().phase());
      for (TableName table : plannedTables(context)) {
        TableDescriptor before = admin.getDescriptor(table);
        admin.modifyTable(addBootstrapMarkers(before, claim.storedRecord()));
      }
      return store.markTablesCreated(claim.storedRecord());
    }
  }

  private static TableDescriptor addBootstrapMarkers(
      TableDescriptor descriptor, BootstrapRegistryRecord operation) {
    return TableDescriptorBuilder.newBuilder(descriptor)
        .setValue(
            BootstrapDescriptorAttributes.FORMAT_VERSION,
            BootstrapDescriptorAttributes.CURRENT_FORMAT_VERSION)
        .setValue(
            BootstrapDescriptorAttributes.TARGET_PROFILE_ID,
            operation.targetBinding().targetProfileId())
        .setValue(
            BootstrapDescriptorAttributes.GENERATION,
            Long.toString(operation.targetBinding().generation()))
        .setValue(BootstrapDescriptorAttributes.PLAN_DIGEST, operation.plan().digest())
        .setValue(BootstrapDescriptorAttributes.OPERATION_ID, operation.operationId())
        .build();
  }

  private void initializeControlRow(PlanContext context) throws Exception {
    var binding = context.tableGroupPlan().system();
    try (HBaseBackendIdentityProvider provider = trustedAdminProvider(context)) {
      AuthorizedBackendIdentity identity =
          await(
              provider
                  .activateTrusted(
                      () ->
                          KerberosUserContext.fromKeytab(
                              "admin@" + realm,
                              Path.of(
                                  clusterConfiguration.get(
                                      "etcdhbase.test.security.admin.keytab"))))
                  .toCompletableFuture(), OPERATION_TIMEOUT);
      try (RequestScope scope = RequestScope.withTimeout(OPERATION_TIMEOUT)) {
        var control =
            await(HBaseCommitControlStore.open(provider, identity, binding, scope), OPERATION_TIMEOUT);
        assertTrue(
            await(
                control.initializeIfAbsent(
                    CommitState.initial(binding.profileFingerprint(), 1), scope),
                OPERATION_TIMEOUT));
      }
    }
  }

  private void assertCellWriteAclIsEffective(PlanContext context) throws Exception {
    var binding = context.tableGroupPlan().system();
    cellAclProbeTable = TableName.valueOf("j55_cell_acl_probe_" + token());
    ownedTables.add(cellAclProbeTable);
    TableDescriptor probeDescriptor =
        TableDescriptorBuilder.newBuilder(cellAclProbeTable)
            .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(binding.family()).build())
            .setDurability(Durability.SYNC_WAL)
            .setValue(AccessControlConstants.CF_ATTRIBUTE_EARLY_OUT, "false")
            .build();
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.createTable(probeDescriptor);
    }
    grantAndAwait(
        "reader",
        Permission.newBuilder(cellAclProbeTable)
            .withFamily(binding.family())
            .withActions(Permission.Action.READ)
            .build());

    byte[] before = Bytes.toBytes("cell-acl-before");
    byte[] after = Bytes.toBytes("cell-acl-after");
    Put aclPut =
        new Put(CELL_ACL_PROBE_ROW)
            .addColumn(binding.family(), CONTROL_STATE_QUALIFIER, before);
    aclPut.setACL("reader", new Permission(Permission.Action.WRITE));
    try (Table table = descriptorConnection.getTable(cellAclProbeTable)) {
      table.put(aclPut);
    }

    try (Admin identityAdmin = readOnlyConnection.getAdmin()) {
      assertEquals(
          List.of(false),
          identityAdmin.hasUserPermissions(
              List.of(
                  Permission.newBuilder(cellAclProbeTable)
                      .withActions(Permission.Action.WRITE)
                      .build())),
          "cell ACL must not appear as table-scoped WRITE permission");
    }

    try (Table table = readOnlyConnection.getTable(cellAclProbeTable)) {
      table.put(
          new Put(CELL_ACL_PROBE_ROW)
              .addColumn(binding.family(), CONTROL_STATE_QUALIFIER, after));
    }
    try (Table table = descriptorConnection.getTable(cellAclProbeTable)) {
      assertArrayEquals(
          after,
          table.get(
                  new Get(CELL_ACL_PROBE_ROW)
                      .addColumn(binding.family(), CONTROL_STATE_QUALIFIER))
              .getValue(binding.family(), CONTROL_STATE_QUALIFIER));
    }
  }

  private void assertCellScopedPermissionsCannotBeVerified(PlanContext context) throws Exception {
    var binding = context.tableGroupPlan().system();
    assertNotNull(cellAclProbeTable);
    try (Admin permissionReader = descriptorConnection.getAdmin()) {
      var failure =
          assertThrows(
              BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.class,
              () ->
                  BootstrapReadOnlyPermissionVerifier.requireReadOnlyScope(
                      permissionReader,
                      readOnlyConnection,
                      cellAclProbeTable,
                      binding.family(),
                      CONTROL_STATE_QUALIFIER));
      assertEquals(
          BootstrapReadOnlyPermissionVerifier.ReadOnlyIdentityException.Reason.PERMISSION_UNVERIFIABLE,
          failure.reason());
      assertTrue(failure.getMessage().contains("cell-level"), failure.getMessage());
    }
  }

  private BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluatePersistedEvidence(
      PlanContext context,
      BootstrapPlan plan,
      BootstrapTargetBinding target,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<BootstrapRegistryRecord> registry,
      BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> control)
      throws IOException {
    ReadSnapshot before = snapshot(context);
    Map<TableName, TableDescriptor> descriptors = readTargetDescriptors(context);
    Optional<String> backendClusterId;
    try (Admin admin = descriptorConnection.getAdmin()) {
      backendClusterId = Optional.ofNullable(admin.getClusterMetrics().getClusterId());
    }
    var evaluation =
        BootstrapTableGroupCompatibilityEvaluator.evaluate(
            context.tableGroupPlan(), plan, target, backendClusterId, descriptors, registry, control);
    assertEquals(before, snapshot(context), "descriptor evaluation must not mutate HBase state");
    return evaluation;
  }

  private BootstrapTableGroupCompatibilityEvaluator.Evidence<ControlSnapshot> readControlEvidence(
      PlanContext context) throws IOException {
    byte[] encoded = readControlValue(context);
    if (encoded == null) {
      return BootstrapTableGroupCompatibilityEvaluator.Evidence.absent();
    }
    try {
      return BootstrapTableGroupCompatibilityEvaluator.Evidence.present(
          new ControlSnapshot(CommitControlMessages.decode(encoded), encoded));
    } catch (IllegalArgumentException | IllegalStateException invalidState) {
      return BootstrapTableGroupCompatibilityEvaluator.Evidence.unverifiable();
    }
  }

  private HBaseBootstrapTableGroupAdmissionReader.ReadOnlyResult readWithoutSideEffects(
      PlanContext context, BootstrapPlan plan, BootstrapTargetBinding target) throws Exception {
    ReadSnapshot before = snapshot(context);
    try {
      HBaseBootstrapTableGroupAdmissionReader.ReadOnlyResult result;
      try (Admin descriptorReader = descriptorConnection.getAdmin()) {
        HBaseBootstrapRegistryReadOnlyReader registryReader =
            HBaseBootstrapRegistryReadOnlyReader.open(
                descriptorReader, registryReadOnlyConnection, registryConfiguration, target);
        var reader =
            new HBaseBootstrapTableGroupAdmissionReader(
                descriptorReader, descriptorReader, readOnlyConnection, registryReader);
        result = reader.read(context.tableGroupPlan(), plan, target);
      }
      assertEquals(before, snapshot(context), "admission read must not mutate HBase state");
      return result;
    } catch (IOException admissionFailure) {
      assertEquals(before, snapshot(context), "failed admission read must not mutate HBase state");
      throw admissionFailure;
    }
  }

  private static void assertUnknownCapabilityFormat(
      BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluation, String context) {
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        evaluation.readCompatibility(),
        context);
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.UNKNOWN,
        evaluation.writeCompatibility(),
        context);
    assertTrue(
        evaluation.reasons().contains(BootstrapFormatDescriptorEvaluator.Reason.CAPABILITY_UNKNOWN),
        context);
  }

  private ReadSnapshot snapshot(PlanContext context) throws IOException {
    Set<String> tableNames = new TreeSet<>();
    Map<String, TableDescriptor> descriptors = new TreeMap<>();
    try (Admin admin = descriptorConnection.getAdmin()) {
      for (TableName table : admin.listTableNames()) {
        tableNames.add(table.getNameAsString());
      }
      for (TableName table : plannedTables(context)) {
        descriptors.put(table.getNameAsString(), admin.getDescriptor(table));
      }
      descriptors.put(registryTable.getNameAsString(), admin.getDescriptor(registryTable));
      if (cellAclProbeTable != null && admin.tableExists(cellAclProbeTable)) {
        descriptors.put(
            cellAclProbeTable.getNameAsString(), admin.getDescriptor(cellAclProbeTable));
      }
    }
    List<CellSnapshot> cellAclProbeCells =
        cellAclProbeTable == null
            ? List.of()
            : readControlCells(
                cellAclProbeTable,
                CELL_ACL_PROBE_ROW,
                context.tableGroupPlan().system().family());
    return new ReadSnapshot(
        tableNames,
        descriptors,
        readRegistryCells(),
        readControlCells(context.tableGroupPlan().system().table(),
            context.tableGroupPlan().system().controlRow(),
            context.tableGroupPlan().system().family()),
        cellAclProbeCells);
  }

  private Map<TableName, TableDescriptor> readTargetDescriptors(PlanContext context)
      throws IOException {
    Map<TableName, TableDescriptor> descriptors = new LinkedHashMap<>();
    try (Admin admin = descriptorConnection.getAdmin()) {
      for (TableName table : plannedTables(context)) {
        descriptors.put(table, admin.getDescriptor(table));
      }
    }
    return Map.copyOf(descriptors);
  }

  private void restoreDescriptors(Map<TableName, TableDescriptor> descriptors) throws IOException {
    try (Admin admin = descriptorConnection.getAdmin()) {
      for (TableDescriptor descriptor : descriptors.values()) {
        admin.modifyTable(descriptor);
      }
    }
  }

  private void updateDescriptor(TableName table, UnaryOperator<TableDescriptor> update)
      throws IOException {
    try (Admin admin = descriptorConnection.getAdmin()) {
      admin.modifyTable(update.apply(admin.getDescriptor(table)));
    }
  }

  private Map<String, List<CellSnapshot>> readRegistryCells() throws IOException {
    Map<String, List<CellSnapshot>> cells = new TreeMap<>();
    try (Table table = descriptorConnection.getTable(registryTable);
        ResultScanner scanner =
            table.getScanner(new Scan().addColumn(REGISTRY_FAMILY, REGISTRY_QUALIFIER))) {
      for (Result row : scanner) {
        cells.put(HexFormat.of().formatHex(row.getRow()), cellSnapshots(row));
      }
    }
    return Map.copyOf(cells);
  }

  private List<CellSnapshot> readControlCells(
      TableName tableName, byte[] row, byte[] family) throws IOException {
    try (Table table = descriptorConnection.getTable(tableName)) {
      Result result =
          table.get(
              new Get(row).addFamily(family).setConsistency(Consistency.STRONG));
      return cellSnapshots(result);
    }
  }

  private byte[] readControlValue(PlanContext context) throws IOException {
    var binding = context.tableGroupPlan().system();
    try (Table table = descriptorConnection.getTable(binding.table())) {
      byte[] value =
          table
              .get(
                  new Get(binding.controlRow())
                      .addColumn(binding.family(), CONTROL_STATE_QUALIFIER)
                      .setConsistency(Consistency.STRONG))
              .getValue(binding.family(), CONTROL_STATE_QUALIFIER);
      return value == null ? null : value.clone();
    }
  }

  private static List<CellSnapshot> cellSnapshots(Result result) {
    Cell[] cells = result.rawCells();
    if (cells == null || cells.length == 0) {
      return List.of();
    }
    return Arrays.stream(cells).map(BootstrapTableGroupCompatibilityIT::cellSnapshot).toList();
  }

  private static CellSnapshot cellSnapshot(Cell cell) {
    return new CellSnapshot(
        HexFormat.of().formatHex(CellUtil.cloneRow(cell)),
        HexFormat.of().formatHex(CellUtil.cloneFamily(cell)),
        HexFormat.of().formatHex(CellUtil.cloneQualifier(cell)),
        cell.getTimestamp(),
        cell.getTypeByte(),
        HexFormat.of().formatHex(CellUtil.cloneValue(cell)));
  }

  private void deleteControlRow(PlanContext context) throws IOException {
    var binding = context.tableGroupPlan().system();
    try (Table table = descriptorConnection.getTable(binding.table())) {
      table.delete(new Delete(binding.controlRow()));
    }
  }

  private void deleteRegistryOperation(PlanContext context) throws IOException {
    try (Table table = descriptorConnection.getTable(registryTable)) {
      table.delete(new Delete(BootstrapRegistryKey.forTarget(context.target()).rowKeyBytes()));
    }
  }

  private void assertReadOnlyIdentityCannotWrite(PlanContext context) throws Exception {
    IOException registryWrite;
    try (Table table = readOnlyConnection.getTable(registryTable)) {
      registryWrite =
          assertThrows(
              IOException.class,
              () ->
                  table.put(
                      new Put(Bytes.toBytes("read-only-registry-" + token()))
                          .addColumn(
                              REGISTRY_FAMILY,
                              REGISTRY_QUALIFIER,
                              Bytes.toBytes("must-not-write"))));
    }
    assertTrue(containsAccessDenied(registryWrite), registryWrite.toString());

    var binding = context.tableGroupPlan().system();
    IOException targetWrite;
    try (Table table = readOnlyConnection.getTable(binding.table())) {
      targetWrite =
          assertThrows(
              IOException.class,
              () ->
                  table.put(
                      new Put(Bytes.toBytes("read-only-target-" + token()))
                          .addColumn(
                              binding.family(),
                              CONTROL_STATE_QUALIFIER,
                              Bytes.toBytes("must-not-write"))));
    }
    assertTrue(containsAccessDenied(targetWrite), targetWrite.toString());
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

  private Permission registryPermission(Permission.Action... actions) {
    return Permission.newBuilder(registryTable)
        .withFamily(REGISTRY_FAMILY)
        .withQualifier(REGISTRY_QUALIFIER)
        .withActions(actions)
        .build();
  }

  private static List<TableName> plannedTables(PlanContext context) {
    String namespace = context.tableGroupPlan().source().namespace();
    return context.tableGroupPlan().source().tables().stream()
        .map(table -> TableName.valueOf(namespace, table.tableName()))
        .toList();
  }

  private static BootstrapPlan bootstrapPlan(
      PlanContext context, long generation, String requestId) {
    return BootstrapPlan.create(
        context.tableGroupPlan(),
        PIN_CONFIGURATION,
        new BootstrapPlanInput(
            BootstrapPlanInput.CURRENT_SCHEMA_VERSION, requestId, generation));
  }

  private static BootstrapTargetBinding target(PlanContext context, long generation) {
    var source = context.tableGroupPlan().source();
    return new BootstrapTargetBinding(
        source.hbaseProfile().id(), source.namespace(), source.tableGroupId(), generation);
  }

  private static String withoutCategory(String categories, String omitted) {
    return Arrays.stream(categories.split(","))
        .filter(category -> !category.equals(omitted))
        .collect(Collectors.joining(","));
  }

  private static void assertBothIncompatible(
      BootstrapTableGroupCompatibilityEvaluator.Evaluation evaluation) {
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.readCompatibility());
    assertEquals(
        BootstrapFormatDescriptorEvaluator.Compatibility.INCOMPATIBLE,
        evaluation.writeCompatibility());
  }

  private static boolean containsAccessDenied(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof AccessDeniedException) {
        return true;
      }
    }
    return false;
  }

  private static String token() {
    return UUID.randomUUID().toString().replace("-", "");
  }

  private record PlanContext(
      M3TableGroupPlan tableGroupPlan,
      BootstrapPlanInput input,
      BootstrapPlan bootstrapPlan,
      BootstrapTargetBinding target) {}

  private record FormatMarker(String key) {}

  private record CellSnapshot(
      String row,
      String family,
      String qualifier,
      long timestamp,
      byte type,
      String value) {}

  private record ReadSnapshot(
      Set<String> tables,
      Map<String, TableDescriptor> descriptors,
      Map<String, List<CellSnapshot>> registryCells,
      List<CellSnapshot> controlCells,
      List<CellSnapshot> cellAclProbeCells) {
    private ReadSnapshot {
      tables = Set.copyOf(tables);
      descriptors = Map.copyOf(descriptors);
      registryCells =
          registryCells.entrySet().stream()
              .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> List.copyOf(entry.getValue())));
      controlCells = List.copyOf(controlCells);
      cellAclProbeCells = List.copyOf(cellAclProbeCells);
    }
  }
}
