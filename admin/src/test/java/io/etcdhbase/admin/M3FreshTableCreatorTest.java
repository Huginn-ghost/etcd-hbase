package io.etcdhbase.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryConfiguration;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.BootstrapPlanInput;
import io.etcdhbase.core.commit.SnapshotPinConfiguration;
import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.storage.SystemTableBinding;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.junit.jupiter.api.Test;

class M3FreshTableCreatorTest {
  @Test
  void freshTablesContainTheSelectedStorageFormatForBothLayouts() throws Exception {
    for (String file : List.of("history-table.json", "native-cell-versions.json")) {
      var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan(file, true));
      var admin = new MemoryAdmin();
      var created = M3FreshTableCreator.create(plan, admin);
      assertEquals(plan.source().tables().size(), created.tables().size());
      TableDescriptor systemDescriptor = admin.descriptors.get(plan.system().table());
      plan.system().validate(systemDescriptor);
      assertSystemCapabilityManifest(plan, systemDescriptor);
      plan.primary().validate(admin.descriptors.get(plan.primary().table()));
      plan.current().ifPresent(binding -> binding.validate(admin.descriptors.get(binding.table())));
      assertNull(
          admin.descriptors.get(plan.primary().table())
              .getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));
      assertEquals(plan.source().fingerprint(), created.planFingerprint());
    }
  }

  @Test
  void freshCompactionCategoryAlsoWritesTheRequiredDescriptorFormat() throws Exception {
    ObjectNode tree = InitializationFixtures.example("native-cell-versions.json", "m3_plan");
    ObjectNode group = (ObjectNode) tree.withArray("table_groups").get(0);
    ((ObjectNode) group.get("system_table")).withArray("record_categories")
        .add("RESULT")
        .add("COMPACTION");
    var plan = M3TableGroupPlan.from(
        TableGroupPlanFactory.create(InitializationFixtures.load(tree), "local", null));
    var admin = new MemoryAdmin();

    M3FreshTableCreator.create(plan, admin);

    TableDescriptor descriptor = admin.descriptors.get(plan.system().table());
    assertTrue(plan.system().supportsCompaction(descriptor));
    assertTrue(plan.system().supportsGcFencing(descriptor));
    assertSystemCapabilityManifest(plan, descriptor);
  }

  @Test
  void rejectsAnyPreexistingTargetTableWithoutWritingOrAdoptingIt() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("history-table.json", true));
    var admin = new MemoryAdmin();
    M3FreshTableCreator.create(plan, admin);
    int creates = admin.creates;
    assertThrows(IllegalArgumentException.class, () -> M3FreshTableCreator.create(plan, admin));
    assertEquals(creates, admin.creates);
  }

  @Test
  void lostCreateAcknowledgementStopsBeforeAnyFurtherTableIsCreated() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("history-table.json", true));
    var admin = new MemoryAdmin();
    admin.failAfterFirstCreate = true;
    var failure = assertThrows(M3FreshTableCreator.PartialCreationException.class,
        () -> M3FreshTableCreator.create(plan, admin));
    assertTrue(failure.observedCreated().isEmpty());
    assertEquals(1, admin.creates);
    assertEquals(1, admin.descriptors.size(), "the first server-side create may have succeeded");
    assertThrows(IllegalArgumentException.class, () -> M3FreshTableCreator.create(plan, admin));
    assertEquals(1, admin.creates);
  }

  @Test
  void bootstrapReadsBackAnUnknownCreateAndContinuesOnlyForTheSameOperation() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("history-table.json", true));
    var operation = registration(plan, 2);
    var admin = new MemoryAdmin();
    admin.failAfterFirstBootstrapCreate = true;

    List<TableName> created = M3FreshTableCreator.createBootstrap(plan, operation, admin);

    assertEquals(plan.source().tables().size(), created.size());
    assertEquals(plan.source().tables().size(), admin.creates);
    for (TableName table : created) {
      TableDescriptor descriptor = admin.descriptors.get(table);
      assertEquals(operation.operationId(), descriptor.getValue("etcdhbase.bootstrap.operation-id"));
      assertEquals(operation.plan().digest(), descriptor.getValue("etcdhbase.bootstrap.plan-digest"));
      assertEquals("7", descriptor.getValue("etcdhbase.bootstrap.generation"));
      if (table.equals(plan.system().table())) {
        assertSystemCapabilityManifest(plan, descriptor);
      }
    }
    assertEquals(
        created,
        M3FreshTableCreator.createBootstrap(plan, operation.markTablesCreated(), admin));
    assertEquals(plan.source().tables().size(), admin.creates);
  }

  @Test
  void bootstrapResumesAnExactPartialGroupAfterDescriptorReadbackWasUnavailable() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("history-table.json", true));
    var operation = registration(plan, 2);
    var admin = new MemoryAdmin();
    admin.failAfterFirstBootstrapCreate = true;
    admin.failNextDescriptorRead = true;

    var failure =
        assertThrows(
            M3FreshTableCreator.PartialBootstrapCreationException.class,
            () -> M3FreshTableCreator.createBootstrap(plan, operation, admin));

    assertTrue(failure.verifiedTables().isEmpty());
    assertEquals(1, admin.creates);
    assertEquals(1, admin.descriptors.size());
    List<TableName> resumed = M3FreshTableCreator.createBootstrap(plan, operation, admin);
    assertEquals(plan.source().tables().size(), resumed.size());
    assertEquals(plan.source().tables().size(), admin.creates);
  }

  @Test
  void bootstrapRejectsGcFenceExtensionDuringExistingTableRecovery() throws Exception {
    for (String fixture : List.of("history-table.json", "native-cell-versions.json")) {
      var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan(fixture, true));
      var operation = registration(plan, 2);
      var admin = new MemoryAdmin();
      M3FreshTableCreator.createBootstrap(plan, operation, admin);
      var binding = plan.system();
      admin.descriptors.compute(binding.table(), (table, descriptor) ->
          binding.withGcFencingCapability(binding.withCompactionCapability(descriptor)));
      var before = Map.copyOf(admin.descriptors);
      int creates = admin.creates;

      assertThrows(M3FreshTableCreator.BootstrapConflictException.class,
          () -> M3FreshTableCreator.createBootstrap(plan, operation, admin), fixture);
      assertEquals(before, admin.descriptors, fixture);
      assertEquals(creates, admin.creates, fixture);
    }
  }

  @Test
  void bootstrapRejectsGcFenceExtensionOnUnknownCreateReadback() throws Exception {
    for (String fixture : List.of("history-table.json", "native-cell-versions.json")) {
      var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan(fixture, true));
      var operation = registration(plan, 2);
      var admin = new MemoryAdmin();
      admin.extendSystemOnUnknownCreate = plan.system();

      var failure = assertThrows(M3FreshTableCreator.BootstrapConflictException.class,
          () -> M3FreshTableCreator.createBootstrap(plan, operation, admin), fixture);
      assertEquals(1, failure.getSuppressed().length, fixture);
      assertEquals(admin.creates, admin.descriptors.size(), fixture);
      assertTrue(plan.system().supportsGcFencing(admin.descriptors.get(plan.system().table())), fixture);
    }
  }

  @Test
  void bootstrapDoesNotContinueAfterInterruptedNamespaceCreationEvenIfItExists() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("history-table.json", true));
    var operation = registration(plan, 2);
    var admin = new MemoryAdmin();
    admin.interruptAfterCreatingNamespace = true;

    try {
      var failure =
          assertThrows(
              M3FreshTableCreator.PartialBootstrapCreationException.class,
              () -> M3FreshTableCreator.createBootstrap(plan, operation, admin));

      assertTrue(failure.getCause() instanceof InterruptedException);
      assertTrue(Thread.currentThread().isInterrupted());
      assertTrue(admin.namespaces.contains(plan.source().namespace()));
      assertEquals(0, admin.creates);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void bootstrapRejectsAConflictingPlanWithoutChangingExistingDescriptors() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("native-cell-versions.json", true));
    var original = registration(plan, 2);
    var changed = registration(plan, 3);
    var admin = new MemoryAdmin();
    M3FreshTableCreator.createBootstrap(plan, original, admin);
    Map<TableName, TableDescriptor> before = Map.copyOf(admin.descriptors);
    int creates = admin.creates;

    assertThrows(
        M3FreshTableCreator.BootstrapConflictException.class,
        () -> M3FreshTableCreator.createBootstrap(plan, changed, admin));

    assertEquals(before, admin.descriptors);
    assertEquals(creates, admin.creates);
  }

  private static void assertSystemCapabilityManifest(
      M3TableGroupPlan plan, TableDescriptor descriptor) {
    SchemaCapabilityManifest manifest =
        SchemaCapabilityManifest.parse(
            descriptor.getValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE));
    List<String> expectedCapabilityIds =
        plan.source().tables().stream()
            .filter(
                candidate ->
                    TableName.valueOf(plan.source().namespace(), candidate.tableName())
                        .equals(plan.system().table()))
            .flatMap(candidate -> candidate.recordCategories().stream())
            .map(category -> "system.record." + category.name())
            .sorted()
            .toList();
    assertEquals(
        expectedCapabilityIds,
        manifest.capabilities().stream().map(SchemaCapability::id).toList());
    assertTrue(
        manifest.capabilities().stream()
            .allMatch(
                capability ->
                    capability.minimumReaderVersion() == 1
                        && capability.minimumWriterVersion().isPresent()
                        && capability.minimumWriterVersion().getAsInt() == 1));
  }

  @Test
  void metadataReadyBootstrapNeverRecreatesAMissingTable() throws Exception {
    var plan = M3TableGroupPlan.from(TableGroupPlanFixtures.plan("history-table.json", true));
    var operation = registration(plan, 2);
    var admin = new MemoryAdmin();
    List<TableName> created = M3FreshTableCreator.createBootstrap(plan, operation, admin);
    var metadataReady = operation.markTablesCreated()
        .markMetadataReady("sha256:" + "ab".repeat(32));
    int creates = admin.creates;

    assertEquals(created, M3FreshTableCreator.createBootstrap(plan, metadataReady, admin));
    assertEquals(creates, admin.creates);

    admin.descriptors.remove(created.get(0));
    assertThrows(
        M3FreshTableCreator.BootstrapConflictException.class,
        () -> M3FreshTableCreator.createBootstrap(plan, metadataReady, admin));
    assertEquals(creates, admin.creates);
  }

  private static BootstrapRegistryRecord registration(M3TableGroupPlan plan, int pinShards) {
    var pins = new SnapshotPinConfiguration(pinShards, 16, Duration.ofMillis(60_000));
    var input = new BootstrapPlanInput(1, "bootstrap-request", 7);
    var bootstrap = io.etcdhbase.admin.BootstrapPlan.create(plan, pins, input);
    var target =
        new BootstrapTargetBinding(
            plan.source().hbaseProfile().id(),
            plan.source().namespace(),
            plan.source().tableGroupId(),
            input.generation());
    var configuration =
        new BootstrapRegistryConfiguration(
            "registry-admin",
            "bootstrap_registry",
            "secret://admin/registry-writer",
            "env://TARGET_DDL_ADMIN");
    return BootstrapRegistryRecord.newRegistration(configuration, target, bootstrap);
  }

  private static final class MemoryAdmin implements TableGroupAdmin {
    private final Set<String> namespaces = new HashSet<>();
    private final Map<TableName, TableDescriptor> descriptors = new HashMap<>();
    private final Map<TableName, List<RegionInfo>> regions = new HashMap<>();
    private int creates;
    private boolean failAfterFirstCreate;
    private boolean failAfterFirstBootstrapCreate;
    private boolean failNextDescriptorRead;
    private boolean interruptAfterCreatingNamespace;
    private SystemTableBinding extendSystemOnUnknownCreate;

    @Override public String clusterId() { return "fixture-cluster"; }
    @Override public List<String> listNamespaces() { return List.copyOf(namespaces); }
    @Override public void createNamespace(String namespace) throws Exception {
      namespaces.add(namespace);
      if (interruptAfterCreatingNamespace) {
        interruptAfterCreatingNamespace = false;
        throw new InterruptedException("fixture interrupted after namespace creation");
      }
    }
    @Override public List<TableName> listTableNames(String namespace) {
      return descriptors.keySet().stream()
          .filter(table -> table.getNamespaceAsString().equals(namespace)).sorted().toList();
    }
    @Override public TableDescriptor getDescriptor(TableName table) throws Exception {
      if (failNextDescriptorRead) {
        failNextDescriptorRead = false;
        throw new IOException("fixture could not read a newly created table descriptor");
      }
      return descriptors.get(table);
    }
    @Override public List<RegionInfo> getRegions(TableName table) { return regions.get(table); }
    @Override public boolean isEmpty(TableName table) { return true; }
    @Override public void createTable(TableDescriptor descriptor, byte[][] splits) throws Exception {
      creates++;
      var table = descriptor.getTableName();
      if (descriptors.putIfAbsent(table, descriptor) != null) {
        throw new org.apache.hadoop.hbase.TableExistsException(table);
      }
      var starts = new ArrayList<byte[]>();
      starts.add(new byte[0]);
      starts.addAll(Arrays.asList(splits));
      var created = new ArrayList<RegionInfo>();
      for (int index = 0; index < starts.size(); index++) {
        byte[] end = index + 1 == starts.size() ? new byte[0] : starts.get(index + 1);
        created.add(RegionInfoBuilder.newBuilder(table).setStartKey(starts.get(index)).setEndKey(end).build());
      }
      regions.put(table, List.copyOf(created));
      if (extendSystemOnUnknownCreate != null && extendSystemOnUnknownCreate.table().equals(table)) {
        var binding = extendSystemOnUnknownCreate;
        descriptors.put(table, binding.withGcFencingCapability(binding.withCompactionCapability(descriptor)));
        throw new IOException("fixture lost bootstrap create acknowledgement after descriptor changed");
      }
      if (failAfterFirstCreate) throw new IOException("fixture lost create acknowledgement");
      if (failAfterFirstBootstrapCreate) {
        failAfterFirstBootstrapCreate = false;
        throw new IOException("fixture lost bootstrap create acknowledgement");
      }
    }
  }
}
