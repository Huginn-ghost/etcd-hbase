package io.etcdhbase.admin;

import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryPhase;
import io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryRecord;
import io.etcdhbase.admin.bootstrap.registry.BootstrapTargetBinding;
import io.etcdhbase.admin.config.InitializationConfiguration.TableSchemaCandidate;
import io.etcdhbase.core.schema.SchemaCapability;
import io.etcdhbase.core.schema.SchemaCapabilityManifest;
import io.etcdhbase.hbase.storage.StorageTableBinding;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.NamespaceExistException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;

/** Creates fresh M3 tables and resumes bootstrap tables only for the exact registered operation. */
final class M3FreshTableCreator {
  private static final String STORAGE_ATTRIBUTE_PREFIX = "etcdhbase.storage.";
  private static final String SYSTEM_RECORD_CAPABILITY_PREFIX = "system.record.";
  private static final int SYSTEM_RECORD_CAPABILITY_VERSION = 1;

  private M3FreshTableCreator() {}

  static FreshTables create(M3TableGroupPlan plan, TableGroupAdmin admin) throws Exception {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(admin, "admin");
    String clusterId = admin.clusterId();
    if (clusterId == null || clusterId.isBlank()) {
      throw new IllegalStateException("backend cluster identity is unavailable");
    }
    List<PlannedHBaseTable> planned = plan.source().tables().stream()
        .map(table -> planned(plan, table, clusterId)).toList();
    ensureNamespace(plan.source().namespace(), admin);
    List<TableName> existing = admin.listTableNames(plan.source().namespace());
    Set<TableName> permitted = plan.source().configuredNamespaceTableNames().stream()
        .map(name -> TableName.valueOf(plan.source().namespace(), name)).collect(Collectors.toUnmodifiableSet());
    if (existing.stream().anyMatch(table -> !permitted.contains(table))) {
      throw new IllegalArgumentException("namespace contains a table outside the configured scope");
    }
    Set<TableName> target = planned.stream().map(table -> table.descriptor().getTableName())
        .collect(Collectors.toUnmodifiableSet());
    if (existing.stream().anyMatch(target::contains)) {
      throw new IllegalArgumentException("M3 initialization requires fresh tables");
    }
    List<TableName> created = new ArrayList<>();
    try {
      for (PlannedHBaseTable table : planned) {
        admin.createTable(table.descriptor(), table.splitKeys());
        created.add(table.descriptor().getTableName());
      }
      for (PlannedHBaseTable table : planned) {
        TableName name = table.descriptor().getTableName();
        if (!table.matches(admin.getDescriptor(name))
            || !table.matchesInitialRegions(admin.getRegions(name)) || !admin.isEmpty(name)) {
          throw new IllegalStateException("new M3 table failed its schema, split, or emptiness check");
        }
      }
      return new FreshTables(created, plan.source().fingerprint());
    } catch (Exception failure) {
      // The last create may have succeeded despite a lost acknowledgement. Never roll back or
      // infer freshness from the observed list; a subsequent attempt must refuse existing tables.
      throw new PartialCreationException(created, failure);
    }
  }

  /**
   * Creates or resumes only tables carrying the exact persisted bootstrap operation identity.
   * Existing tables are never altered or deleted; the caller advances the registry only after
   * this method has verified the complete empty table group.
   */
  static List<TableName> createBootstrap(
      M3TableGroupPlan plan, BootstrapRegistryRecord operation, TableGroupAdmin admin)
      throws Exception {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(operation, "operation");
    Objects.requireNonNull(admin, "admin");
    requireTargetMatches(plan, operation.targetBinding());

    String clusterId = admin.clusterId();
    if (clusterId == null || clusterId.isBlank()) {
      throw new IllegalStateException("backend cluster identity is unavailable");
    }
    List<PlannedHBaseTable> planned =
        plan.source().tables().stream()
            .map(
                table ->
                    planned(plan, table, clusterId, operation))
            .toList();

    boolean tablesCreated =
        operation.phase() == BootstrapRegistryPhase.TABLES_CREATED
            || operation.phase() == BootstrapRegistryPhase.METADATA_READY
            || operation.phase() == BootstrapRegistryPhase.ACTIVE;
    ensureBootstrapNamespace(plan.source().namespace(), tablesCreated, admin);
    List<TableName> existingNames = admin.listTableNames(plan.source().namespace());
    verifyNamespaceScope(plan, existingNames);
    List<PlannedHBaseTable> existing =
        planned.stream()
            .filter(table -> existingNames.contains(table.descriptor().getTableName()))
            .toList();
    verifyExistingBootstrapTables(existing, admin);

    if (tablesCreated) {
      if (existing.size() != planned.size()) {
        throw bootstrapConflict("TABLES_CREATED operation is missing a registered table");
      }
      return planned.stream().map(table -> table.descriptor().getTableName()).toList();
    }

    List<TableName> verifiedTables = new ArrayList<>();
    existing.stream()
        .map(table -> table.descriptor().getTableName())
        .forEach(verifiedTables::add);
    for (PlannedHBaseTable table : planned) {
      createOrRecoverBootstrapTable(
          plan.source().namespace(), table, existingNames, verifiedTables, admin);
    }

    verifyCompleteBootstrapGroup(planned, admin);
    return planned.stream().map(table -> table.descriptor().getTableName()).toList();
  }

  private static void verifyExistingBootstrapTables(
      List<PlannedHBaseTable> existing, TableGroupAdmin admin) throws Exception {
    for (PlannedHBaseTable table : existing) {
      verifyBootstrapTable(table, admin);
    }
  }

  private static void createOrRecoverBootstrapTable(
      String namespace,
      PlannedHBaseTable table,
      List<TableName> existingNames,
      List<TableName> verifiedTables,
      TableGroupAdmin admin)
      throws Exception {
    TableName name = table.descriptor().getTableName();
    if (existingNames.contains(name)) {
      return;
    }
    try {
      admin.createTable(table.descriptor(), table.splitKeys());
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new PartialBootstrapCreationException(verifiedTables, interrupted);
    } catch (Exception unknownCreateResult) {
      recoverUnknownBootstrapCreate(namespace, table, verifiedTables, admin, unknownCreateResult);
      return;
    }
    verifyBootstrapTable(table, admin);
    verifiedTables.add(name);
  }

  private static void recoverUnknownBootstrapCreate(
      String namespace,
      PlannedHBaseTable table,
      List<TableName> verifiedTables,
      TableGroupAdmin admin,
      Exception unknownCreateResult)
      throws Exception {
    TableName name = table.descriptor().getTableName();
    try {
      if (!admin.listTableNames(namespace).contains(name)) {
        throw new PartialBootstrapCreationException(verifiedTables, unknownCreateResult);
      }
      verifyBootstrapTable(table, admin);
      verifiedTables.add(name);
    } catch (BootstrapConflictException conflict) {
      conflict.addSuppressed(unknownCreateResult);
      throw conflict;
    } catch (PartialBootstrapCreationException unresolved) {
      throw unresolved;
    } catch (Exception readbackFailure) {
      unknownCreateResult.addSuppressed(readbackFailure);
      throw new PartialBootstrapCreationException(verifiedTables, unknownCreateResult);
    }
  }

  private static void verifyCompleteBootstrapGroup(
      List<PlannedHBaseTable> planned, TableGroupAdmin admin) throws Exception {
    for (PlannedHBaseTable table : planned) {
      verifyBootstrapTable(table, admin);
    }
  }

  private static void ensureNamespace(String namespace, TableGroupAdmin admin) throws Exception {
    if (admin.listNamespaces().contains(namespace)) return;
    try {
      admin.createNamespace(namespace);
    } catch (NamespaceExistException concurrent) {
      // The table-scope and freshness checks below still run after concurrent namespace creation.
    }
  }

  static PlannedHBaseTable planned(M3TableGroupPlan plan,
      TableSchemaCandidate table, String clusterId) {
    PlannedHBaseTable base = PlannedHBaseTable.from(plan.source(), table, clusterId);
    return addStorageAttributes(plan, table, base);
  }

  private static PlannedHBaseTable planned(
      M3TableGroupPlan plan,
      TableSchemaCandidate table,
      String clusterId,
      BootstrapRegistryRecord operation) {
    PlannedHBaseTable base =
        PlannedHBaseTable.fromBootstrap(plan.source(), table, clusterId, operation);
    return addStorageAttributes(plan, table, base);
  }

  private static PlannedHBaseTable addStorageAttributes(
      M3TableGroupPlan plan, TableSchemaCandidate table, PlannedHBaseTable base) {
    TableName name = base.descriptor().getTableName();
    StorageTableBinding binding =
        name.equals(plan.primary().table())
            ? plan.primary()
            : plan.current().filter(value -> value.table().equals(name)).orElse(null);
    if (binding == null) {
      if (!name.equals(plan.system().table())) {
        throw new IllegalArgumentException("unexpected M3 table");
      }
      return withSystemCapabilityManifest(plan, base, table);
    }

    TableDescriptorBuilder descriptor = TableDescriptorBuilder.newBuilder(base.descriptor());
    binding
        .descriptor()
        .getValues()
        .forEach(
            (key, value) -> {
              if (Bytes.toString(key.copyBytes()).startsWith(STORAGE_ATTRIBUTE_PREFIX)) {
                descriptor.setValue(key, value);
              }
            });
    return new PlannedHBaseTable(descriptor.build(), base.splitKeys());
  }

  private static PlannedHBaseTable withSystemCapabilityManifest(
      M3TableGroupPlan plan, PlannedHBaseTable planned, TableSchemaCandidate table) {
    List<SchemaCapability> capabilities =
        table.recordCategories().stream()
            .map(
                category ->
                    new SchemaCapability(
                        SYSTEM_RECORD_CAPABILITY_PREFIX + category.name(),
                        SYSTEM_RECORD_CAPABILITY_VERSION,
                        OptionalInt.of(SYSTEM_RECORD_CAPABILITY_VERSION)))
            .toList();
    TableDescriptor descriptor = planned.descriptor();
    if (table.recordCategories().contains(
        io.etcdhbase.admin.config.InitializationConfiguration.RecordCategory.COMPACTION)) {
      descriptor = plan.system().withGcFencingCapability(
          plan.system().withCompactionCapability(descriptor));
    }
    String manifest = SchemaCapabilityManifest.of(capabilities).encode();
    descriptor = TableDescriptorBuilder.newBuilder(descriptor)
        .setValue(SchemaCapabilityManifest.DESCRIPTOR_ATTRIBUTE, manifest)
        .build();
    return new PlannedHBaseTable(descriptor, planned.splitKeys());
  }

  private static void requireTargetMatches(
      M3TableGroupPlan plan, BootstrapTargetBinding target) {
    if (!target.targetProfileId().equals(plan.source().hbaseProfile().id())
        || !target.namespace().equals(plan.source().namespace())
        || !target.tableGroupId().equals(plan.source().tableGroupId())) {
      throw bootstrapConflict("bootstrap registry target does not match the M3 table group");
    }
  }

  private static void ensureBootstrapNamespace(
      String namespace, boolean tablesCreated, TableGroupAdmin admin) throws Exception {
    if (admin.listNamespaces().contains(namespace)) {
      return;
    }
    if (tablesCreated) {
      throw bootstrapConflict("TABLES_CREATED operation namespace is missing");
    }
    try {
      admin.createNamespace(namespace);
    } catch (NamespaceExistException concurrent) {
      // Recheck before proceeding; a concurrent namespace creator is harmless.
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new PartialBootstrapCreationException(List.of(), interrupted);
    } catch (Exception unknownCreateResult) {
      try {
        if (admin.listNamespaces().contains(namespace)) {
          return;
        }
      } catch (Exception readbackFailure) {
        unknownCreateResult.addSuppressed(readbackFailure);
      }
      throw new PartialBootstrapCreationException(List.of(), unknownCreateResult);
    }
    if (!admin.listNamespaces().contains(namespace)) {
      throw new PartialBootstrapCreationException(
          List.of(), new IllegalStateException("bootstrap namespace is not visible after creation"));
    }
  }

  private static void verifyNamespaceScope(
      M3TableGroupPlan plan, List<TableName> actual) {
    Set<TableName> permitted =
        plan.source().configuredNamespaceTableNames().stream()
            .map(name -> TableName.valueOf(plan.source().namespace(), name))
            .collect(Collectors.toUnmodifiableSet());
    if (actual.stream().anyMatch(name -> !permitted.contains(name))) {
      throw bootstrapConflict("namespace contains a table outside the bootstrap plan");
    }
  }

  private static void verifyBootstrapTable(PlannedHBaseTable expected, TableGroupAdmin admin)
      throws Exception {
    TableName name = expected.descriptor().getTableName();
    if (!expected.matches(admin.getDescriptor(name))) {
      throw bootstrapConflict("existing bootstrap table does not match the registered operation");
    }
    if (!expected.matchesInitialRegions(admin.getRegions(name))) {
      throw bootstrapConflict("existing bootstrap table has different initial regions");
    }
    if (!admin.isEmpty(name)) {
      throw bootstrapConflict("bootstrap table contains data before TABLES_CREATED");
    }
  }

  private static BootstrapConflictException bootstrapConflict(String message) {
    return new BootstrapConflictException(message);
  }

  record FreshTables(List<TableName> tables, String planFingerprint) {
    FreshTables {
      tables = List.copyOf(tables);
      Objects.requireNonNull(planFingerprint, "planFingerprint");
    }
  }

  static final class BootstrapConflictException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    private BootstrapConflictException(String message) {
      super(message);
    }
  }

  static final class PartialBootstrapCreationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> verifiedTables;

    private PartialBootstrapCreationException(List<TableName> verifiedTables, Throwable cause) {
      super("bootstrap table creation is incomplete or its outcome is unknown", cause);
      this.verifiedTables = List.copyOf(verifiedTables);
    }

    List<TableName> verifiedTables() {
      return verifiedTables;
    }
  }

  static final class PartialCreationException extends Exception {
    private static final long serialVersionUID = 1L;
    private final List<TableName> observedCreated;

    private PartialCreationException(List<TableName> observedCreated, Throwable cause) {
      super("M3 table creation is incomplete or its outcome is unknown", cause);
      this.observedCreated = List.copyOf(observedCreated);
    }

    List<TableName> observedCreated() { return observedCreated; }
  }
}
